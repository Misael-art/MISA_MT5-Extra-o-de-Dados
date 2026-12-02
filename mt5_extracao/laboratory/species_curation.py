"""Curadoria de espécies: o resultado dos Experts alinhado, período a período, com o mercado e os indicadores.

Cada faixa é uma linha no mesmo eixo de tempo (resultado, preço, volatilidade, Bollinger, Keltner, volume…). Um
período é marcado como **desvio** numa faixa quando o valor sai da faixa típica dos períodos anteriores (mediana e
amplitude interquartil das últimas `WINDOW` barras, sem olhar o futuro) por pelo menos `threshold` desvios robustos.
A interface pinta só essas colunas, faixa por faixa, para que coincidências apareçam sem poluir o gráfico.

É estudo, não filtro: as relações são medidas na procura e na validação, separadamente, e no mesmo período e no
período anterior (só o anterior poderia antecipar uma entrada). A reserva fica de fora por padrão para não gastar o
teste cego; um filtro só nasce de hipótese fixada antes e passa por procura → validação → reserva.
"""
import math

import numpy as np
import pandas as pd

from ..strategies import indicators

PERIODS = {"1h": "H1", "4h": "H4", "1D": "D1"}
WINDOW = 20          # períodos anteriores que definem a faixa típica de cada linha
WARMUP = 60          # períodos antes da janela para aquecer os indicadores
THRESHOLD = 2.0      # desvios robustos que marcam um período fora da curva
STAGES = ("search", "validation", "holdout")
STAGE_LABELS = dict(search="Procura", validation="Validação", holdout="Reserva")

# chave → (rótulo, unidade, como ler)
LANES = {
    "price": ("Preço (fechamento)", "", "Movimento do ativo; o desvio é o tamanho do retorno do período."),
    "range": ("Amplitude", "pb", "Máxima − mínima do período, em pontos-base do preço."),
    "atr": ("Volatilidade (ATR 14)", "pb", "Volatilidade média das últimas 14 barras."),
    "bb_width": ("Largura de Bollinger (20, 2)", "pb", "Bandas abrindo = mercado acelerando."),
    "kc_width": ("Largura de Keltner (20, 1,5 ATR)", "pb", "Canal pela volatilidade média."),
    "squeeze": ("Bollinger ÷ Keltner", "×", "Abaixo de 1 = Bollinger dentro do Keltner (compressão)."),
    "volume": ("Volume de ticks", "", "Atividade do mercado no período."),
    "spread": ("Spread médio", "pts", "Custo de entrada; sobe em horários vazios e notícias."),
    "adx": ("Força da tendência (ADX 14)", "", "Acima de 25 = tendência; abaixo de 20 = lateral."),
    "rsi": ("RSI 14", "", "Sobrecompra acima de 70, sobrevenda abaixo de 30."),
    "efficiency": ("Eficiência do movimento (10)", "", "1 = movimento limpo numa direção; perto de 0 = vai e volta."),
    "ema_gap": ("Distância da EMA 50", "ATR", "Quantos ATR o preço está longe da média: esticado ou não."),
}


def bars(db, symbol, start, end, period="1D"):
    """Barras do período a partir do M1 gravado (com aquecimento antes de `start`), só dias com negociação."""
    if period not in PERIODS:
        raise ValueError("Escolha H1, H4 ou D1 para a curadoria.")
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    step = pd.Timedelta(period)
    m1 = db.load_ohlcv(symbol, "1 minuto", start - step * WARMUP * (3 if period == "1D" else 2), end)
    if m1.empty:
        raise ValueError(f"Não há M1 de {symbol} gravado na janela da campanha.")
    m1 = m1.assign(time=pd.to_datetime(m1["time"])).set_index("time").sort_index()
    volume = "tick_volume" if "tick_volume" in m1 else "real_volume"
    rules = {"open": "first", "high": "max", "low": "min", "close": "last", volume: "sum"}
    if "spread" in m1:
        rules["spread"] = "mean"
    frame = m1.resample(period).agg(rules).dropna(subset=["close"])
    return frame.rename(columns={volume: "volume"})


def lanes(frame):
    """Valores de cada faixa por período (sem olhar o futuro: cada indicador usa só barras até o período)."""
    close = frame["close"]
    atr = indicators.atr(frame, 14)
    bb = indicators.bollinger(close, 20, 2.0)
    kc = indicators.keltner(frame, 20, 1.5)
    bb_width = (bb["upper"] - bb["lower"]) / bb["mid"] * 1e4
    kc_width = (kc["upper"] - kc["lower"]) / kc["mid"] * 1e4
    values = dict(
        price=close,
        range=(frame["high"] - frame["low"]) / close * 1e4,
        atr=atr / close * 1e4,
        bb_width=bb_width,
        kc_width=kc_width,
        squeeze=bb_width / kc_width,
        volume=frame["volume"].astype(float),
        spread=frame["spread"] if "spread" in frame else pd.Series(np.nan, index=frame.index),
        adx=indicators.adx(frame, 14)["adx"],
        rsi=indicators.rsi(close, 14),
        efficiency=indicators.efficiency_ratio(close, 10),
        ema_gap=(close - indicators.ema(close, 50)) / atr,
    )
    return pd.DataFrame(values).replace([np.inf, -np.inf], np.nan)


def deviation(series, window=WINDOW):
    """Desvio robusto de cada período em relação aos `window` períodos anteriores (mediana e IQR do passado)."""
    past = series.shift(1).rolling(window, min_periods=window // 2)
    middle = past.median()
    spread = (past.quantile(0.75) - past.quantile(0.25)) / 1.349
    spread = spread.where(spread > 0, past.std())       # passado quase constante: usa o desvio-padrão
    with np.errstate(divide="ignore", invalid="ignore"):
        score = (series - middle) / spread
    # passado sem nenhuma variação: qualquer mudança é desvio (marcado como 99, o teto da escala)
    flat = spread.eq(0) & middle.notna()
    score = score.where(~flat, np.sign(series - middle) * 99.0)
    return score.replace([np.inf, -np.inf], np.nan).clip(-99, 99)


def result(members, books, index, period="1D"):
    """Resultado fechado dos `members` por período (saída da operação): líquido, acertos e perdas."""
    wanted = {item["run_id"] for item in members}
    rows = [book for book in books if not book.empty and book["run_id"].iloc[0] in wanted]
    frame = pd.concat(rows, ignore_index=True) if rows else pd.DataFrame(columns=["exit_time", "pnl"])
    bucket = pd.to_datetime(frame["exit_time"]).dt.floor(period) if len(frame) else pd.Series(dtype="datetime64[ns]")
    pnl = frame["pnl"].astype(float) if len(frame) else pd.Series(dtype=float)
    grouped = pd.DataFrame(dict(bucket=bucket, pnl=pnl, win=pnl > 0, loss=pnl < 0)).groupby("bucket")
    table = pd.DataFrame(dict(net=grouped["pnl"].sum(), wins=grouped["win"].sum(), losses=grouped["loss"].sum()))
    return table.reindex(index).fillna(0.0)


def selection(group, choice):
    """Membros do estudo: a carteira, um Expert dela, ou — para comparar espécies — todos os testes do grupo que
    venceram ou perderam na procura (isolados)."""
    options = {item["run_id"]: item for item in group["candidates"]}
    members = [options[ident] for ident in group["experimental"]["members"]]
    if choice in (None, "carteira"):
        return members
    if choice == "vencedores":
        return [item for item in group["candidates"] if item["metrics"]["search"]["net"] > 0]
    if choice == "perdedores":
        return [item for item in group["candidates"] if item["metrics"]["search"]["net"] <= 0]
    return [item for item in members if item["run_id"] == choice]


def study_books(db, group, members):
    """Livros conciliados dos `members` (um DataFrame por teste)."""
    from ..trade_analytics import ledger
    book = ledger.load(db, run_ids=[item["run_id"] for item in members])
    return [trades for _ident, trades in book.groupby("run_id")] if not book.empty else []


def _stage(index, group):
    first, second = (pd.Timestamp(value) for value in group["cut_points"])
    return pd.Series(np.where(index < first, "search", np.where(index < second, "validation", "holdout")), index=index)


def _spearman(left, right):
    pair = pd.concat([left, right], axis=1).dropna()
    if len(pair) < 8 or pair.iloc[:, 0].nunique() < 3 or pair.iloc[:, 1].nunique() < 3:
        return None
    value = pair.iloc[:, 0].rank().corr(pair.iloc[:, 1].rank())
    return None if value is None or not math.isfinite(value) else round(float(value), 2)


def _consistent(search, validation):
    """O que se repete na procura e na validação, no mesmo sentido: correlação ≥ 0,2 em módulo nas duas, ou desvio
    ao menos 1,5× mais frequente nos períodos de perda forte nas duas (com pelo menos 3 desses períodos)."""
    found = []
    for name, label in (("corr_same", "mesmo período"), ("corr_before", "período anterior")):
        a, b = search[name], validation[name]
        if a is not None and b is not None and abs(a) >= 0.2 and abs(b) >= 0.2 and (a > 0) == (b > 0):
            found.append(f"correlação no {label}")
    for name, label in (("lift_same", "mesmo período"), ("lift_before", "período anterior")):
        a, b = search[name], validation[name]
        if (a is not None and b is not None and a >= 1.5 and b >= 1.5
                and search["worst"] >= 3 and validation["worst"] >= 3):
            found.append(f"desvio nas perdas fortes no {label}")
    return found


def relations(table, scores, stages, threshold):
    """Por faixa e etapa (procura, validação): correlação com o resultado no mesmo período e no anterior, e quanto
    os desvios aparecem mais nos períodos de perda forte (o pior décimo da etapa) do que no geral."""
    rows = []
    traded = table["wins"] + table["losses"] > 0
    for key in LANES:
        lane = dict(key=key, label=LANES[key][0])
        for stage in ("search", "validation"):
            mask = stages.eq(stage) & traded
            net = table["net"][mask]
            same = scores[key].abs()[mask]
            before = scores[key].abs().shift(1)[mask]
            worst = net <= net.quantile(0.10) if len(net) >= 10 else net < net.min() - 1
            flagged, flagged_before = same >= threshold, before >= threshold

            def lift(flags):
                base, bad = float(flags.mean()) if len(flags) else 0.0, int(worst.sum())
                if bad == 0 or base == 0:
                    return None
                return round(float(flags[worst].mean()) / base, 2)

            lane[stage] = dict(n=int(mask.sum()), corr_same=_spearman(same, net), corr_before=_spearman(before, net),
                               lift_same=lift(flagged), lift_before=lift(flagged_before),
                               deviations=int(flagged.sum()), worst=int(worst.sum()))
        lane["consistent"] = _consistent(lane["search"], lane["validation"])
        rows.append(lane)
    return rows


def build(db, symbol, group, members, books, *, period="1D", threshold=THRESHOLD, holdout=False):
    """Faixas alinhadas do estudo. Sem `holdout`, a reserva fica fora das faixas e das relações."""
    if not members:
        raise ValueError("Nenhum Expert nesta escolha.")
    frame = bars(db, symbol, group["start"], group["end"], period)
    values = lanes(frame)
    scores = values.apply(deviation)
    scores["price"] = deviation((frame["close"] / frame["open"] - 1).abs())
    start, end = pd.Timestamp(group["start"]), pd.Timestamp(group["end"])
    keep = (values.index >= start) & (values.index < end) & (frame["volume"] > 0)
    values, scores, frame = values[keep], scores[keep], frame[keep]
    stages = _stage(values.index, group)
    if not holdout:
        visible = stages.ne("holdout")
        values, scores, frame, stages = values[visible], scores[visible], frame[visible], stages[visible]
    table = result(members, books, values.index, period)
    result_score = deviation(table["net"].where(table["wins"] + table["losses"] > 0))
    clean = lambda series, digits: [None if pd.isna(value) else round(float(value), digits) for value in series]
    return dict(
        symbol=symbol, period=period, tests=len(members), timeframe=PERIODS[period], threshold=threshold, holdout=holdout,
        times=[when.isoformat() for when in values.index], stages=list(stages),
        members=[item["run_id"] for item in members],
        result=dict(net=clean(table["net"], 2), wins=[int(v) for v in table["wins"]],
                    losses=[int(v) for v in table["losses"]], score=clean(result_score, 2),
                    flags=[bool(abs(v) >= threshold) if pd.notna(v) else False for v in result_score]),
        lanes=[dict(key=key, label=label, unit=unit, hint=hint, values=clean(values[key], 5),
                    score=clean(scores[key], 2),
                    flags=[bool(abs(v) >= threshold) if pd.notna(v) else False for v in scores[key]])
               for key, (label, unit, hint) in LANES.items()],
        relations=relations(table, scores, stages, threshold),
        basis=(f"Desvio = |valor − mediana dos {WINDOW} períodos anteriores| ≥ {threshold:g} × IQR/1,349; "
               "relações na procura e na validação, separadas; reserva " + ("visível" if holdout else "fora")))


def choices(group, name=str):
    """Opções do seletor "Estudar": [(chave, rótulo)]."""
    options = {item["run_id"]: item for item in group["candidates"]}
    rows = [("carteira", "Carteira (todos os Experts)"), ("vencedores", "Testes vencedores na procura (todos)"),
            ("perdedores", "Testes perdedores na procura (todos)")]
    return rows + [(ident, f"{name(options[ident]['robot'])} {options[ident]['timeframe']}")
                   for ident in group["experimental"]["members"]]


def panel(db, entry, choice=None, timeframe="H4", threshold=THRESHOLD, holdout=False, name=str):
    """O JSON da visão Curadoria do painel HTML, a partir do retrato do ativo já calculado (strategy_board)."""
    if entry.get("state") != "pronto":
        return {key: value for key, value in entry.items() if key in ("symbol", "state", "note")}
    group = entry["group"]
    period = {label: key for key, label in PERIODS.items()}.get(timeframe)
    if period is None:
        raise ValueError("Escolha H1, H4 ou D1.")
    threshold = float(threshold)
    if not math.isfinite(threshold) or not 1 <= threshold <= 5:
        raise ValueError("O desvio vai de 1 a 5.")
    keys = choices(group, name)
    choice = choice if choice in {key for key, _label in keys} else "carteira"
    members = selection(group, choice)
    data = build(db, entry["symbol"], group, members, study_books(db, group, members), period=period,
                 threshold=threshold, holdout=bool(holdout))
    return dict(data, state="pronto", choice=choice, choices=[dict(key=k, label=v) for k, v in keys],
                cut_points=group["cut_points"])
