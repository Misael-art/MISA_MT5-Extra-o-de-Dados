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
from collections import defaultdict

import numpy as np
import pandas as pd

from ..strategies import indicators
from ..timeframes import parse_local
from . import curation_evidence

PERIODS = {"1h": "H1", "4h": "H4", "1D": "D1"}
WINDOW = 20          # períodos anteriores que definem a faixa típica de cada linha
WARMUP = 240         # barras anteriores desejadas para aquecer inclusive a EMA 200
THRESHOLD = 2.0      # desvios robustos que marcam um período fora da curva
MEMORY_WINDOW = 25
MOMENTS_WINDOW = 30
STAGES = ("search", "validation", "holdout")
STAGE_LABELS = dict(search="Procura", validation="Validação", holdout="Reserva")

# chave → (rótulo, unidade, como ler)
LANES = {
    "price": ("Preço (fechamento)", "", "O desvio mede o retorno com sinal entre abertura e fechamento."),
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
    "bb_position": ("Bollinger %B", "%", "Posição do fechamento nas bandas; valores fora de 0–100% sinalizam ruptura."),
    "ema_slope": ("Inclinação da EMA 50", "ATR/barra", "Variação em 5 barras, normalizada pelo ATR 14."),
    "macro_slope": ("Inclinação da EMA 200", "ATR/barra", "Variação em 5 barras, normalizada pelo ATR 14."),
    "chop": ("Choppiness (14)", "", "Próximo de 100 indica congestão; próximo de 0, deslocamento direcional."),
    "atr_ratio": ("ATR 7 ÷ ATR 50", "×", "Volatilidade curta em relação à longa."),
    "return_z": ("Choque de retorno (5)", "σ", "Retorno em 5 barras em relação à volatilidade histórica dos retornos."),
    "donchian": ("Posição no Donchian (20)", "%", "Posição dentro das máximas e mínimas das últimas 20 barras."),
    "di_balance": ("Saldo direcional (14)", "", "Varia de −1 (venda dominante) a +1 (compra dominante)."),
    "body": ("Corpo ÷ amplitude", "%", "Parte do candle percorrida entre abertura e fechamento."),
    "wick": ("Pavios ÷ amplitude", "%", "Complemento do corpo; indica quanto da amplitude virou pavio."),
    "rvol": ("Volume relativo por horário", "×", "Volume ÷ mediana no mesmo horário da corretora, nos 30 dias anteriores."),
    "spread_session": ("Spread relativo por horário", "×", "Spread ÷ mediana no mesmo horário, nos 30 dias anteriores."),
    "spread_atr": ("Spread ÷ ATR 14", "ATR", "Spread em preço ÷ ATR. Requer o point gravado do ativo."),
    "close_pressure": ("Pressão de fechamento × volume relativo", "", "Posição no candle (−1 a +1) multiplicada pelo volume relativo."),
    "return_autocorr": ("Autocorrelação de retornos (25, lag 1)", "", "Positiva indica persistência; negativa indica alternância. Sem estimativa quando os retornos são constantes."),
    "ema_cross_rate": ("Cruzamentos da EMA 20 (20)", "%", "Percentual das últimas 20 barras com troca de lado em relação à EMA 20. Tocar a média sem cruzar não conta."),
    "return_kurtosis": ("Excesso de curtose (30)", "", "Curtose dos retornos em excesso à referência normal. Destaca o peso de movimentos raros."),
    "return_skew": ("Assimetria dos retornos (30)", "", "Sinal positivo indica cauda mais longa nas altas; negativo, nas quedas."),
    "gap_atr": ("Gap entre candles ÷ ATR 14", "ATR", "Distância absoluta da abertura ao fechamento anterior, normalizada pelo ATR 14."),
    "effort_result": ("Esforço ÷ resultado", "×", "Volume relativo dividido pelo corpo em ATR. Denominador mínimo de 0,05 ATR."),
    "portfolio_exposure": ("Exposição simultânea", "%", "Pico de posições simultâneas no candle em relação ao maior pico observado até então. Usa os horários de entrada e saída dos livros selecionados."),
}
ORIGINAL_LANES = tuple(LANES)[:12]

LANE_GROUPS = {
    "Preço": ("price",),
    "Regime": ("adx", "efficiency", "chop", "return_autocorr", "ema_cross_rate"),
    "Volatilidade": ("range", "atr", "bb_width", "kc_width", "squeeze", "atr_ratio", "return_z", "return_kurtosis"),
    "Direção": ("rsi", "ema_gap", "ema_slope", "macro_slope", "di_balance", "bb_position", "donchian", "return_skew"),
    "Microestrutura": ("body", "wick", "close_pressure", "gap_atr"),
    "Fluxo e custo": ("volume", "spread", "rvol", "spread_session", "spread_atr", "effort_result"),
    "Carteira": ("portfolio_exposure",),
}
NORMALIZED = {"range", "atr", "bb_width", "kc_width"}


def bars(db, symbol, start, end, period="1D", *, with_m1=False, native_daily=False):
    """Barras do período a partir do M1 gravado (com aquecimento antes de `start`), só dias com negociação."""
    if period not in PERIODS:
        raise ValueError("Escolha H1, H4 ou D1 para a curadoria.")
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    step = pd.Timedelta(period)
    warmup = max(pd.Timedelta(days=30), step * WARMUP * (1.5 if period == "1D" else 2))
    if native_daily:
        warmup = max(warmup, pd.Timedelta(days=WARMUP * 1.5))
    m1 = db.load_ohlcv(symbol, "1 minuto", start - warmup, end)
    if m1.empty:
        raise ValueError(f"Não há M1 de {symbol} gravado na janela da campanha.")
    m1 = m1.assign(time=pd.to_datetime(m1["time"])).set_index("time").sort_index().loc[lambda df: df.index < end]
    frame = _resample_m1(m1, period)
    return (frame, m1) if with_m1 else frame


def _resample_m1(m1, period):
    volume = "tick_volume" if "tick_volume" in m1 else "real_volume"
    rules = {"open": "first", "high": "max", "low": "min", "close": "last", volume: "sum"}
    if "spread" in m1:
        rules["spread"] = "mean"
    frame = m1.resample(period).agg(rules).dropna(subset=["close"]).rename(columns={volume: "volume"})
    return frame[frame.volume > 0]


def seasonal(series):
    """Baseline causal por horário da corretora; zero ou histórico curto deixa o ratio indisponível."""
    if series.empty:
        return series
    slots = series.groupby(series.index.time).rolling("30D", closed="left", min_periods=5)
    return slots.median().droplevel(0).reindex(series.index)


def _seasonal_reference(series):
    if series.empty:
        return (series,) * 4
    slots = series.groupby(series.index.time).rolling("30D", closed="left", min_periods=5)

    def statistic(method, *args):
        return getattr(slots, method)(*args).droplevel(0).reindex(series.index)

    return statistic("median"), statistic("quantile", 0.25), statistic("quantile", 0.75), statistic("std")


def _ratio(num, den):
    return num / den.where(den > 0)


def _return_memory(returns, close, ema20, keys):
    values = {}
    if keys is None or "return_autocorr" in keys:
        window = returns.rolling(MEMORY_WINDOW)
        variation = (window.max() - window.min()).gt(8 * np.finfo(float).eps)
        values["return_autocorr"] = window.corr(returns.shift()).clip(-1, 1).where(
            variation & variation.shift(fill_value=False))
    if keys is None or "ema_cross_rate" in keys:
        gap = close - ema20
        side = np.sign(gap).mask(gap.eq(0)).ffill()
        crossed = (side * side.shift()).lt(0).where(gap.notna() & gap.shift().notna())
        values["ema_cross_rate"] = crossed.rolling(20).mean() * 100
    if keys is None or {"return_kurtosis", "return_skew"}.intersection(keys):
        window = returns.rolling(MOMENTS_WINDOW)
        variation = (window.max() - window.min()).gt(8 * np.finfo(float).eps)
        if keys is None or "return_kurtosis" in keys:
            values["return_kurtosis"] = window.kurt().where(variation)
        if keys is None or "return_skew" in keys:
            values["return_skew"] = window.skew().where(variation)
    return values


def lanes(frame, point=None, *, keys=None, exposure=None):
    """Valores de cada faixa por período (sem olhar o futuro: cada indicador usa só barras até o período)."""
    close = frame["close"]
    tr = indicators.true_range(frame)
    atr = indicators.rma(tr, 14)
    bb = indicators.bollinger(close, 20, 2.0)
    kc = indicators.keltner(frame, 20, 1.5)
    bb_width = _ratio(bb["upper"] - bb["lower"], bb["mid"].abs()) * 1e4
    kc_width = _ratio(kc["upper"] - kc["lower"], kc["mid"].abs()) * 1e4
    adx = indicators.adx(frame, 14)
    ema50, ema200 = indicators.ema(close, 50), indicators.ema(close, 200)
    channel = indicators.donchian(frame, 20)
    chop_channel = indicators.donchian(frame, 14)
    amplitude = frame["high"] - frame["low"]
    body = _ratio((close - frame["open"]).abs(), amplitude).clip(0, 1)
    volume = frame["volume"].astype(float)
    spread = frame.get("spread", pd.Series(np.nan, index=frame.index)).where(lambda s: s >= 0)
    rvol = (_ratio(volume, seasonal(volume.where(volume > 0)))
            if keys is None or {"rvol", "close_pressure", "effort_result"}.intersection(keys) else np.nan)
    returns = _ratio(close.diff(), close.shift().abs())
    historic_vol = returns.shift(5).rolling(20).std()
    with np.errstate(divide="ignore", invalid="ignore"):
        chop = np.log10(_ratio(tr.rolling(14).sum(), chop_channel.upper - chop_channel.lower)) * (100 / np.log10(14))
    values = dict(
        price=close,
        range=_ratio(amplitude, close.abs()) * 1e4,
        atr=_ratio(atr, close.abs()) * 1e4,
        bb_width=bb_width,
        kc_width=kc_width,
        squeeze=bb_width / kc_width,
        volume=volume,
        spread=spread,
        adx=adx["adx"],
        rsi=indicators.rsi(close, 14),
        efficiency=indicators.efficiency_ratio(close, 10),
        ema_gap=_ratio(close - ema50, atr),
        bb_position=100 * _ratio(close - bb["lower"], bb["upper"] - bb["lower"]),
        ema_slope=_ratio(ema50.diff(5), 5 * atr),
        macro_slope=_ratio(ema200.diff(5), 5 * atr),
        chop=chop.clip(0, 100),
        atr_ratio=_ratio(indicators.rma(tr, 7), indicators.rma(tr, 50)),
        return_z=_ratio(_ratio(close.diff(5), close.shift(5).abs()), historic_vol * np.sqrt(5)),
        donchian=100 * _ratio(close - channel.lower, channel.upper - channel.lower),
        di_balance=_ratio(adx.plus_di - adx.minus_di, adx.plus_di + adx.minus_di),
        body=100 * body,
        wick=100 * (1 - body),
        rvol=rvol,
        spread_session=(_ratio(spread, seasonal(spread.where(volume > 0)))
                        if keys is None or "spread_session" in keys else np.nan),
        spread_atr=_ratio(spread * point, atr) if point is not None else np.nan,
        close_pressure=(_ratio(close - frame["low"], amplitude) * 2 - 1) * rvol,
        gap_atr=_ratio((frame["open"] - close.shift()).abs(), atr),
        effort_result=rvol / _ratio((close - frame["open"]).abs(), atr).clip(lower=.05),
        portfolio_exposure=exposure if exposure is not None else np.nan,
        **_return_memory(returns, close, kc["mid"], keys),
    )
    return pd.DataFrame(values).replace([np.inf, -np.inf], np.nan)


def _reference(series, window):
    past = series.shift(1).rolling(window, min_periods=window // 2)
    return past.median(), past.quantile(0.25), past.quantile(0.75), past.std()


def deviation(series, window=WINDOW, *, reference=None):
    """Desvio robusto de cada período em relação aos períodos anteriores (mediana e IQR do passado)."""
    middle, low, high, std = _reference(series, window) if reference is None else reference
    spread = (high - low) / 1.349
    spread = spread.where(spread > 0, std)
    with np.errstate(divide="ignore", invalid="ignore"):
        score = (series - middle) / spread
    # passado sem nenhuma variação: qualquer mudança é desvio (marcado como 99, o teto da escala)
    flat = spread.eq(0) & middle.notna()
    score = score.where(~flat, np.sign(series - middle) * 99.0)
    return score.replace([np.inf, -np.inf], np.nan).clip(-99, 99)


def _trades(members, books):
    wanted = {item["run_id"] for item in members}
    rows = [book for book in books if not book.empty and book["run_id"].iloc[0] in wanted]
    frame = pd.concat(rows, ignore_index=True) if rows else pd.DataFrame(columns=["run_id", "pnl"])
    for name in ("entry_time", "exit_time"):
        frame[name] = pd.to_datetime(frame.get(name, pd.Series(pd.NaT, index=frame.index)))
    return frame


def _group_result(bucket, pnl, index):
    grouped = pd.DataFrame(dict(bucket=bucket, pnl=pnl, win=pnl > 0, loss=pnl < 0)).groupby("bucket")
    table = pd.DataFrame(dict(net=grouped.pnl.sum(), wins=grouped.win.sum(), losses=grouped.loss.sum(),
                              closed=grouped.size()))
    return table.reindex(index).fillna(0.0)


def _result(frame, index, period):
    return _group_result(frame["exit_time"].dt.floor(period), frame["pnl"].astype(float), index)


def result(members, books, index, period="1D"):
    """Resultado fechado dos `members` por período (saída da operação): líquido, acertos e perdas."""
    return _result(_trades(members, books), index, period).drop(columns="closed")


def _activity(trades, index, period, closed):
    """Conta barras com posição/entrada e inclui fechamentos de livros legados sem entrada."""
    known = trades[trades.entry_time.notna() & trades.exit_time.ge(trades.entry_time)]
    start = index.searchsorted(known.entry_time.dt.floor(period))
    stop = index.searchsorted(known.exit_time.dt.floor(period), side="right")
    delta = np.bincount(start, minlength=len(index) + 1) - np.bincount(stop, minlength=len(index) + 1)
    return pd.Series(np.cumsum(delta)[:-1] > 0, index=index) | closed.gt(0)


def timeframe_key(name):
    frame = parse_local(name)
    return (frame.minutes if frame else math.inf, name)


def portfolio_options(group):
    """Um teste representativo por Expert e timeframe, com prioridade à composição atual."""
    indexes = defaultdict(dict)
    options = {item["run_id"]: item for item in group["candidates"]}
    for item in options.values():
        indexes[item["robot"], item["timeframe"]][item["run_id"]] = item
    defaults = {(options[ident]["robot"], options[ident]["timeframe"]): options[ident]
                for ident in group["experimental"]["members"]}
    views = group.get("by_robot", {})
    result = []
    for (robot, tf), items in sorted(indexes.items(), key=lambda pair: (timeframe_key(pair[0][1]), pair[0][0])):
        view = views.get(robot, {}).get("by_timeframe", {}).get(tf, {})
        rank = [ident for ident in (view.get("leader"), *view.get("ranking", ())) if ident]
        best = defaults.get((robot, tf)) or next((items[ident] for ident in rank if ident in items), None)
        if best is None:
            # Relatórios legados sem ranking por timeframe.
            best = min(items.values(), key=lambda item: (-item["metrics"]["search"]["net"], item["run_id"]))
        result.append(best)
    return result


def instance(item, name=str):
    """Identidade da execução exibida, com a configuração registrada no teste."""
    return dict(key=item["run_id"], robot=item["robot"], label=name(item["robot"]),
                timeframe=item["timeframe"], preset=item.get("configuration") or item.get("preset"))


def selection(group, choice, selected=(), *, portfolio=None):
    """Membros do estudo: a carteira, um Expert dela, ou — para comparar espécies — todos os testes do grupo que
    venceram ou perderam na procura (isolados)."""
    options = {item["run_id"]: item for item in group["candidates"]}
    members = [options[ident] for ident in group["experimental"]["members"]]
    if choice in (None, "carteira"):
        return members
    if choice == "ultra":
        return [options[ident] for ident in group.get("portfolio", {}).get("members", ())]
    if choice in ("todos", "selecionados"):
        pool = portfolio_options(group) if portfolio is None else portfolio
        if choice == "todos":
            return pool
        wanted = set(selected)
        if wanted.difference(item["run_id"] for item in pool):
            raise ValueError("A campanha mudou. Selecione novamente as instâncias disponíveis.")
        return [item for item in pool if item["run_id"] in wanted]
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


def relations(table, scores, stages, threshold, *, previous=None):
    """Por faixa e etapa (procura, validação): correlação com o resultado no mesmo período e no anterior, e quanto
    os desvios aparecem mais nos períodos de perda forte (o pior décimo da etapa) do que no geral."""
    rows = []
    traded = table["wins"] + table["losses"] > 0
    previous = scores.shift(1) if previous is None else previous
    for key in LANES:
        lane = dict(key=key, label=LANES[key][0])
        for stage in ("search", "validation"):
            mask = stages.eq(stage) & traded
            net = table["net"][mask]
            same = scores[key].abs()[mask]
            before = previous[key].abs()[mask]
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


def _clean(series):
    return [float(value) if pd.notna(value) and math.isfinite(value) else None for value in series]


def _chart_contract(db, symbol):
    spec = (db.get_symbol_spec(symbol) or {}) if hasattr(db, "get_symbol_spec") else {}
    contract = {}
    for key in ("point", "tick_size", "tick_value"):
        try:
            value = float(spec.get(key))
        except (TypeError, ValueError):
            continue
        if math.isfinite(value) and value > 0:
            contract[key] = value
    if spec.get("currency_profit"):
        contract["currency"] = spec["currency_profit"]
    return contract


def _indicator_scores(frame, values, keys):
    references = {key: _reference(values[key], WINDOW) for key in keys}
    scores = pd.DataFrame({key: deviation(values[key], reference=references[key]) for key in keys}, index=values.index)
    if "price" in keys:
        scores["price"] = deviation(_ratio(frame.close - frame.open, frame.open.abs()))
    for key, source in (("rvol", "volume"), ("spread_session", "spread")):
        if key not in keys:
            continue
        raw = values[source]
        typical = _seasonal_reference(raw)
        scores[key] = deviation(raw, reference=typical).where(values[key].notna())
        references[key] = tuple(_ratio(bound, typical[0]) for bound in typical)
    return scores, references


def _native_context(m1, operations, members, keys, point, trades, start):
    """Contexto nativo por entrada, reconstruído da mesma base M1 e fechado antes da ordem."""
    by_run = {item["run_id"]: item["timeframe"] for item in members}
    pending = defaultdict(list)
    for op in operations:
        if op["entry_sample"]:
            pending[by_run[op["run_id"]]].append(op)
    for timeframe, ops in pending.items():
        tf = parse_local(timeframe)
        if tf is None or tf.minutes > 1440:
            continue
        period = f"{tf.minutes}min"
        frame = _resample_m1(m1, period)
        exposure = (curation_evidence.portfolio_exposure(trades, frame.index, period, start)
                    if "portfolio_exposure" in keys else None)
        values = lanes(frame, point, keys=keys, exposure=exposure)
        scores, _ = _indicator_scores(frame, values, keys)
        entries = pd.to_datetime([op["entry_time"] for op in ops], format="ISO8601")
        last = frame.index.searchsorted(entries - pd.Timedelta(period), side="right") - 1
        for op, i in zip(ops, last, strict=True):
            if i < 0:
                continue
            op["native"] = {key: dict(score=_clean([scores[key].iat[i]])[0], value=_clean([values[key].iat[i]])[0])
                            for key in keys}
            op["native_candle"] = frame.index[i].isoformat()


def build(db, symbol, group, members, books, *, period="1D", threshold=THRESHOLD, holdout=False, cockpit=False,
          anchor="close", native=(), trade_metrics=False):
    """Faixas do estudo, com a reserva fora das relações e do universo de entrada."""
    if not members:
        raise ValueError("Nenhum Expert nesta escolha.")
    if not cockpit and (anchor != "close" or native):
        raise ValueError("A análise de entrada usa a Curadoria do painel vivo.")
    start, end = pd.Timestamp(group["start"]), pd.Timestamp(group["end"])
    validation, reserve = map(pd.Timestamp, group["cut_points"])
    visible_end = end if holdout else min(end, reserve)
    contract = _chart_contract(db, symbol)
    point = contract.get("point")
    daily = bool(native) and any(getattr(parse_local(item["timeframe"]), "minutes", None) == 1440 for item in members)
    market = bars(db, symbol, start, visible_end, period, with_m1=cockpit, native_daily=daily)
    frame, m1 = market if cockpit else (market, None)
    trades = _trades(members, books)
    exposure = curation_evidence.portfolio_exposure(trades, frame.index, period, start)
    values = lanes(frame, point, exposure=exposure)
    scores, references = _indicator_scores(frame, values, LANES)
    classic_price = deviation(_ratio(frame.close - frame.open, frame.open.abs()).abs())
    if not cockpit:
        scores["price"] = classic_price
    closes_at = values.index + pd.Timedelta(period)
    keep = (values.index >= start) & (closes_at <= visible_end) & (frame["volume"] > 0)
    for cut in (validation, reserve):
        keep &= ~((values.index < cut) & (closes_at > cut))
    # O lag usa o candle anterior da sequência original, mesmo quando uma barra foi ocultada por um corte.
    previous = scores.shift(1)[keep]
    prior_time = frame.index.to_series().shift(1)[keep]
    previous_values = values.shift(1)[keep] if cockpit else None
    prior_atr = (values.atr * values.price.abs() / 1e4).shift(1)[keep] if cockpit else None
    values, scores = values[keep], scores[keep]
    stages = _stage(values.index, group)
    table = _result(trades, values.index, period)
    operations = None
    previous_index = values.index.get_indexer(prior_time)
    if cockpit:
        operations = curation_evidence.operations(trades, values.index, prior_atr,
                                                  prior_time, stages, period, visible_end, m1, point,
                                                  trade_metrics=trade_metrics, comparison=group.get("comparison"))
    closed_table = table
    classic_previous = classic_price.shift(1)[keep]
    if anchor == "entry":
        anchored = [op for op in operations if op["entry_same_stage"]]
        table = _group_result(pd.Series(values.index[[op["entry"] for op in anchored]]),
                              pd.Series([op["pnl"] for op in anchored], dtype=float), values.index)
    result_score = deviation(table["net"].where(table["wins"] + table["losses"] > 0))
    lanes_data = []
    for key, (label, unit, hint) in LANES.items():
        score = scores[key]
        lane = dict(key=key, label=label, unit=unit, hint=hint, values=_clean(values[key]),
                    score=_clean(score), flags=list(score.abs().ge(threshold)))
        if cockpit:
            lane.update(q1=_clean(references[key][1][keep]), q3=_clean(references[key][2][keep]),
                        before=_clean(previous[key]), before_value=_clean(previous_values[key]))
        lanes_data.append(lane)
    data = dict(
        symbol=symbol, period=period, tests=len(members), timeframe=PERIODS[period], threshold=threshold, holdout=holdout,
        times=[when.isoformat() for when in values.index], stages=list(stages),
        members=[item["run_id"] for item in members],
        result=dict(net=_clean(table["net"]), wins=[int(v) for v in table["wins"]],
                    losses=[int(v) for v in table["losses"]], score=_clean(result_score),
                    flags=list(result_score.abs().ge(threshold))),
        lanes=lanes_data,
        relations=relations(table, scores.assign(price=classic_price[keep]), stages, threshold,
                            previous=previous.assign(price=classic_previous)),
        basis=(f"Desvio = |valor − mediana dos {WINDOW} períodos anteriores| ≥ {threshold:g} × IQR/1,349; "
               "relações na procura e na validação, separadas; reserva " + ("visível" if holdout else "fora")))
    if not cockpit:
        return data
    closed = table.closed.gt(0)
    active = _activity(trades, values.index, period, closed_table.closed)
    tails = [""] * len(table)
    for stage in STAGES:
        for side, mask in curation_evidence.tails(table.net, closed & stages.eq(stage)).items():
            for i in np.flatnonzero(mask):
                tails[i] = side
    data["result"].update(tails=tails, active=list(active), closed=list(closed))
    price_bands = indicators.bollinger(frame.close, 20, 2.0)
    price = frame.assign(ema=indicators.ema(frame.close, 50),
                         upper=price_bands.upper, lower=price_bands.lower)[keep]
    if native:
        _native_context(m1, operations, members, native, point, trades, start)
    data.update(
        anchor=anchor, native_keys=list(native), chart_contract=contract,
        price={key: _clean(price[key]) for key in ("open", "high", "low", "close", "ema", "upper", "lower")},
        prior_index=list(map(int, previous_index)),
        groups=LANE_GROUPS, percent=[key for key in LANES if key in NORMALIZED],
        evidence=curation_evidence.evidence(table, scores, previous, stages, active, threshold, _spearman),
        collinearity=dict(pairs=curation_evidence.collinearity(values.drop(columns="price"), stages),
                         limit=curation_evidence.COLLINEAR_LIMIT, minimum=curation_evidence.COLLINEAR_MIN),
        operations=operations,
    )
    if trade_metrics:
        data["operation_references"] = curation_evidence.operation_references(operations)
    window_trades = trades[trades.exit_time.ge(start) & trades.exit_time.lt(visible_end)]
    totals = window_trades.groupby("run_id").pnl.agg(["sum", "size"])
    data["instance_results"] = {ident: dict(net=float(row["sum"]), trades=int(row["size"]))
                                for ident, row in totals.iterrows()}
    data["unplotted_trades"] = int((~window_trades.exit_time.dt.floor(period).isin(values.index)).sum())
    if anchor == "entry":
        data["anchor_excluded"] = int(window_trades.exit_time.lt(reserve).sum()) - sum(op["entry_sample"] for op in operations)
    return data


def choices(group, name=str):
    """Opções do seletor "Estudar": [(chave, rótulo)]."""
    options = {item["run_id"]: item for item in group["candidates"]}
    rows = [("carteira", "Carteira da campanha"), ("vencedores", "Testes vencedores na procura (todos)"),
            ("perdedores", "Testes perdedores na procura (todos)")]
    if group.get("portfolio", {}).get("members"):
        rows.insert(1, ("ultra", "Carteira Ultra da campanha"))
    return rows + [(ident, f"{name(options[ident]['robot'])} · {options[ident]['timeframe']}")
                   for ident in group["experimental"]["members"]]


def panel(db, entry, choice=None, timeframe="H4", threshold=THRESHOLD, holdout=False, name=str, *, selected=(),
          anchor="close", native=(), trade_metrics=False):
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
    if anchor not in ("entry", "close"):
        raise ValueError("Use Entrada ou Fechamento como âncora.")
    native = tuple(dict.fromkeys(native))
    if len(native) > 4 or not set(native).issubset(LANES) or (native and anchor != "entry"):
        raise ValueError("Seleção inválida de indicadores nativos para a hipótese de entrada.")
    keys = choices(group, name)
    valid = {"todos", "selecionados", *(key for key, _label in keys)}
    choice = choice if choice in valid else "carteira"
    pool = portfolio_options(group)
    members = selection(group, choice, selected, portfolio=pool)
    data = dict(times=[], members=[], instance_results={})
    if members:
        data = build(db, entry["symbol"], group, members, study_books(db, group, members), period=period,
                     threshold=threshold, holdout=bool(holdout), cockpit=True, anchor=anchor, native=native,
                     trade_metrics=trade_metrics)
    return dict(data, symbol=entry["symbol"], state="pronto", choice=choice,
                choices=[dict(key=k, label=v) for k, v in keys],
                available_instances=[instance(item, name) for item in pool],
                campaign_instances=group["experimental"]["members"],
                selected_instances=[instance(item, name) for item in members],
                currency=group.get("currency"), cut_points=group["cut_points"])
