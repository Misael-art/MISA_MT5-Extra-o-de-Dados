"""Treino B3 local com preços fictícios. Não representa uma conta ou um feed MT5."""
from collections import namedtuple
from datetime import datetime, timedelta
from functools import lru_cache
from random import Random

# Passos do WIN e WDO na tabela de variações mínimas da B3. As demais
# quantidades são fictícias, inclusive preço inicial e contagem de ticks.
HISTORY = 120
LENGTH = HISTORY + 240
ROUNDS = 20
CONTRACTS = {
    "WIN": ("Mini índice", 5., 26300, 0),
    "WDO": ("Mini dólar", .5, 10600, 1),
}
# Um contrato por unidade SIM. WIN tem cinco pontos de R$ 0,20 por tick.
# WDO tem dez blocos de USD 1.000 por contrato e varia R$ 0,50 por bloco.
_TICK_BRL = {"WIN": 1, "WDO": 5}
SERIES = {f"{root}.SIM{session}": (root, session)
          for session in (1, 2, 3) for root in CONTRACTS}
_ROUNDS = {f"{base}.R{i}": base for base in SERIES for i in range(2, ROUNDS+1)}
_Offer = namedtuple("_Offer", "type price volume")


def scenario(symbol):
    """Cada rodada tem seu próprio diário, mas reutiliza a mesma fita e a mesma série."""
    return symbol if symbol in SERIES else _ROUNDS.get(symbol)


def project_brl(result):
    """Exibe os valores já apurados no diário. Nenhuma escrita ou arredondamento monetário."""
    root, _ = SERIES[scenario(result["quote"]["symbol"])]
    tick = _TICK_BRL[root]
    result["brl"] = dict(tick=tick, reserved_plan=result["reserved_plan"] * tick)
    for row in result["wallets"]:
        realized = row["realized"] * tick
        mark = row["floating"]
        floating = mark * tick if mark is not None else None
        row["brl"] = dict(realized=realized, floating=floating,
                          total=realized + floating if floating is not None else None)


def catalog(indicators):
    symbols = []
    for name, (root, session) in SERIES.items():
        title, step, _, digits = CONTRACTS[root]
        symbols.append(dict(name=name, digits=digits, step=step, path="Treino B3",
                            description=f"{title} · cenário {session} · preços fictícios"))
    return dict(symbols=symbols, symbols_source="treino", base_series=[], coverage=[], rounds=ROUNDS,
                timeframes=[dict(name="M1", label="1 minuto")], main_timeframes=["M1"],
                default_count=HISTORY, max_count=HISTORY, indicators=[i for i in indicators if not i.get("pilot")])


@lru_cache(maxsize=len(SERIES))
def _session(symbol):
    root, session = SERIES[symbol]
    _, step, price, _ = CONTRACTS[root]
    rng = Random(7053 * session + price)
    start = datetime(2025, 2, 9 + session, 9)
    rows = []
    for i in range(LENGTH):
        drift = (0, 1, -1, 1, 0, -1)[(i // 30 + session) % 6]
        move = int(rng.random() * 9) - 4 + drift
        opening, price = price, price + move
        high = max(opening, price) + int(rng.random() * 4)
        low = min(opening, price) - int(rng.random() * 4)
        # A fita exibe até 120 negócios. Manter todos, inclusive a abertura.
        ticks = 20 + 7 * abs(move) + int(rng.random() * 65)
        rows.append((start + timedelta(minutes=i), opening * step, high * step, low * step, price * step, ticks))
    return tuple(rows)


def series(symbol, timeframe, count=None):
    """A consulta só vê o início. O diário avança uma barra fechada de cada vez."""
    import pandas as pd
    base = scenario(symbol)
    if not base or timeframe != "M1":
        raise ValueError("Escolha um dos seis cenários do treino B3 em M1.")
    rows = _session(base)
    if count is not None:
        rows = rows[max(0, HISTORY-count):HISTORY]
    step = CONTRACTS[SERIES[base][0]][1]
    return pd.DataFrame(rows, columns=["time", "open", "high", "low", "close", "tick_volume"]), step


def snapshot(quote):
    """Ofertas do fechamento e fita da vela fictícia. Não participam da liquidação."""
    from .market_flow import depth, _profile

    symbol, index, step = quote["symbol"], quote["index"], quote["step"]
    _, opening, high, low, close, count = _session(scenario(symbol))[index]
    end = quote["stamp"]
    rng = Random(end + int(opening / step))
    offers = [_Offer(side, (price + sign*i)*step, 1 + int(rng.random()*95))
              for side, sign, price in ((1, 1, quote["ask"]), (2, -1, quote["bid"])) for i in range(20)]
    levels, totals = depth(offers, step)
    # Os extremos integram a fita, mas o replay continua liquidando pelo fechamento.
    anchors = {0: opening, count//3: high, count*2//3: low, count-1: close}
    rows = []
    for i in range(count):
        tick = round(anchors[i] / step) if i in anchors else int(low/step) + int(rng.random()*((high-low)/step+1))
        size = 1 + int(rng.random()**3*32)
        side = "buy" if rng.random() < .5 else "sell"
        rows.append((end-60000 + (i+1)*60000//count, tick, size, side))
    return dict(available=True, source="treino", step=step, stamp=end, sampled_at=end,
                book=quote["book"], levels=levels, totals=totals, window_seconds=60,
                tape=_profile(rows, end-60000, end))
