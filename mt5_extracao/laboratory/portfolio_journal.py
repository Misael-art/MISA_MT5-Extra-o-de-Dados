"""Evidência de decisões, pedidos e recusas de uma carteira encerrada."""
from collections import Counter, defaultdict
from decimal import Decimal

from .portfolio_attribution import _require, cents, refusal

MARKER = "MT5X_ULTRA_PORTFOLIO|"


def _atoms(value, quantum):
    exact = Decimal(value) / quantum
    if not exact.is_finite() or exact != exact.to_integral_value() or abs(exact) >= 2**53:
        raise ValueError("Preço, volume ou custo fora da unidade nativa do Tester.")
    return int(exact)


def _deals(rows, tick, step):
    for row in rows:
        ticket, owner, position, order, msc, entry, side, cause, volume, price, sl, tp, *costs = row
        _require(len(costs) == 4, "Colunas financeiras ausentes no diário.")
        yield dict(ticket=int(ticket), owner=int(owner), position=int(position), order=int(order), msc=int(msc),
                   entry=entry, type=side, cause=cause, steps=_atoms(volume, step), price=_atoms(price, tick),
                   sl=_atoms(sl, tick), tp=_atoms(tp, tick),
                   **dict(zip(("commission", "fee", "swap", "profit"), (_atoms(v, Decimal("0.01")) for v in costs))))


def associate(receipt, detail, lines):
    """O pareamento histórico só tem resolução de segundos. Exigir rota, direção e segundo únicos."""
    comp = receipt["comparison"]
    owners = comp["owners"]
    magics = {str(owner["magic"]): i for i, owner in enumerate(owners)}
    wanted = {(r["owner"], r["at"], r["side"]): r for r in detail["positions"] if r["status"] == "study_only"}
    fills = {d["ticket"]: d for d in comp["deals"] if d["entry"] == "DEAL_ENTRY_IN"}
    observed, vetoes, plans = set(), defaultdict(Counter), {}
    signals, seen, last, counts = Counter(), Counter(), Counter(), Counter()
    notes, votes, deals, preset, boundary = {}, defaultdict(list), [], [], []
    for line in lines:
        if MARKER not in line:
            continue
        key, _, raw = line.rstrip("\r\n").partition(MARKER)[2].partition("|")
        counts[key] += 1
        if key == "BAR":
            magic, at, bar, closed, buy, sell, *_ = raw.split("|")
            owner = magics[magic]
            _require(int(closed) < int(bar) <= int(at) // 1000 and last[owner] < int(bar),
                     "Barra repetida ou ainda aberta no relatório do Tester.")
            last[owner] = int(bar)
            seen[owner] += 1
            signals[owner] += buy == "1" or sell == "1"
            for side, value in ((1, buy), (-1, sell)):
                match = owner, int(at) // 1000, side
                if match in wanted:
                    _require(match not in notes, "Mais de uma observação do participante no mesmo segundo.")
                    notes[match] = "signal_without_request" if value == "1" else "no_matching_signal"
        elif key == "ENTRY":
            magic, at, direction, state, attempts, code, order, deal, qty, reason = raw.split("|", 9)
            owner = magics[magic]
            _require(direction in ("0", "1") and attempts in ("0", "1"), "Direção ou pedido inválido.")
            side = 1 if direction == "0" else -1
            if state in ("4", "5"):
                fill = fills[int(deal)]
                _require(int(deal) not in observed and fill["owner"] == int(magic) and fill["order"] == int(order)
                         and fill["type"] == ("DEAL_TYPE_BUY" if side == 1 else "DEAL_TYPE_SELL")
                         and fill["msc"] == int(at)
                         and fill["steps"] <= _atoms(qty, Decimal(comp["units"]["volume_step"])),
                         "Pedido e execução do Tester incompatíveis.")
                observed.add(int(deal))
            else:
                vetoes[owner][reason or code] += 1
                votes[owner, int(at) // 1000, side].append((int(at), refusal(reason or code)))
        elif key == "PLAN":
            magic, at, direction, volume, _, _, _, risk, balance, equity, free = raw.split("|")
            _require(direction in ("0", "1") and (magic, at, direction) not in plans, "Plano ambíguo.")
            plans[magic, at, direction] = dict(steps=_atoms(volume, Decimal(comp["units"]["volume_step"])),
                risk=cents(risk), cash=cents(balance), equity=cents(equity), free=cents(free))
        elif key == "DEAL":
            deals.append(raw.split("|"))
        elif key == "PRESET":
            preset.append(raw.split("|"))
        elif key == "BOUNDARY":
            boundary.append(raw.split("|"))
    obs = comp["observations"]
    _require(preset == obs["preset"] and boundary == obs["boundary"] and counts["FINAL"] == 1
             and len(plans) == obs["plans"] and observed == fills.keys(), "Cobertura incompleta no diário do agente.")
    _require(list(_deals(deals, Decimal(comp["units"]["tick_size"]),
                         Decimal(comp["units"]["volume_step"]))) == comp["deals"],
             "O diário do agente e o recibo não têm os mesmos negócios.")
    for i, owner in enumerate(owners):
        _require(seen[i] == owner["evaluated_bars"] and signals[i] == owner["signal_bars"]
                 and vetoes[i] == owner["refused"], "As decisões ou recusas não conferem com o diário.")
    result = defaultdict(Counter)
    for match, row in wanted.items():
        i, at, side = match
        linked = votes.get(match, [])
        tag = notes.get(match, "no_observation")
        if len(linked) > 1:
            tag = "ambiguous"
        elif linked:
            msc, tag = linked[0]
            row["veto_at_msc"] = msc
            row["order_plan"] = plans.get((str(owners[i]["magic"]), str(msc), "0" if side == 1 else "1"))
        row["evidence"] = tag
        result[tag].update(count=1, delta=row["delta"])
    _require(sum(x["count"] for x in result.values()) == detail["study_only"], "Faltam entradas do estudo.")
    detail["study_only_evidence"] = {k: dict(v) for k, v in sorted(result.items())}
    detail["journal_verified"] = True
