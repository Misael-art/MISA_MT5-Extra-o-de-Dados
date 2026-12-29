"""Reconstituição de livros históricos. Valores monetários em centavos e horários do servidor.

Os dois modelos são as regras de _combine usadas nas versões a15220d e f02c50a do
estudo de campanhas. Não há seleção por desempenho. Uma projeção com outra regra
ou com duas explicações distintas permanece sem atribuição.
"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
from fractions import Fraction
import heapq
import math
import re


def _exact(value, unit=1):
    if isinstance(value, bool) or not isinstance(value, (float, int, str)):
        raise ValueError("Valor monetário ou quantidade ausente no registro.")
    try:
        amount = Decimal(str(value)) / Decimal(str(unit))
        if not amount.is_finite() or abs(amount) >= 2**53 or abs(amount - round(amount)) > Decimal("0.000001"):
            raise ValueError("Campo fora da grade monetária ou de volume.")
        return round(amount)
    except ArithmeticError as error:
        raise ValueError("Unidade inválida no registro de pesquisa.") from error


def cents(value):
    return _exact(value, ".01")


def _time(iso):
    if isinstance(iso, str):
        iso = datetime.fromisoformat(iso.replace(".", "-"))
    if iso.tzinfo or iso.microsecond:
        raise ValueError("Exige horário do servidor em segundos inteiros no livro de referência.")
    return (iso - datetime(1970,1,1)) // timedelta(seconds=1)


def _positive(value):
    value = float(value)
    if not math.isfinite(value) or value <= 0:
        raise ValueError("Confira os limites documentados de risco da carteira.")
    return value


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _study_book(receipt, books):
    policy = receipt["preset"]["policy"]
    rows = []
    for i, route in enumerate(policy["routes"]):
        key = route["run_id"]
        if key not in books:
            raise ValueError("O livro de um participante não está nesta base.")
        record = books[key]
        m, trades = record["metrics"], record["trades"]
        context = m.get("tester_configuration") or {}
        quality = m.get("data_quality") or {}
        _require(record["source"] == "strategy tester" and record["symbol"] == policy["symbol"]
                 and record["timeframe"] == route["timeframe"] and record["run_id"] == key
                 and _time(record["data_start"])*1000 == policy["start_msc"]
                 and _time(record["data_end"])*1000 == policy["end_msc"]
                 and cents(m["initial_equity"]) == policy["deposit_cents"]
                 and m["currency"] == receipt["preset"]["profile"]["market"]["account"]["currency"]
                 and m.get("cash_reconciled") is True and len(trades) == m["trades"]
                 and m["tester_model_code"] == str(receipt["tester_model"])
                 and context.get("inputs") == route["inputs"]
                 and quality.get("report_sha256") == route["report_sha256"] and route["report_sha256"],
                 "Origem, parâmetros, janela ou saldo diferentes no livro da campanha.")
        raw = record.get("costs")
        if raw is not None:
            _require(len(raw) == len(trades), "Quantidade de custos diferente da quantidade de operações.")
        net = 0
        charged = Counter()
        for seq, trade in enumerate(trades):
            start, end = _time(trade["entry_time"]), _time(trade["exit_time"])
            volume = _exact(trade["volume"],receipt["comparison"]["units"]["volume_step"])
            _require(trade["seq"] == seq and trade["direction"] in (-1,1) and trade["completeness"] == "completo"
                     and volume > 0 and policy["start_msc"] <= start*1000 <= end*1000 < policy["end_msc"],
                     "Operação incompleta, fora de ordem ou fora do período da campanha.")
            pnl = cents(trade["pnl"])
            net += pnl
            parts = None
            if raw is not None:
                source = raw.get((start,trade["direction"]))
                _require(source and cents(source["result"]) == pnl and _time(source["time"]) == end
                         and source["currency"] == m["currency"] and source["symbol"] == policy["symbol"]
                         and _exact(source["volume"],receipt["comparison"]["units"]["volume_step"]) == volume
                         and all(float(source[k]) == trade[k] for k in ("entry_price", "exit_price")),
                         "Operações exportadas do Tester não correspondem ao livro.")
                parts = {name:cents(source[name]) for name in ("commission","fee","swap")}
                charged.update(parts)
            rows.append(dict(owner=i, seq=seq, side=trade["direction"], entry=start, exit=end,
                             steps=volume, net=pnl, costs=parts))
        _require(cents(m["net_profit"]) == net and (raw is None or all(
            charged[k] == cents(m["costs"][k]) for k in ("commission","fee","swap"))),
            "Saldo ou composição dos custos do relatório individual não confere.")
    return sorted(rows,key=lambda r:(r["entry"],r["owner"],r["seq"]))


def csv_costs(rows):
    """Recebe linhas já lidas do exportador do Tester. Jamais abre caminhos do recibo."""
    by_key = {(_time(row["entry_time"]), {"buy":1,"sell":-1}[row["direction"]]):row for row in rows}
    _require(len(rows)==len(by_key), "Chave ambígua nos custos por posição.")
    return by_key


def _project(policy, rows, limits):
    """A prioridade segue a lista congelada no plano. As perdas aqui usam capital realizado."""
    account = dict(balance=policy["deposit_cents"],top=policy["deposit_cents"],day=None,week=None,dd=0.)
    opened, accepted, refused = [], [], []
    together = peak = peak_margin = 0
    by_fill = policy.get("study_contract") == "fill_reserves_v2"
    strict = by_fill or policy.get("study_contract") == "position_reserves_v1"
    cash_events = []
    max_drop = 0

    def period(t):
        day = t // (86400000 if strict else 86400)
        week = (day+3) // 7
        if account["day"] != day:
            account.update(day=day,opening=account["balance"],day_loss=0.)
        if account["week"] != week:
            account.update(week=week,monday=account["balance"],week_loss=0.)

    def settle(until):
        nonlocal max_drop
        queue = cash_events if by_fill else opened
        while queue and queue[0][0] <= until:
            end, _, pnl = heapq.heappop(queue)[:3]
            period(end)
            balance = account["balance"] + pnl
            high = max(account["top"],balance)
            _require(balance > 0, "Saldo esgotado na reprodução do estudo.")
            max_drop = max(max_drop, high-balance)
            account.update(balance=balance, top=high,
                day_loss=max(account["day_loss"],100*(1-balance/account["opening"])),
                week_loss=max(account["week_loss"],100*(1-balance/account["monday"])),
                dd=max(account["dd"],100*(1-balance/high)))
        if by_fill:
            while opened and opened[0][0] <= until:
                heapq.heappop(opened)

    cap = _positive(policy["cap_pct"])
    for row in rows:
        a, index = row["entry_msc" if strict else "entry"], row["owner"]
        settle(a)
        period(a)
        route = policy["routes"][index]
        risk = _positive(route["risk_pct"])
        _require(risk == _positive(route["inputs"]["InpRiskPct"]), "Risco escalonado sem livro próprio.")
        daily, weekly, draw = (_positive(route["inputs"][k]) for k in
                                ("InpDailyLossPct","InpWeeklyLossPct","InpMaxDrawdownPct"))
        budget = account["balance"]*risk/100
        money = row["risk_cents"] if by_fill else budget
        if by_fill:
            _require(type(money) is int and money > 0, "Risco da posição ausente.")
        pending = sum(item[5] for item in opened if strict or item[3] == index)
        room = account["opening"]*daily/100 + account["balance"] - account["opening"] - pending
        reason = "cap" if sum(item[4] for item in opened)+risk > cap+1e-9 else None
        if not reason and limits:
            reason = ("drawdown" if account["dd"] >= draw else "weekly" if account["week_loss"] >= weekly
                      else "daily" if account["day_loss"] >= daily else "day_left" if money > room+1e-4 else None)
        margin = 0
        if strict:
            # Réplica de admissões a lotes fixados pelo livro. Sem antecipar saídas ou beneficiar da margem de hedge.
            margin = row["margin_cents"]
            _require(type(margin) is int and margin > 0, "Falta margem por posição do livro.")
            if not reason and pending + money > account["balance"] * cap / 100 + 1e-6:
                reason = "cap"
            if not reason and money > account["monday"]*weekly/100 + account["balance"] - account["monday"] - pending + 1e-6:
                reason = "week_left"
            if not reason and money > account["top"]*draw/100 + account["balance"] - account["top"] - pending + 1e-6:
                reason = "peak_left"
            if not reason and any(p[3] == index for p in opened):
                reason = "owner"
            if not reason and row["risk_cents"] > math.floor(budget + 1e-6):
                reason = "volume"
            if not reason and (sum(p[6] + math.ceil(p[5]) for p in opened) + margin + math.ceil(money)
                               > account["balance"] * (1 - policy["margin_buffer_pct"] / 100)):
                reason = "margin"
        if reason:
            refused.append(dict(row,reason=reason))
            continue
        together += bool(opened)
        end = row["exit_msc" if strict else "exit"]
        if by_fill:
            fills = row["fills"]
            _require(len(fills)>=2 and fills[0][0]==a and fills[-1][0]==end and
                     all(l[0]<=r[0] for l,r in zip(fills,fills[1:])) and
                     sum(sum(f[3:]) for f in fills)==row["net"], "Fluxo de caixa divergente da posição.")
            for ordinal, fill in enumerate(fills):
                heapq.heappush(cash_events, (fill[0],(len(accepted),ordinal),sum(fill[3:])))
        heapq.heappush(opened, (end, len(accepted), row["net"], index, risk, money, margin))
        peak_margin = max(peak_margin, sum(p[6] for p in opened))
        peak = max(peak,len(opened))
        accepted.append(row)
    if strict:
        settle(math.inf)
    return dict(rows=accepted, blocked=refused, overlap=together, peak=peak, peak_margin=peak_margin,
                realized_drop_cents=max_drop)


def _projection(policy, source):
    study = policy["study"]["full"]
    alternatives = {}
    versions = ((policy["study_contract"], True),) if policy.get("study_contract") else (("cap",False),("cap_account",True))
    for name, limits in versions:
        model = _project(policy, source, limits)
        selected = model["rows"]
        if (len(selected) == study["n"] and sum(r["net"] for r in selected)==cents(study["net"])
                and len(selected) and math.isclose(sum(r["net"]>0 for r in selected)/len(selected), study["win_rate"],
                                                   rel_tol=1e-12, abs_tol=1e-12)):
            ids = tuple((r["owner"],r["seq"]) for r in selected)
            if ids in alternatives:
                alternatives[ids]["models"].append(name)
            else:
                alternatives[ids] = dict(model,models=[name])
    _require(len(alternatives)==1,"Não foi possível reproduzir uma seleção unívoca do estudo pelo livro preservado.")
    return next(iter(alternatives.values()))


def _native(receipt):
    reported = receipt["comparison"]
    ids = {o["magic"]:i for i,o in enumerate(reported["owners"])}
    rows, positions, closed = [], {}, set()
    total, overlap = 0, 0
    for deal in reported["deals"]:
        pos, side = deal["position"], {"DEAL_TYPE_BUY":1,"DEAL_TYPE_SELL":-1}[deal["type"]]
        i = ids[deal["owner"]]
        qty = deal["steps"]
        _require(pos not in closed and type(qty) is int and qty > 0, "Volume inválido ou posição reutilizada.")
        if deal["entry"]=="DEAL_ENTRY_IN":
            _require(pos not in positions, "Mais de uma entrada por posição. Não presumir a atribuição.")
            overlap += bool(positions)
            positions[pos]=dict(owner=i,position=pos,side=side,entry=deal["msc"]//1000,entry_msc=deal["msc"],steps=qty,
                                remaining=qty,net=0,costs=Counter())
        _require(pos in positions, "Saída sem entrada conciliada.")
        current = positions[pos]
        _require(i==current["owner"],"Atribuição a participante incorreto.")
        if deal["entry"]!="DEAL_ENTRY_IN":
            _require(deal["entry"]=="DEAL_ENTRY_OUT" and side==-current["side"]
                     and current["remaining"] >= qty,"Direção ou volume de encerramento inválido.")
            current["remaining"] -= qty
        costs = {k:_exact(deal[k]) for k in ("commission","swap","fee")}
        if receipt["preset"]["policy"].get("variant") == "plus":
            current.setdefault("fills", []).append([deal[k] for k in
                ("msc","price","steps","profit","commission","swap","fee")])
        current["costs"].update(costs)
        change = _exact(deal["profit"]) + sum(costs.values())
        current["net"] += change
        total += change
        if not current["remaining"]:
            del positions[pos]
            closed.add(pos)
            rows.append(dict(current, exit=deal["msc"]//1000,exit_msc=deal["msc"]))
    _require(not positions and total == reported["final"]["cash"]-receipt["preset"]["policy"]["deposit_cents"],
             "Posições abertas ou caixa não conciliado.")
    return rows, overlap


def refusal(reason):
    text = reason.casefold()
    for token, tag in (("ultra:limite", "cap"),("ultra:lote_minimo","volume"),("ultra:posicao_propria","owner"),
                       ("orçamento global", "cap"), ("orçamento do robô","owner"),
                       ("margem","margin_or_price"), ("semanal","weekly"), ("diário","daily"),
                       ("resta hoje","day_left"), ("drawdown","drawdown"), ("stop","stop"),
                       ("risco autorizado","volume")):
        if token in text:
            return tag
    return "other"


def _pair(study, actual):
    by_key = {}
    for side, book in (("study",study),("native",actual)):
        for row in book:
            key = row["owner"],row["entry"],row["side"]
            pair = by_key.setdefault(key, {})
            _require(side not in pair, "Duas entradas do mesmo lado no mesmo segundo. Sem atribuição presumida.")
            pair[side] = row
    detail = []
    separated = all(r["costs"] is not None for r in study)
    for (owner, at, side), pair in sorted(by_key.items(),key=lambda v:(v[0][1],v[0][0],v[0][2])):
        left, right = pair.get("study"), pair.get("native")
        mode = "paired" if left and right else "study_only" if left else "native_only"
        delta = (right["net"] if right else 0) - (left["net"] if left else 0)
        parts = dict(study_only=0,native_only=0,sizing=0,unit=0,commission=0,fee=0,swap=0,unseparated=0)
        if not separated:
            parts["unseparated" if mode=="paired" else mode]=delta
        else:
            for k in ("commission","fee","swap"):
                parts[k]=(right["costs"][k] if right else 0)-(left["costs"][k] if left else 0)
            change = delta-sum(parts.values())
            if mode=="paired":
                gross = left["net"]-sum(left["costs"].values())
                parts["sizing"]=round(Fraction(gross*(right["steps"]-left["steps"]),left["steps"]))
                parts["unit"]=change-parts["sizing"]
            else:
                parts[mode]=change
        _require(sum(parts.values())==delta, "Atribuição não fecha por posição.")
        detail.append(dict(owner=owner,at=at,side=side,status=mode,study=left,native=right,parts=parts,delta=delta))
    return detail,separated


def condition_links(plan, fills, positions):
    """Requer a condição registrada pelo Expert mesmo se duas gerarem o mesmo fluxo financeiro."""
    pools = {i:{m[0]:m[1] for m in r["pool"]["members"]}
             for i,r in enumerate(plan["routes"]) if "pool" in r}
    seen = set()
    for row in positions:
        if row["status"] != "paired" or row["owner"] not in pools:
            continue
        key = str(row["native"]["position"])
        origin = pools[row["owner"]].get(row["study"].get("condition"))
        if not origin or fills.get(key) != origin or key in seen:
            return False
        seen.add(key)
    return seen == set(fills)


def differences(gap):
    """Aceite do Plus por posição. Nem o saldo nem a soma de cada rota bastam."""
    mismatches = Counter()
    for row in gap["positions"]:
        if row["status"] != "paired":
            mismatches[row["status"]] += 1
            continue
        for field in ("entry_msc", "exit_msc", "steps", "costs", "net", "fills"):
            if row["study"][field] != row["native"][field]:
                mismatches[field] += 1
    for field in ("peak", "overlap"):
        if gap["study_"+field] != gap["native_"+field]:
            mismatches[field] += 1
    return dict(mismatches)


def attribute(receipt, books, *, verified_rows=None):
    """Aplicar somente depois de conferir o replay. Não usa a reserva para classificar ou ajustar rotas."""
    policy = receipt["preset"]["policy"]
    comp = receipt["comparison"]
    _require(not any(policy.get(k) for k in ("risk_policy","context_policy","spread_stop_max_bps")),
             "Falta a projeção original desta política de carteira.")
    if policy.get("variant") == "plus":
        from ..experiments.schema import digest
        _require(verified_rows and digest(verified_rows)==policy["study"]["source_digest"],
                 "Reproduza as revisões originais da composição de pesquisa.")
        projected = _projection(policy, verified_rows)
        _require(digest(projected["rows"])==policy["study"]["full"]["signature"],
                 "A seleção do estudo mudou desde o registro.")
    else:
        _require(verified_rows is None, "A carteira histórica requer o livro original.")
        projected = _projection(policy, _study_book(receipt,books))
    actual, overlap = _native(receipt)
    detail, separated = _pair(projected["rows"],actual)
    balance = comp["final"]["cash"]-policy["deposit_cents"]
    expected = cents(policy["study"]["full"]["net"])
    parts, refusals = Counter(), Counter()
    ledger = [Counter() for _ in policy["routes"]]
    for row in detail:
        parts.update(row["parts"])
        report = ledger[row["owner"]]
        report["study"] += (row["study"] or {}).get("net",0)
        report["native"] += (row["native"] or {}).get("net",0)
        report["delta"] += row["delta"]
        report[row["status"]] += 1
    for owner in comp["owners"]:
        for reason, count in owner["refused"].items():
            refusals[refusal(reason)] += count
    _require(sum(parts.values())==sum(row["delta"] for row in ledger)==balance-expected,
             "O saldo da carteira diverge da soma das posições.")
    ticks = comp.get("tick_comparison") or {}
    flags = ticks.get("changed_flag_bits") or {}
    if flags:
        _require(isinstance(flags, dict) and all(re.fullmatch("0x[0-9a-fA-F]{1,8}", key)
                 and type(n) is int and n > 0 for key,n in flags.items()) and
                 sum(flags.values()) == ticks["mismatch_counts"]["flags"],
                 "O total de divergências de evento não coincide com as máscaras de ticks.")
    margin=comp.get("ultra7") or {}
    return dict(schema="mt5x-atribuicao-carteira/1", models=projected["models"], separated=separated,
                study=expected, native=balance, delta=balance-expected, components=dict(parts),
                matched=sum(r["status"]=="paired" for r in detail),
                study_only=sum(r["status"]=="study_only" for r in detail),
                native_only=sum(r["status"]=="native_only" for r in detail),
                study_blocked=dict(Counter(row["reason"] for row in projected["blocked"])),
                native_blocked=dict(refusals), study_overlap=projected["overlap"], native_overlap=overlap,
                study_peak=projected["peak"],native_peak=comp["peak"]["chronological"],
                peak_margin=margin.get("peak_margin_cents"), lowest_free=margin.get("lowest_free_margin_cents"),
                ticks={k:ticks.get(k) for k in ("status", "observed_ticks", "quotes_exact", "mismatch_counts",
                                                "order_parity", "changed_flag_bits")},
                by_owner=[dict(row, key=item["key"]) for row,item in zip(ledger,comp["owners"])],
                positions=detail, activation_authorized=False)
