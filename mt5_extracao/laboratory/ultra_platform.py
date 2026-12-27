"""Verificação do relatório do Tester por negócio e pela sequência de caixa confirmada."""
from datetime import datetime, timedelta
from decimal import Decimal


def compare_report(package, comparison, html):
    """Confere a tabela de negócios do HTML do Tester contra o journal do agente."""
    from html import unescape
    from ..robots.backtest import _CELL, _DEAL_COLUMNS, _ROW, _TAG, _TIME

    def number(value):
        value = "".join(value.split())
        if "." in value and "," in value:
            value = value.replace("," if value.rfind(".") > value.rfind(",") else ".", "")
        return Decimal((value or "0").replace(",", "."))

    def difference(field, expected, actual, ticket=None):
        return {"status": "diverged", "field": field, "expected": str(expected), "observed": str(actual), "deal": ticket}

    rows = [d for c in comparison["cycles"] for d in c["deals"]]
    trades = {d["ticket"]: d for d in rows}
    if len(trades) != len(rows):
        return difference("duplicate_ticket", len(rows), len(trades))
    if comparison.get("unbound_history"):
        return {"status": "unbound_agent_history"}
    head = comparison["platform_account"]
    initial = None
    observed = set()
    balance = None
    for row in _ROW.findall(html):
        cells = [unescape(_TAG.sub("", c)).strip() for c in _CELL.findall(row)]
        if len(cells) != _DEAL_COLUMNS or not _TIME.fullmatch(cells[0]):
            continue
        kind = cells[3].lower()
        if kind == "balance" and initial is None and balance is None:
            initial = number(cells[10])*100
            balance = number(cells[11])*100
            if initial != head["cash"] or balance != initial:
                return difference("deposit", head["cash"], (initial, balance))
            continue
        if not cells[1].isdigit() or initial is None:
            return difference("deal_identity", "deposit_then_ticket", cells[1])
        ticket = int(cells[1])
        if ticket not in trades or ticket in observed:
            return difference("deal_ticket", "one_agent_deal", ticket, ticket)
        d = trades[ticket]
        if rows[len(observed)]["ticket"] != ticket:
            return difference("deal_order", rows[len(observed)]["ticket"], ticket, ticket)
        if "msc" in d:
            clock = datetime(1970, 1, 1) + timedelta(seconds=d["msc"] // 1000)
            if cells[0] != clock.strftime("%Y.%m.%d %H:%M:%S"):
                return difference("server_time", clock, cells[0], ticket)
        observed.add(ticket)
        fields = {"symbol": (head["symbol"], cells[2]), "type": (d["type"].removeprefix("DEAL_TYPE_").lower(), kind),
                  "direction": (d["entry"].removeprefix("DEAL_ENTRY_").lower(), cells[4].lower()),
                  "order": (str(d["order"]), cells[7]),
                  "volume": (d["steps"]*Decimal(str(package["specification"]["volume_step"])), number(cells[5])),
                  "price": (d["price"]*Decimal(str(package["specification"]["tick_size"])), number(cells[6])),
                  "commission_and_fee": (d["commission"]+d["fee"], number(cells[8])*100),
                  "swap": (d["swap"], number(cells[9])*100), "profit": (d["profit"], number(cells[10])*100)}
        balance += d["commission"]+d["fee"]+d["swap"]+d["profit"]
        fields["cash"] = (balance, number(cells[11])*100)
        for field, (expected, actual) in fields.items():
            if expected != actual:
                return difference(field, expected, actual, ticket)
    if initial is None:
        return {"status": "deal_table_unavailable"}
    if observed != trades.keys():
        return difference("missing_deals", sorted(trades.keys()-observed), sorted(observed))
    if balance != comparison["platform_final"]["cash"]:
        return difference("closing_cash", comparison["platform_final"]["cash"], balance)
    return {"status": "report_matches", "deals": len(observed), "cash": int(balance)}
