"""Recibos de exemplo. Não há lançamento do Tester."""
import pytest

from mt5_extracao.experiments.schema import digest


def example():
    rows = [dict(strategy=name, timeframe="M1", magic=i, run_id=str(i)) for i, name in enumerate(["a", "b"], 1)]
    plan = dict(schema="mt5x-carteira-campeoes/1", symbol="EURUSD", routes=rows,
                start_msc=1000, end_msc=8000, deposit_cents=10000)
    plan["plan_sha256"] = digest(plan)
    modules = [dict(key=row["strategy"]+":M1", magic=row["magic"], run_id=row["run_id"]) for row in rows]
    market = dict(symbol="EURUSD", snapshot_sha256="f"*64, account=dict(currency="USD"))
    preset = dict(schema=plan["schema"], version=1, profile=dict(market=market, modules=modules), policy=plan)
    preset["preset_sha256"] = digest(preset)
    owners = [dict(key=m["key"], magic=m["magic"], entries=1, refused={"bloqueio": 2}) for m in modules]

    def deal(ticket, owner, steps, profit=0):
        return dict(ticket=ticket, owner=owner, position=owner, msc=1000*ticket, steps=steps,
                    entry="DEAL_ENTRY_IN" if ticket < 3 else "DEAL_ENTRY_OUT",
                    commission=-1, fee=0, swap=0, profit=profit)

    compare = dict(status="portfolio_matches", issues=[], owners=owners,
                   observations=dict(preset=[[preset["preset_sha256"], "1", "f"*64]]),
                   units=dict(cash_unit="0.01 USD"), peak=dict(chronological=2),
                   deals=[deal(1, 1, 2), deal(2, 2, 1), deal(3, 1, 1, 5), deal(4, 2, 1, -9), deal(5, 1, 1, 2)],
                   final=dict(settled=True, audit_confirmed=True, open_positions=0, pending_orders=0, cash=9993, equity=9993))
    return dict(mode="portfolio", status="portfolio_matches", symbol="EURUSD", manifest_hash="f"*64,
                preset=preset, preset_sha256=preset["preset_sha256"], slots=modules, comparison=compare,
                ultra7=dict(plan_sha256=digest(plan), deposit_cents=10000))


def test_replay_keeps_partials_and_cash():
    from mt5_extracao.api.ultra_replay import replay
    import json
    source = example()
    view = replay(source)
    assert json.loads(view["preset"]) == source["preset"]
    assert view["peak"] == 2 and view["blocked"] == 4
    assert [t["open"] for t in view["frames"]] == [0, 1, 2, 2, 1, 0]
    assert view["frames"][-1]["net"] == -7
    assert view["frames"][3]["balances"] == [1, 1]
    assert "receipt_path" not in view


@pytest.mark.parametrize("case", ["duplicate", "amount", "time", "owner", "seal", "volume", "cash", "stale", "empty"])
def test_replay_rejects_conflicts(case):
    from mt5_extracao.api.ultra_replay import replay
    source = example()
    deals = source["comparison"]["deals"]
    if case == "duplicate":
        deals[-1]["ticket"] = 1
    elif case == "amount":
        deals[-1]["profit"] += 1
    elif case == "time":
        deals[2]["msc"] = 1500
    elif case == "owner":
        deals[2]["owner"] = 2
    elif case == "seal":
        source["preset"]["policy"]["symbol"] = "QA"
    elif case == "volume":
        deals[3]["steps"] = 2
    elif case == "cash":
        source["comparison"]["final"]["settled"] = False
    elif case == "stale":
        source["ultra7"]["plan_sha256"] = "a"*64
    else:
        deals.clear()
    with pytest.raises(ValueError):
        replay(source)
