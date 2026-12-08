"""Fatos nativos da conta e projeção de operações (MT5 Plus §18.1.4, §14, §18.1.7)."""
import json

import pytest
from sqlalchemy import create_engine

from mt5_extracao.collector import account_facts, projection
from mt5_extracao.trade_analytics import stats


def deal(ticket, position, kind, entry, profit=0.0, commission=0.0, swap=0.0, fee=0.0, time=1719400000, magic=0,
         volume=1.0, symbol="WIN$N", price=100.0):
    return {"ticket": ticket, "order": ticket + 1000, "time": time, "time_msc": time * 1000, "type": kind, "entry": entry,
            "magic": magic, "position_id": position, "reason": 0, "volume": volume, "price": price,
            "commission": commission, "swap": swap, "profit": profit, "fee": fee, "symbol": symbol, "comment": "",
            "external_id": "", "campo_novo_do_mt5": "preservado"}


def test_ingestion_is_idempotent_and_keeps_original_fields(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'f.db'}")
    rows = [deal(1, 9, 0, 0), deal(2, 9, 1, 1, profit=10)]
    assert account_facts.ingest_deals(engine, 42, "Demo", rows) == 2
    assert account_facts.ingest_deals(engine, 42, "Demo", rows + [deal(3, 9, 2, 0, profit=5)]) == 1
    assert account_facts.ingest_deals(engine, 43, "Demo", rows) == 2          # outra conta, mesma numeração
    loaded = account_facts.load_deals(engine, 42, "Demo")
    assert [r["ticket"] for r in loaded] == [1, 2, 3]
    assert json.loads(loaded[0]["raw_json"])["campo_novo_do_mt5"] == "preservado"
    assert {(a["login"], a["deals"]) for a in account_facts.accounts(engine)} == {(42, 3), (43, 2)}


def test_projection_groups_by_position_and_counts_costs():
    deals = [deal(1, 9, 0, 0, commission=-2, magic=5), deal(2, 9, 1, 1, profit=30, commission=-2, swap=-1, time=1719403600, magic=5),
             deal(3, 10, 1, 0, magic=0, time=1719490000), deal(4, 10, 0, 1, profit=-20, fee=-0.5, time=1719493600),
             deal(5, 11, 0, 0, magic=5, time=1719500000),
             {"ticket": 6, "type": 2, "profit": 1000.0, "time": 1719300000, "position_id": 0}]
    ops = projection.operations(deals)
    by_id = {o["position_id"]: o for o in ops}
    assert by_id[9]["net"] == pytest.approx(25.0) and by_id[9]["gross"] == 30 and by_id[9]["costs"] == pytest.approx(-5)
    assert by_id[10]["side"] == "venda" and by_id[10]["net"] == pytest.approx(-20.5)
    assert by_id[11]["status"] == "aberta"
    assert projection.cash_flows(deals) == [{"ticket": 6, "time": 1719300000, "kind": "saldo", "amount": 1000.0, "comment": None}]
    data = projection.performance(ops)
    assert data["summary"]["n"] == 2 and data["summary"]["metric_version"] == stats.METRIC_VERSION
    assert data["summary"]["drawdown_trade_money"] == pytest.approx(20.5)
    assert "max_drawdown_pct" not in data["summary"]                  # sem capital declarado (§14.2)
    assert {r["magic"]: r["origin"] for r in data["ranking"]} == {5: "automático", 0: "manual"}


def test_win_rate_keeps_the_current_contract_over_total():
    # 4 ganhos, 4 perdas e 2 zeros dão 40% (contrato atual, D16 pendente), nunca 50%.
    values = [10, 10, 10, 10, -5, -5, -5, -5, 0, 0]
    deals = []
    for i, value in enumerate(values):
        deals += [deal(100 + 2 * i, i + 1, 0, 0, time=1719400000 + i * 60),
                  deal(101 + 2 * i, i + 1, 1, 1, profit=value, time=1719400030 + i * 60)]
    summary = projection.performance(projection.operations(deals))["summary"]
    assert summary["win_rate"] == pytest.approx(0.4)
    assert (summary["wins"], summary["losses"], summary["zeros"]) == (4, 4, 2)
    assert summary["small_sample"] is True


def test_netting_reversal_is_marked_and_calendar_uses_server_exit_date():
    deals = [deal(1, 50, 0, 0, time=1719442800), deal(2, 50, 1, 2, profit=15, volume=2.0, time=1719446400),
             deal(3, 50, 0, 1, profit=-4, time=1719532800)]
    ops = projection.operations(deals)
    assert ops[0]["reversal"] is True and ops[0]["status"] == "fechada"
    cal = projection.calendar(ops)
    assert [d["date"] for d in cal["days"]] == ["2024-06-28"]
    assert cal["grouping"] == "saída" and "sessão do instrumento" in cal["session_note"]


def test_invalid_pnl_stays_out_of_metrics():
    deals = [deal(1, 9, 0, 0), deal(2, 9, 1, 1, profit=None)]
    data = projection.performance(projection.operations(deals))
    assert data["invalid"] == [9] and data["summary"]["n"] == 0


def test_reading_never_creates_the_table(tmp_path):
    from sqlalchemy import inspect
    engine = create_engine(f"sqlite:///{tmp_path / 'r.db'}")
    assert account_facts.load_deals(engine, 1, "x") == [] and account_facts.accounts(engine) == []
    assert not inspect(engine).has_table(account_facts.DEALS_TABLE)
