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


def test_deals_and_receipt_share_transaction(tmp_path):
    check_deals_and_receipt_transaction(create_engine(f"sqlite:///{tmp_path / 'receipt.db'}"))


def check_deals_and_receipt_transaction(engine):
    from sqlalchemy.exc import IntegrityError

    rows = [deal(1, 9, 0, 0), deal(2, 9, 1, 1, profit=10)]
    receipt = {"instance": "principal", "observed_at_utc": "2026-12-13T22:29:00+00:00",
               "window_start": "2024-06-01T00:00:00", "window_end": "2024-06-30T00:00:00",
               "days": 29, "state": "ok", "read": 2, "incomplete_count": 0, "incomplete_reasons": {}}
    with pytest.raises(IntegrityError):
        account_facts.ingest_deals(engine, 42, "Demo", rows, receipt={**receipt, "instance": None})
    assert account_facts.load_deals(engine, 42, "Demo") == []
    assert account_facts.latest_sync(engine, 42, "Demo") is None

    assert account_facts.ingest_deals(engine, 42, "Demo", rows, receipt=receipt) == 2
    assert len(account_facts.load_deals(engine, 42, "Demo")) == 2
    assert account_facts.latest_sync(engine, 42, "Demo")["added"] == 2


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


def test_win_rates_use_distinct_denominators():
    # Quatro ganhos, quatro perdas e dois zeros dão 40% no total e 50% nas decididas.
    values = [10, 10, 10, 10, -5, -5, -5, -5, 0, 0]
    deals = []
    for i, value in enumerate(values):
        deals += [deal(100 + 2 * i, i + 1, 0, 0, time=1719400000 + i * 60),
                  deal(101 + 2 * i, i + 1, 1, 1, profit=value, time=1719400030 + i * 60)]
    operations = projection.operations(deals)
    performance = projection.performance(operations)
    for summary in (performance["summary"], performance["ranking"][0],
                    projection.calendar_day(operations, "2024-06-26")["summary"]):
        assert summary["win_rate"] == pytest.approx(0.4)
        assert summary["win_rate_decided"] == pytest.approx(0.5)
        assert summary["metric_version"] == 2
        assert (summary["wins"], summary["losses"], summary["zeros"]) == (4, 4, 2)
        assert summary["small_sample"] is True


@pytest.mark.parametrize(("values", "expected_rate"), [([], None), ([0, 0], None), ([0, -5], 0.0), ([0, 1e-12], 1.0)])
def test_win_rate_decided_distinguishes_zero_and_missing_denominator(values, expected_rate):
    assert stats.metrics(values)["win_rate_decided"] == expected_rate
    if not values:
        assert projection.performance([])["summary"]["win_rate_decided"] is None


def test_netting_reversal_is_marked_and_calendar_uses_server_exit_date():
    deals = [deal(1, 50, 0, 0, time=1719442800), deal(2, 50, 1, 2, profit=15, volume=2.0, time=1719446400),
             deal(3, 50, 0, 1, profit=-4, time=1719532800)]
    ops = projection.operations(deals)
    assert ops[0]["reversal"] is True and ops[0]["status"] == "fechada"
    cal = projection.calendar(ops)
    assert [d["date"] for d in cal["days"]] == ["2024-06-28"]
    assert cal["grouping"] == "saída" and "sessão do instrumento" in cal["clock"]["note"]


def test_invalid_pnl_stays_out_of_metrics():
    deals = [deal(1, 9, 0, 0), deal(2, 9, 1, 1, profit=None)]
    data = projection.performance(projection.operations(deals))
    assert [i["position_id"] for i in data["incomplete"]] == [9] and data["summary"]["n"] == 0


def test_reading_never_creates_the_table(tmp_path):
    from sqlalchemy import inspect
    engine = create_engine(f"sqlite:///{tmp_path / 'r.db'}")
    assert account_facts.load_deals(engine, 1, "x") == [] and account_facts.accounts(engine) == []
    assert not inspect(engine).has_table(account_facts.DEALS_TABLE)


# --- cobertura e atribuição (auditoria da prévia 7cb1e55): incompleto nunca entra como fechado ----------------

BUY, SELL, IN, OUT, INOUT, OUT_BY = 0, 1, 0, 1, 2, 3


def _by_id(deals):
    return {o["position_id"]: o for o in projection.operations(deals)}


def _codes(op):
    return [r["code"] for r in op["reasons"]]


def test_exit_whose_entry_is_outside_the_window_is_incomplete_and_excluded():
    deals = [deal(1, 7, SELL, OUT, profit=40, time=1719403600),                      # entrada antes da janela
             deal(2, 8, BUY, IN, time=1719400000), deal(3, 8, SELL, OUT, profit=10, time=1719403600)]
    ops = _by_id(deals)
    assert ops[7]["status"] == "incompleta" and _codes(ops[7]) == ["entrada_fora_da_janela"]
    assert ops[7]["exit_time"] is None and ops[7]["net"] is None
    data = projection.performance(list(ops.values()))
    assert data["summary"]["n"] == 1 and data["summary"]["net"] == pytest.approx(10)
    assert data["incomplete_count"] == 1 and data["incomplete_reasons"] == {"entrada_fora_da_janela": 1}
    assert [r["n"] for r in data["ranking"]] == [1] and [c["position_id"] for c in data["curve"]] == [8]
    cal = projection.calendar(list(ops.values()))
    assert sum(d["n"] for d in cal["days"]) == 1 and cal["excluded"]["incompleta"] == 1


def test_reversal_with_new_balance_still_open_is_incomplete():
    deals = [deal(1, 50, BUY, IN, volume=1.0), deal(2, 50, SELL, INOUT, profit=15, volume=3.0, time=1719446400)]
    op = _by_id(deals)[50]
    assert op["status"] == "incompleta" and _codes(op) == ["reversao_com_saldo_aberto"]
    assert op["reversal"] is True and op["open_volume"] == pytest.approx(2.0)
    data = projection.performance([op])
    assert data["summary"]["n"] == 0 and data["curve"] == [] and data["incomplete_count"] == 1
    assert projection.calendar([op])["days"] == []


def test_complete_reversal_is_one_closed_operation_with_both_legs():
    deals = [deal(1, 50, BUY, IN, commission=-1), deal(2, 50, SELL, INOUT, profit=15, volume=2.0, commission=-2,
                                                        time=1719446400),
             deal(3, 50, BUY, OUT, profit=-4, commission=-1, time=1719532800)]
    op = _by_id(deals)[50]
    assert op["status"] == "fechada" and op["reversal"] is True and op["legs"] == 2
    assert op["net"] == pytest.approx(7.0) and op["open_volume"] == 0


def test_missing_commission_is_never_summed_as_zero():
    deals = [deal(1, 9, BUY, IN), deal(2, 9, SELL, OUT, profit=10, commission=None, time=1719403600)]
    op = _by_id(deals)[9]
    assert op["status"] == "incompleta" and _codes(op) == ["custo_ausente"]
    assert "commission" in op["reasons"][0]["message"] and op["net"] is None and op["pnl_valid"] is False
    assert projection.performance([op])["summary"]["n"] == 0


def test_missing_profit_and_missing_swap_or_fee_are_incomplete():
    deals = [deal(1, 9, BUY, IN, swap=None), deal(2, 9, SELL, OUT, profit=None, fee=None, time=1719403600)]
    op = _by_id(deals)[9]
    assert set(_codes(op)) == {"lucro_ausente", "custo_ausente"} and op["net"] is None


def test_partial_exits_close_only_when_the_volume_is_covered():
    partial = [deal(1, 9, BUY, IN, volume=2.0), deal(2, 9, SELL, OUT, profit=5, volume=1.0, time=1719403600)]
    op = _by_id(partial)[9]
    assert op["status"] == "aberta" and op["partial"] is True and op["open_volume"] == pytest.approx(1.0)
    assert projection.performance([op])["summary"]["n"] == 0
    full = partial + [deal(3, 9, SELL, OUT, profit=7, volume=1.0, time=1719407200)]
    op = _by_id(full)[9]
    assert op["status"] == "fechada" and op["net"] == pytest.approx(12) and op["exit_time"] == 1719407200
    scaled = [deal(1, 9, BUY, IN, volume=1.0), deal(2, 9, BUY, IN, volume=1.0, time=1719401000),
              deal(3, 9, SELL, OUT, profit=3, volume=2.0, time=1719403600)]
    assert _by_id(scaled)[9]["status"] == "fechada" and _by_id(scaled)[9]["volume"] == pytest.approx(2.0)


def test_exit_larger_than_the_covered_entry_is_incomplete():
    deals = [deal(1, 9, BUY, IN, volume=1.0), deal(2, 9, SELL, OUT, profit=10, volume=2.0, time=1719403600)]
    op = _by_id(deals)[9]
    assert op["status"] == "incompleta" and _codes(op) == ["saida_maior_que_entrada"]


def test_position_with_distinct_origins_is_not_attributed_to_one_magic():
    deals = [deal(1, 9, BUY, IN, magic=77), deal(2, 9, SELL, OUT, profit=10, magic=0, time=1719403600)]
    op = _by_id(deals)[9]
    assert op["status"] == "incompleta" and _codes(op) == ["origens_distintas"] and op["magics"] == [0, 77]
    data = projection.performance([op])
    assert data["ranking"] == [] and data["incomplete"][0]["position_id"] == 9


def test_close_by_opposite_position_counts_as_exit():
    deals = [deal(1, 9, BUY, IN), deal(2, 9, SELL, OUT_BY, profit=3, time=1719403600)]
    assert _by_id(deals)[9]["status"] == "fechada"


def test_incomplete_cases_stay_out_of_streaks():
    deals = [deal(1, 1, BUY, IN, time=1719400000), deal(2, 1, SELL, OUT, profit=-5, time=1719400100),
             deal(3, 2, SELL, OUT, profit=-5, time=1719400200),                       # sem entrada: fora
             deal(4, 3, BUY, IN, time=1719400300), deal(5, 3, SELL, OUT, profit=-5, time=1719400400)]
    summary = projection.performance(projection.operations(deals))["summary"]
    assert summary["n"] == 2 and summary["streaks"]["losses"] == 2


def test_calendar_declares_the_assumed_clock_and_does_not_claim_the_instrument_session():
    deals = [deal(1, 9, BUY, IN), deal(2, 9, SELL, OUT, profit=1, time=1719446400)]
    cal = projection.calendar(projection.operations(deals))
    assert cal["clock"]["basis"] == "time do deal como o MT5 entrega"
    assert cal["clock"]["verified_on_terminal"] is False and cal["clock"]["instrument_session"] is False
