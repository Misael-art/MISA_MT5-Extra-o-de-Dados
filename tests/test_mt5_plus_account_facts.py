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


# --- retransmissão, metadado e correção financeira de um ticket já gravado (avaliação de 14/12/2026) ---------

def _qa_pair(**exit_changes):
    entry = {"ticket": 1, "position_id": 5, "symbol": "QA", "magic": 7, "time": 60, "type": 0, "entry": 0, "volume": 1,
             "price": 20, "profit": 0, "commission": -1, "fee": 0, "swap": 0}
    return [entry, {**entry, "ticket": 2, "time": 120, "type": 1, "entry": 1, "price": 30, "profit": 10, **exit_changes}]


def _net(engine, login=11, server="QA"):
    op = projection.operations(account_facts.load_deals(engine, login, server))[0]
    return op["status"], op["net"], [r["code"] for r in op["reasons"]]


def _decision(engine, revision, decision, reason, *, login=11, server="QA"):
    preview = account_facts.preview_revision(engine, revision["id"], login, server, decision)
    return account_facts.resolve_revision(engine, revision["id"], login, server, decision, reason,
                                          expected_version=preview["version"])


def test_financial_correction_is_held_until_an_explicit_decision(tmp_path):
    check_financial_correction_flow(create_engine(f"sqlite:///{tmp_path / 'revisions.db'}"))


def check_financial_correction_flow(engine):
    """Caso da avaliação: líquido 8, repetição sem duplicar, comissão de saída −3 pendente e 6 só após aplicar."""
    first = account_facts.ingest(engine, 11, "QA", _qa_pair(), source="sintetico")
    assert first["added"] == 2 and _net(engine) == ("fechada", 8.0, [])
    again = account_facts.ingest(engine, 11, "QA", _qa_pair(), source="sintetico")
    assert (again["added"], again["retransmitted"], again["financial"]) == (0, 2, 0)
    assert len(account_facts.load_deals(engine, 11, "QA")) == 2 and account_facts.list_revisions(engine, 11, "QA") == []

    corrected = account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3), source="terminal-2")
    assert (corrected["added"], corrected["retransmitted"], corrected["financial"]) == (0, 1, 1)
    status, net, codes = _net(engine)
    assert (status, net, codes) == ("incompleta", None, ["fato_em_revisao"])
    data = projection.performance(projection.operations(account_facts.load_deals(engine, 11, "QA")))
    assert data["summary"]["n"] == 0 and data["incomplete_reasons"] == {"fato_em_revisao": 1}
    assert [d["commission"] for d in account_facts.load_deals(engine, 11, "QA", effective=False)] == [-1.0, -1.0]
    [revision] = account_facts.list_revisions(engine, 11, "QA")
    assert (revision["kind"], revision["state"], revision["ticket"], revision["source"]) == ("financeiro", "pendente", 2,
                                                                                            "terminal-2")
    assert revision["fields"] == [{"field": "commission", "current": -1.0, "observed": -3.0}]
    assert revision["received_at"] and revision["history"] == []

    repeat = account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3), source="terminal-2")
    assert (repeat["financial"], repeat["known"]) == (0, 1)
    assert [r["seen_count"] for r in account_facts.list_revisions(engine, 11, "QA")] == [2]

    with pytest.raises(account_facts.RevisionError) as refused:
        account_facts.resolve_revision(engine, revision["id"], 11, "QA", "aplicar", "  ")
    assert refused.value.code == "parametro_invalido"
    with pytest.raises(account_facts.RevisionError) as other_account:
        account_facts.preview_revision(engine, revision["id"], 11, "Outro", "aplicar")
    assert other_account.value.code == "revisao_inexistente"

    preview = account_facts.preview_revision(engine, revision["id"], 11, "QA", "aplicar")
    applied = account_facts.resolve_revision(engine, revision["id"], 11, "QA", "aplicar", "relatório do MT5 conferido",
                                             expected_version=preview["version"])
    assert applied["state"] == "aplicada" and applied["history"][0]["reason"] == "relatório do MT5 conferido"
    assert _net(engine) == ("fechada", 6.0, [])
    ops = projection.operations(account_facts.load_deals(engine, 11, "QA"))
    assert ops[0]["revised_deals"] == [2] and projection.calendar(ops)["days"][0]["net"] == pytest.approx(6.0)
    assert account_facts.load_deals(engine, 11, "QA")[1]["revision"]["original"] == {"commission": -1.0}
    assert account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3))["retransmitted"] == 2

    with pytest.raises(account_facts.RevisionError) as twice:
        account_facts.resolve_revision(engine, revision["id"], 11, "QA", "aplicar", "de novo",
                                       expected_version=preview["version"])
    assert twice.value.code == "estado_incompativel"
    reopened = _decision(engine, revision, "reabrir", "relatório refeito")
    assert reopened["state"] == "pendente" and _net(engine)[2] == ["fato_em_revisao"]
    rejected = _decision(engine, revision, "rejeitar", "estorno não confirmado")
    assert rejected["state"] == "rejeitada" and _net(engine) == ("fechada", 8.0, [])
    assert [h["decision"] for h in rejected["history"]] == ["aplicar", "reabrir", "rejeitar"]
    assert account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3))["known"] == 1
    assert _net(engine) == ("fechada", 8.0, [])                    # rejeitada não reabre sozinha


def test_metadata_change_is_recorded_without_touching_totals(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'meta.db'}")
    account_facts.ingest(engine, 11, "QA", _qa_pair())
    result = account_facts.ingest(engine, 11, "QA", _qa_pair(comment="ajuste do servidor", campo_novo="x"))
    assert (result["metadata"], result["financial"]) == (1, 0)
    [revision] = account_facts.list_revisions(engine, 11, "QA")
    assert (revision["kind"], revision["state"]) == ("metadado", "registrada")
    assert {f["field"] for f in revision["fields"]} == {"comment", "raw:campo_novo"}
    assert _net(engine) == ("fechada", 8.0, [])
    assert account_facts.load_deals(engine, 11, "QA")[1]["comment"] == ""
    with pytest.raises(account_facts.RevisionError) as refused:
        account_facts.preview_revision(engine, revision["id"], 11, "QA", "aplicar")
    assert refused.value.code == "estado_incompativel"
    assert account_facts.revision_summary(engine, 11, "QA")["metadata"] == 1


def test_revisions_are_isolated_by_account_and_server(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'scope.db'}")
    for login, server in ((11, "QA"), (11, "QA-2"), (12, "QA")):
        account_facts.ingest(engine, login, server, _qa_pair())
    account_facts.ingest(engine, 11, "QA-2", _qa_pair(commission=-3))
    assert _net(engine, 11, "QA") == ("fechada", 8.0, []) and _net(engine, 12, "QA") == ("fechada", 8.0, [])
    assert _net(engine, 11, "QA-2")[2] == ["fato_em_revisao"]
    assert account_facts.list_revisions(engine, 11, "QA") == []
    assert account_facts.revision_summary(engine, 11, "QA-2")["pending"] == 1


def test_reordered_and_divergent_observations_in_one_batch_stay_pending(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'order.db'}")
    entry, exit_ = _qa_pair()
    assert account_facts.ingest(engine, 11, "QA", [exit_, entry])["added"] == 2      # saída antes da entrada
    assert _net(engine) == ("fechada", 8.0, [])
    batch = [dict(exit_, commission=-3), dict(exit_, commission=-4), dict(exit_, commission=-3)]
    result = account_facts.ingest(engine, 11, "QA", batch)
    assert (result["financial"], result["known"]) == (2, 1)
    pending = account_facts.list_revisions(engine, 11, "QA", state="pendente")
    assert sorted((r["fields"][0]["observed"], r["seen_count"]) for r in pending) == [(-4.0, 1), (-3.0, 2)]
    minus3 = next(r for r in pending if r["fields"][0]["observed"] == -3.0)
    _decision(engine, minus3, "aplicar", "conferido")
    assert _net(engine)[2] == ["fato_em_revisao"]                  # −4 continua em dúvida
    minus4 = next(r for r in pending if r["fields"][0]["observed"] == -4.0)
    _decision(engine, minus4, "aplicar", "estorno posterior")
    assert _net(engine) == ("fechada", 5.0, [])
    states = {r["id"]: r["state"] for r in account_facts.list_revisions(engine, 11, "QA")}
    assert states == {minus3["id"]: "substituida", minus4["id"]: "aplicada"}
    # O terminal volta a mandar o original: é uma divergência nova frente ao vigente, não uma retransmissão.
    back = account_facts.ingest(engine, 11, "QA", [exit_])
    assert back["financial"] == 1 and _net(engine)[2] == ["fato_em_revisao"]


def test_late_rectification_and_restart_keep_the_decision(tmp_path):
    path = tmp_path / "late.db"
    engine = create_engine(f"sqlite:///{path}")
    rows = []
    for i in range(300):
        rows += [deal(10 + 2 * i, 1000 + i, BUY, IN, commission=-1, time=1719400000 + i * 60),
                 deal(11 + 2 * i, 1000 + i, SELL, OUT, profit=5, commission=-1, time=1719400030 + i * 60)]
    assert account_facts.ingest(engine, 11, "QA", rows)["added"] == 600
    late = account_facts.ingest(engine, 11, "QA", rows[:2] + [dict(rows[3], commission=-2)])
    assert late["financial"] == 1
    engine.dispose()
    reopened = create_engine(f"sqlite:///{path}")
    ops = {o["position_id"]: o for o in projection.operations(account_facts.load_deals(reopened, 11, "QA"))}
    assert ops[1001]["status"] == "incompleta" and ops[1000]["net"] == pytest.approx(3.0)
    [revision] = account_facts.list_revisions(reopened, 11, "QA")
    _decision(reopened, revision, "aplicar", "nota de corretagem")
    reopened.dispose()
    again = create_engine(f"sqlite:///{path}")
    ops = {o["position_id"]: o for o in projection.operations(account_facts.load_deals(again, 11, "QA"))}
    assert ops[1001]["net"] == pytest.approx(2.0)
    assert projection.performance(list(ops.values()))["summary"]["n"] == 300


def test_rollback_discards_revisions_with_the_failed_receipt(tmp_path):
    from sqlalchemy.exc import IntegrityError
    engine = create_engine(f"sqlite:///{tmp_path / 'rollback.db'}")
    account_facts.ingest(engine, 11, "QA", _qa_pair())
    receipt = {"instance": None, "observed_at_utc": "2026-12-14T12:00:00+00:00", "window_start": "a",
               "window_end": "b", "days": 1, "state": "ok", "read": 2, "incomplete_count": 0, "incomplete_reasons": {}}
    with pytest.raises(IntegrityError):
        account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3) + [deal(9, 9, BUY, IN)], receipt=receipt)
    assert account_facts.list_revisions(engine, 11, "QA") == []
    assert len(account_facts.load_deals(engine, 11, "QA")) == 2
    receipt["instance"] = "principal"
    account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3), receipt=receipt)
    assert account_facts.list_revisions(engine, 11, "QA")[0]["sync_observed_at"] == "2026-12-14T12:00:00+00:00"


def test_concurrent_readers_see_a_consistent_state_and_decisions_are_exclusive(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    engine = create_engine(f"sqlite:///{tmp_path / 'concurrent.db'}")
    account_facts.ingest(engine, 11, "QA", _qa_pair())
    account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3))
    [revision] = account_facts.list_revisions(engine, 11, "QA")

    preview = account_facts.preview_revision(engine, revision["id"], 11, "QA", "aplicar")

    def decide(_):
        try:
            return account_facts.resolve_revision(engine, revision["id"], 11, "QA", "aplicar", "dois leitores",
                                                  expected_version=preview["version"])["state"]
        except account_facts.RevisionError as error:
            return error.code

    def read(_):
        return _net(engine)

    with ThreadPoolExecutor(max_workers=4) as pool:          # decisões e leituras intercaladas
        futures = [pool.submit(read, i) for i in range(4)] + [pool.submit(decide, i) for i in range(2)] + \
                  [pool.submit(read, i) for i in range(4)]
        results = [f.result() for f in futures]
    decisions, readings = results[4:6], results[:4] + results[6:]
    assert sorted(decisions) == ["aplicada", "estado_incompativel"]
    assert all(r in [("fechada", 6.0, []), ("incompleta", None, ["fato_em_revisao"])] for r in readings)
    assert _net(engine) == ("fechada", 6.0, [])
    assert len(account_facts.list_revisions(engine, 11, "QA")[0]["history"]) == 1


def test_large_batches_are_read_in_chunks_by_ticket(tmp_path, monkeypatch):
    from sqlalchemy import event
    engine = create_engine(f"sqlite:///{tmp_path / 'chunks.db'}")
    rows = [deal(i, i, BUY, IN, time=1719400000 + i) for i in range(1, 1201)]
    assert account_facts.ingest(engine, 11, "QA", rows)["added"] == 1200
    statements = []
    event.listen(engine, "before_cursor_execute", lambda c, cur, stmt, params, ctx, many: statements.append((stmt, params)))
    result = account_facts.ingest(engine, 11, "QA", rows[:3] + [deal(5000, 5000, BUY, IN)])
    assert (result["added"], result["retransmitted"]) == (1, 3)
    reads = [p for stmt, p in statements if stmt.lstrip().upper().startswith("SELECT") and "_mt5p_account_deals" in stmt]
    assert reads and all(len(p) <= 4 + 2 for p in reads)            # login, servidor e só os tickets do lote
    full = account_facts.ingest(engine, 11, "QA", rows)
    assert full["retransmitted"] == 1200


def test_confirmation_uses_the_current_financial_revision(tmp_path):
    check_confirmation_uses_the_current_financial_revision(create_engine(f"sqlite:///{tmp_path / 'stale.db'}"))


def check_confirmation_uses_the_current_financial_revision(engine):
    for changes in ({}, {"commission": -3}, {"commission": -3, "profit": 16}):
        account_facts.ingest(engine, 11, "QA", _qa_pair(**changes))
    newer, older = account_facts.list_revisions(engine, 11, "QA", state="pendente")

    def preview(proposal):
        return account_facts.preview_revision(engine, proposal["id"], 11, "QA", "aplicar")

    def apply(proposal):
        return account_facts.resolve_revision(engine, proposal["id"], 11, "QA", "aplicar", "QA conferido",
                                              expected_version=proposal["version"])

    before = preview(older)
    assert before["fields"] == [{"field": "commission", "current": -1, "observed": -3}]
    apply(preview(newer))
    assert _net(engine) == ("incompleta", None, ["fato_em_revisao"])
    with pytest.raises(account_facts.RevisionError, match="Recarregue") as stale:
        apply(before)
    assert stale.value.code == "versao_desatualizada"
    latest = preview(older)
    assert latest["fields"] == [{"field": "profit", "current": 16, "observed": 10}]
    [impact] = latest["impact"]
    assert impact["position_id"] == 5
    assert (impact["current"]["net"], impact["proposed"]["net"]) == (12, 6)
    assert latest["history"] == []
    apply(latest)
    rows = account_facts.load_deals(engine, 11, "QA", effective=False)
    assert len(rows) == 2 and (rows[1]["profit"], rows[1]["commission"]) == (10, -1)
    ops = projection.operations(account_facts.load_deals(engine, 11, "QA"))
    perf = projection.performance(ops)
    assert perf["summary"]["n"] == 1 and perf["summary"]["net"] == perf["ranking"][0]["net"] == 6
    assert perf["curve"][-1]["value"] == projection.calendar(ops)["days"][0]["net"] == 6


def test_superseded_content_starts_a_new_decision_cycle(tmp_path):
    check_superseded_content_starts_a_new_decision_cycle(create_engine(f"sqlite:///{tmp_path / 'cycle.db'}"))


def check_superseded_content_starts_a_new_decision_cycle(engine):
    def apply_pending():
        [pending] = account_facts.list_revisions(engine, 11, "QA", state="pendente")
        return _decision(engine, pending, "aplicar", "QA conferido")

    a, b = _qa_pair(), _qa_pair(commission=-3)
    account_facts.ingest(engine, 11, "QA", a)
    assert account_facts.ingest(engine, 11, "QA", b)["financial"] == 1
    first_b = apply_pending()
    assert account_facts.ingest(engine, 11, "QA", b)["retransmitted"] == 2
    assert account_facts.ingest(engine, 11, "QA", a)["financial"] == 1
    back_to_a = apply_pending()
    assert _net(engine) == ("fechada", 8, [])

    received = account_facts.ingest(engine, 11, "QA", b)
    assert (received["financial"], received["known"]) == (1, 0)
    assert _net(engine) == ("incompleta", None, ["fato_em_revisao"])
    assert account_facts.ingest(engine, 11, "QA", b)["known"] == 1
    second_b = apply_pending()
    assert second_b["id"] != first_b["id"]
    recorded = {r["id"]: r for r in account_facts.list_revisions(engine, 11, "QA")}
    assert recorded[first_b["id"]]["state"] == recorded[back_to_a["id"]]["state"] == "substituida"
    assert [h["decision"] for h in recorded[first_b["id"]]["history"]] == ["aplicar", "substituir"]
    assert len(account_facts.load_deals(engine, 11, "QA")) == 2 and _net(engine) == ("fechada", 6, [])


@pytest.mark.parametrize("change", [{"price": 30.000001}, {"time": 180}, {"volume": 0.5}, {"magic": 8}])
def test_financial_field_changes_are_visible_to_preview(tmp_path, change):
    engine = create_engine(f"sqlite:///{tmp_path / 'fields.db'}")
    account_facts.ingest(engine, 11, "QA", _qa_pair())
    account_facts.ingest(engine, 11, "QA", _qa_pair(**change))
    [pending] = account_facts.list_revisions(engine, 11, "QA", state="pendente")
    view = account_facts.preview_revision(engine, pending["id"], 11, "QA", "aplicar")
    assert {f["field"]: f["observed"] for f in view["fields"]} == change
    assert _net(engine)[2] == ["fato_em_revisao"]
    _decision(engine, pending, "aplicar", "QA conferido")
    assert all(account_facts.load_deals(engine, 11, "QA")[1][key] == value for key, value in change.items())


def test_position_change_suspends_source_and_destination(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'groups.db'}")
    first = _qa_pair()
    second = [dict(d, ticket=d["ticket"] + 2, position_id=6) for d in first]
    account_facts.ingest(engine, 11, "QA", first + second)
    account_facts.ingest(engine, 11, "QA", _qa_pair(position_id=6))
    [pending] = account_facts.list_revisions(engine, 11, "QA", state="pendente")
    view = account_facts.preview_revision(engine, pending["id"], 11, "QA", "aplicar")
    assert [g["position_id"] for g in view["impact"]] == [5, 6]
    assert [g["current"]["net"] for g in view["impact"]] == [8, 8]
    ops = projection.operations(account_facts.load_deals(engine, 11, "QA"))
    assert {op["position_id"] for op in ops if op["status"] == "incompleta"} == {5, 6}
    assert all("fato_em_revisao" in {r["code"] for r in op["reasons"]} for op in ops)
    _decision(engine, pending, "rejeitar", "QA posição original confirmada")
    assert projection.performance(projection.operations(account_facts.load_deals(engine, 11, "QA")))["summary"]["net"] == 16


def test_version_survives_reload_and_invalidates_when_position_effect_changes(tmp_path):
    path = tmp_path / "effect.db"
    engine = create_engine(f"sqlite:///{path}")
    entry, exit_ = _qa_pair()
    account_facts.ingest(engine, 11, "QA", [exit_])
    account_facts.ingest(engine, 11, "QA", [dict(exit_, commission=-3)])
    [pending] = account_facts.list_revisions(engine, 11, "QA", state="pendente")
    version = account_facts.preview_revision(engine, pending["id"], 11, "QA", "aplicar")["version"]
    engine.dispose()
    engine = create_engine(f"sqlite:///{path}")
    assert version == account_facts.preview_revision(engine, pending["id"], 11, "QA", "aplicar")["version"]
    account_facts.ingest(engine, 11, "QA", [entry])
    with pytest.raises(account_facts.RevisionError) as stale:
        account_facts.resolve_revision(engine, pending["id"], 11, "QA", "aplicar", "QA conferido",
                                       expected_version=version)
    assert stale.value.code == "versao_desatualizada"
    assert account_facts.list_revisions(engine, 11, "QA")[0]["history"] == []
    _decision(engine, pending, "aplicar", "QA após a chegada da entrada")
    assert _net(engine) == ("fechada", 6, [])


def test_reopening_does_not_make_an_old_confirmation_valid_again(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'reopen.db'}")
    account_facts.ingest(engine, 11, "QA", _qa_pair())
    account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3))
    [pending] = account_facts.list_revisions(engine, 11, "QA", state="pendente")
    original = account_facts.preview_revision(engine, pending["id"], 11, "QA", "aplicar")
    _decision(engine, pending, "rejeitar", "QA nota original")
    _decision(engine, pending, "reabrir", "QA nova nota")
    reopened = account_facts.preview_revision(engine, pending["id"], 11, "QA", "aplicar")
    assert original["fields"] == reopened["fields"] and original["version"] != reopened["version"]
    with pytest.raises(account_facts.RevisionError) as stale:
        account_facts.resolve_revision(engine, pending["id"], 11, "QA", "aplicar", "QA nota original",
                                       expected_version=original["version"])
    assert stale.value.code == "versao_desatualizada"


def test_concurrent_decisions_for_different_revisions_are_exclusive(tmp_path):
    url = f"sqlite:///{tmp_path / 'competition.db'}"
    first, second = create_engine(url), create_engine(url)
    check_concurrent_decisions_for_different_revisions(first, second)


def check_concurrent_decisions_for_different_revisions(first, second):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    for changes in ({}, {"commission": -3}, {"commission": -3, "profit": 16}):
        account_facts.ingest(first, 11, "QA", _qa_pair(**changes))
    proposals = [account_facts.preview_revision(first, r["id"], 11, "QA", "aplicar")
                 for r in account_facts.list_revisions(first, 11, "QA", state="pendente")]
    ready = Barrier(2)

    def decide(engine, proposal):
        ready.wait(timeout=5)
        try:
            return account_facts.resolve_revision(engine, proposal["id"], 11, "QA", "aplicar", "QA concorrência",
                                                  expected_version=proposal["version"])["state"]
        except account_facts.RevisionError as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        children = [pool.submit(decide, engine, proposal) for engine, proposal in zip((first, second), proposals)]
        assert sorted(child.result() for child in children) == ["aplicada", "versao_desatualizada"]
    rows = {r["state"]: r for r in account_facts.list_revisions(first, 11, "QA")}
    assert set(rows) == {"aplicada", "pendente"}
    assert len(rows["aplicada"]["history"]) == 1 and not rows["pendente"]["history"]
    assert _net(first) == ("incompleta", None, ["fato_em_revisao"])


def test_decision_and_audit_rollback_together(tmp_path):
    from sqlalchemy import event
    engine = create_engine(f"sqlite:///{tmp_path / 'decision-rollback.db'}")
    account_facts.ingest(engine, 11, "QA", _qa_pair())
    account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3))
    [pending] = account_facts.list_revisions(engine, 11, "QA", state="pendente")
    preview = account_facts.preview_revision(engine, pending["id"], 11, "QA", "aplicar")

    def fail_context(connection, cursor, statement, parameters, context, executemany):
        if statement.startswith(f"INSERT INTO {account_facts.decision_contexts.name}"):
            raise RuntimeError("falha sintética no recibo da decisão")

    event.listen(engine, "before_cursor_execute", fail_context)
    try:
        with pytest.raises(RuntimeError, match="falha sintética"):
            account_facts.resolve_revision(engine, pending["id"], 11, "QA", "aplicar", "QA conferido",
                                           expected_version=preview["version"])
    finally:
        event.remove(engine, "before_cursor_execute", fail_context)
    [retained] = account_facts.list_revisions(engine, 11, "QA")
    assert retained["state"] == "pendente" and retained["history"] == []
    assert _net(engine) == ("incompleta", None, ["fato_em_revisao"])
    _decision(engine, pending, "aplicar", "QA nova tentativa")
    assert _net(engine) == ("fechada", 6, [])


def test_legacy_decision_history_stays_readable_and_rejection_is_respected(tmp_path):
    from sqlalchemy import inspect
    engine = create_engine(f"sqlite:///{tmp_path / 'legacy.db'}")
    account_facts.ingest(engine, 11, "QA", _qa_pair())
    account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3))
    [revision] = account_facts.list_revisions(engine, 11, "QA")
    _decision(engine, revision, "rejeitar", "QA decisão anterior")
    assert _net(engine) == ("fechada", 8, [])
    # Reproduz a forma persistida antes de existir um contexto por decisão.
    account_facts.decision_contexts.drop(engine)
    assert account_facts.list_revisions(engine, 11, "QA")[0]["history"][0]["reason"] == "QA decisão anterior"
    assert not inspect(engine).has_table(account_facts.decision_contexts.name)
    assert account_facts.ingest(engine, 11, "QA", _qa_pair(commission=-3))["known"] == 1
    assert inspect(engine).has_table(account_facts.decision_contexts.name)
    _decision(engine, revision, "reabrir", "QA nova nota")
    applied = _decision(engine, revision, "aplicar", "QA nota conferida")
    assert len(applied["history"]) == 3 and applied["history"][-1]["version"]
    assert _net(engine) == ("fechada", 6, [])


# --- ordens históricas: mesma transação dos deals, recibo próprio, divergência contada e páginas estáveis -------

def _order(ticket, done, state=4, **extra):
    return {"ticket": ticket, "time_setup": done - 5, "time_done": done, "time_done_msc": done * 1000, "type": 0,
            "state": state, "magic": 7, "symbol": "QA", "position_id": ticket, **extra}


def _order_receipt(read, state="ok"):
    return {"instance": "principal", "observed_at_utc": f"2026-12-14T12:00:{read:02d}+00:00", "window_start": "a",
            "window_end": "b", "days": 1, "state": state, "read": read}


def test_order_history_shares_the_deal_transaction(tmp_path):
    check_order_history_transaction(create_engine(f"sqlite:///{tmp_path / 'orders.db'}"))


def check_order_history_transaction(engine):
    from sqlalchemy.exc import IntegrityError
    assert account_facts.order_history(engine, 11, "QA") is None                 # nunca consultado
    with pytest.raises(IntegrityError):
        account_facts.ingest(engine, 11, "QA", _qa_pair(), order_rows=[_order(1, 100)],
                             order_receipt={**_order_receipt(1), "instance": None})
    assert account_facts.load_deals(engine, 11, "QA") == [] and account_facts.order_history(engine, 11, "QA") is None
    result = account_facts.ingest(engine, 11, "QA", _qa_pair(), order_rows=[_order(1, 100), _order(2, 200)],
                                  order_receipt=_order_receipt(2))
    assert result["added"] == 2 and result["orders"] == {"added": 2, "divergent": 0}
    again = account_facts.ingest(engine, 11, "QA", [], order_rows=[_order(1, 100), _order(2, 200, state=2)],
                                 order_receipt=_order_receipt(3))
    assert again["orders"] == {"added": 0, "divergent": 1}
    page = account_facts.order_history(engine, 11, "QA")
    assert [o["ticket"] for o in page["items"]] == [2, 1] and page["items"][0]["state"] == 4
    assert page["state"] == "divergente" and page["last_attempt"]["divergent_tickets"] == [2] and page["total"] == 2
    assert page["last_sync"]["divergent_tickets"] == []
    assert account_facts.order_history(engine, 11, "Outro") is None


def test_orders_without_time_sort_last_and_are_read_in_chunks(tmp_path):
    from sqlalchemy import event
    engine = create_engine(f"sqlite:///{tmp_path / 'chunks-orders.db'}")
    rows = [_order(i, 1000 + i) for i in range(1, 2001)] + [{"ticket": 9999, "type": 0, "state": 2}]
    assert account_facts.ingest(engine, 11, "QA", [], order_rows=rows,
                                order_receipt=_order_receipt(1))["orders"]["added"] == 2001
    statements = []
    event.listen(engine, "before_cursor_execute", lambda c, cur, stmt, params, ctx, many: statements.append((stmt, params)))
    account_facts.ingest(engine, 11, "QA", [], order_rows=rows[:2], order_receipt=_order_receipt(2))
    reads = [p for stmt, p in statements if stmt.lstrip().upper().startswith("SELECT") and "_mt5p_account_orders" in stmt]
    assert reads and all(len(p) <= 2 + 2 for p in reads)
    first = account_facts.order_history(engine, 11, "QA", limit=1)
    assert first["items"][0]["ticket"] == 2000 and first["next"].endswith(f":{3000 * 1000}:2000")
    tickets, cursor = [], None
    while True:
        page = account_facts.order_history(engine, 11, "QA", limit=700, cursor=cursor)
        tickets += [o["ticket"] for o in page["items"]]
        if page["next"] is None:
            break
        cursor = tuple(map(int, page["next"].split(":")))
    assert tickets == list(range(2000, 0, -1)) + [9999]
    assert page["items"][-1]["provenance"]["time_known"] is False


def test_order_pagination_preserves_legacy_rows_and_exact_ticket(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'legacy-orders.db'}")
    high_ticket = 2**53 + 1
    account_facts.ingest(engine, 11, "QA", [], order_rows=[_order(1, 100), _order(high_ticket, 200)],
                         order_receipt=_order_receipt(2))
    account_facts.order_memberships.drop(engine)
    account_facts.order_contexts.drop(engine)
    first = account_facts.order_history(engine, 11, "QA", limit=1)
    assert first["items"][0]["ticket_text"] == str(high_ticket)
    assert first["last_sync"]["account_currency"] is None
    assert account_facts.account_snapshot(engine, 11, "QA")["account_currency"] is None
    account_facts.ingest(engine, 11, "QA", [], order_rows=[_order(3, 150)],
                         order_receipt={**_order_receipt(1), "account_currency": "USD"})
    second = account_facts.order_history(engine, 11, "QA", limit=1, cursor=tuple(map(int, first["next"].split(":"))))
    assert [row["ticket"] for row in second["items"]] == [1] and second["next"] is None
    assert second["last_sync"]["account_currency"] is None
    assert account_facts.order_history(engine, 11, "QA")["last_sync"]["account_currency"] == "USD"
    assert account_facts.account_snapshot(engine, 11, "QA")["account_currency"] == "USD"
    assert account_facts.account_snapshot(engine, 11, "Outra")["account_currency"] is None
    assert account_facts.account_snapshot(engine, 12, "QA")["account_currency"] is None


def test_contradictory_unseen_order_has_no_arbitrary_original(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'contradictory-orders.db'}")
    result = account_facts.ingest(engine, 11, "QA", [], order_rows=[_order(1, 100), _order(1, 100, state=2)],
                                  order_receipt=_order_receipt(2))
    assert result["orders"] == {"added": 0, "divergent": 1}
    history = account_facts.order_history(engine, 11, "QA")
    assert not history["items"] and history["state"] == "divergente" and history["last_sync"] is None
    account_facts.ingest(engine, 11, "QA", [], order_rows=[_order(1, 100, state=2)], order_receipt=_order_receipt(1))
    recovered = account_facts.order_history(engine, 11, "QA")
    assert recovered["recovered"] and recovered["items"][0]["state"] == 2


def test_reconciliation_bounds_working_set_and_rolls_back_all_chunks(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'bounded.db'}")
    check_bounded_reconciliation(engine, monkeypatch)


def check_bounded_reconciliation(engine, monkeypatch):
    from sqlalchemy.exc import IntegrityError

    observed = []
    original = account_facts._stored

    def measure(connection, login, server, tickets):
        observed.append(len(tickets))
        return original(connection, login, server, tickets)

    monkeypatch.setattr(account_facts, "_stored", measure)
    count = account_facts._CHUNK * 2 + 1
    rows = [deal(i, i, BUY, IN) for i in range(1, count + 1)]
    corrected = dict(rows[0], commission=-3)
    observations = rows[:account_facts._CHUNK] + [corrected] + rows[account_facts._CHUNK:] + [corrected]
    receipt = {"instance": "principal", "observed_at_utc": "2026-12-13T22:29:00+00:00",
               "window_start": "2024-06-01T00:00:00", "window_end": "2024-06-30T00:00:00",
               "days": 29, "state": "ok", "read": len(observations), "incomplete_count": 0, "incomplete_reasons": {}}
    with pytest.raises(IntegrityError):
        account_facts.ingest(engine, 11, "QA", observations, receipt={**receipt, "instance": None})
    assert account_facts.load_deals(engine, 11, "QA") == []
    assert account_facts.list_revisions(engine, 11, "QA") == []
    first = account_facts.ingest(engine, 11, "QA", observations, receipt=receipt)
    assert first == dict(added=count, financial=1, metadata=0, known=1, retransmitted=0)
    assert account_facts.latest_sync(engine, 11, "QA")["added"] == count
    repeated = account_facts.ingest(engine, 11, "QA", observations)
    assert repeated == dict(added=0, financial=0, metadata=0, known=2, retransmitted=count)
    assert [r["seen_count"] for r in account_facts.list_revisions(engine, 11, "QA")] == [4]
    assert max(observed) <= account_facts._CHUNK


def test_concurrent_magic_labels_survive_restart_without_changing_facts(tmp_path):
    url = f"sqlite:///{tmp_path / 'tags.db'}"
    first, second = create_engine(url), create_engine(url)
    check_concurrent_magic_labels(first, second)
    first.dispose()
    second.dispose()
    reopened = create_engine(url)
    assert account_facts.account_snapshot(reopened, 11, "QA")["magic_tags"]["7"]["version"] == 1
    assert _net(reopened)[1] == 8
    reopened.dispose()


def check_concurrent_magic_labels(first, second):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    account_facts.ingest(first, 11, "QA", _qa_pair())
    account_facts.ingest(first, 12, "QA", _qa_pair())
    original = account_facts.account_snapshot(first, 11, "QA")
    assert original["magic_tags"] == {}
    ready = Barrier(2)

    def change(engine, name):
        ready.wait(timeout=5)
        try:
            return account_facts.name_magic(engine, 11, "QA", "7", name, "#1155aa", "", 0)["label"]
        except account_facts.RevisionError as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(change, first, "Leste"), pool.submit(change, second, "Oeste")]
        results = {job.result() for job in jobs}
    current = account_facts.account_snapshot(second, 11, "QA")
    assert results == {"conflito", current["magic_tags"]["7"]["label"]} and len(results) == 2
    assert current["magic_tags"]["7"]["version"] == 1
    assert {**current, "magic_tags": {}} == original
    assert account_facts.account_snapshot(second, 12, "QA")["magic_tags"] == {}
