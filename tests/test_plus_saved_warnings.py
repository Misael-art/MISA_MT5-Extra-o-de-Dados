"""O histórico explica as premissas originais, inclusive em bases que mudaram."""
import pytest

from mt5_extracao import asset_table
from mt5_extracao.api import run_book
from mt5_extracao.api.batch_history import LocalBatchHistory
from mt5_extracao.robots import catalog, matrix
from mt5_extracao.robots.saved_evidence import financial_status, displayed_returns, veto_count
from mt5_extracao.trade_analytics import ledger
from tests.test_mt5_plus_studies import env
from tests.test_plus_batch_review import BODY, BATCH, _submit, _review, wait
from tests.test_robots_matrix import run


KEY = "python:ema_atr"
MISSING = "Não confiável · contrato ausente"
DOCUMENTED = dict(spec_known=True, exploratory=False, financial_evidence={"state": "documented"})


def partial(db, symbol="X"):
    robot = catalog.get_robot(catalog.python_robots(), KEY)
    record = run(db, robot, symbol, "M5", 130, source="backtest", trades=2, spec_known=False)
    rows = [dict(exit_time="2025-06-01 09:00", pnl=230., volume=1.),
            dict(entry_time="2025-06-01 10:00", exit_time="2025-06-01 11:00", pnl=-100., volume=1., direction=-1)]
    ledger.save_trades(db, record["run_id"], rows, robot_key=KEY, symbol=symbol, timeframe="M5", source="python")
    return record


def check_legacy(db):
    record = partial(db)
    db.save_symbol_spec("X", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                 volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                 currency_profit="BRL"), source="synthetic_test")
    # A atualização posterior do cadastro não deve ser aplicada ao histórico.
    book = run_book.book(db, record["run_id"])
    assert book["financial_status"]["label"] == MISSING
    assert book["veto_count"] is None and book["total_vetoes"] is None
    assert book["subject"] is None and not book["evidence"]
    assert book["trades"][0]["direction"] is None and book["trades"][0]["entry_time"] is None
    assert book["trades"][0]["entry_reason"] is None
    assert book["trades"][1]["direction"] == -1
    assert any("sem lado" in msg for msg in book["issues"])
    assert run_book.history(db)["items"][0]["financial_status"] == book["financial_status"]
    return record


def test_legacy_ledger_across_screens(env):
    client, ctx = env()
    record = check_legacy(ctx.db)
    shown = client.get("/api/robots/"+KEY).json()["runs"][0]
    assert MISSING in shown["notes"]
    rows = client.get("/api/data/base").json()["rows"]
    item = next(r for r in rows if r["symbol"] == "X" and r["timeframe_name"] == "M5")
    assert item["return_evidence"]["label"] == MISSING
    assert item["return_evidence"]["runs"] == [dict(run_id=record["run_id"], robot=KEY)]
    assert item["profit"] == pytest.approx(.013)
    assert all(not r["return_evidence"] for r in rows if r is not item)
    cell = matrix.build(ctx.db, ctx.config)["cells"][0]
    assert cell["financial_status"]["label"] == MISSING and cell["status"] == matrix.UNRELIABLE
    raw = {"result": {"batch": [dict(exploratory=True, run=record)]}}
    page = LocalBatchHistory._screen(raw, 0, 10)["result"]
    assert page["batch"][0]["financial_status"]["label"] == MISSING


def test_evidence_follows_return_including_ties():
    def make(key, net, ident, known=True, source="backtest"):
        return dict(symbol="S", timeframe="H1", source=source, robot_key=key, run_id=ident,
                    metrics=dict(DOCUMENTED, spec_known=known, net_profit=net, return_pct=net/100.))

    rows = [make("c", 90, "hidden", False, next(iter(catalog.HIDDEN_RUN_SOURCES))),
            make("a", 7, "current"), make("b", 2, "other", False), make("a", 61, "old", False)]
    key = ("S", "H1")

    def state():
        latest = {}
        cells = asset_table.profit_cells(rows, latest=latest)
        observed = displayed_returns(cells, latest)[key]
        return asset_table.profit_of(cells, *key), observed["code"], sorted(r["run_id"] for r in observed["runs"])

    assert state() == (.07, "documented", ["current"])
    rows.insert(0, make("b", 7, "tie", False))
    assert state() == (.07, "missing", ["current", "tie"])
    rows[:0] = [make("a", -6, "loss", False), make("b", -1, "lower")]
    assert state() == (-.01, "documented", ["lower"])
    assert asset_table.profit_leaders({"none": (None, .30), "x": (0., 0.)}) == (0., ["x"])


@pytest.mark.parametrize(("given", "code"), [
    ({}, "unknown"), ({"spec_known": True}, "unknown"), (DOCUMENTED, "documented"),
    (dict(DOCUMENTED, spec_known=False), "missing"), (dict(DOCUMENTED, exploratory=True), "exploratory"),
    (dict(DOCUMENTED, financial_evidence={"state": "blocked"}), "blocked"),
    (dict(DOCUMENTED, financial_evidence={"state": "exploratory"}), "exploratory")])
def test_finance_never_infers_approval(given, code):
    result = financial_status(given)
    assert result["code"] == code and result["limited"] == (code != "documented")
    assert financial_status(given, planned=True)["limited"]


def test_missing_veto_count_is_distinct_from_zero(env):
    _, ctx = env()
    robot = catalog.get_robot(catalog.python_robots(), KEY)
    recorded = run(ctx.db, robot, "X", "M5", 0, source="backtest", trades=0, entry_vetoes={})
    book = run_book.book(ctx.db, recorded["run_id"])
    assert book["veto_count"] == book["total_vetoes"] == 0
    assert veto_count({"entry_vetoes": {"minimum_volume": 1, "session": 3}}) == 4
    for value in (None, [], {"bad": -1}, {"bad": "3"}, {"bad": True}):
        assert veto_count({"entry_vetoes": value}) is None


def test_finished_batch_refreshes_inventory_and_catalog(env):
    client, ctx = env()

    def runs():
        return next(r["runs"] for r in client.get("/api/robots").json()["items"] if r["key"] == KEY)

    def series():
        return next(r for r in client.get("/api/data/base").json()["rows"]
                    if r["symbol"] == "X" and r["timeframe_name"] == "M5")

    assert runs() == 0 and not series()["return_evidence"]
    job = wait(client, _submit(client, _review(client, BODY)).json())
    assert job["state"] == "concluido"
    record = client.get(BATCH+"?limit=1").json()["latest"]["result"]["batch"][0]
    assert runs() == 1
    assert record["financial_status"]["code"] == "exploratory"
    assert series()["return_evidence"]["runs"][0]["run_id"] == record["run"]["run_id"]
    # Uma leitura iniciada antes da conclusão termina depois da invalidação.
    ctx.invalidate_results()
    def late():
        ctx.invalidate_results()
        return "old"
    ctx.cached("robots", 60, late)
    assert ctx.cached("robots", 60, lambda: "new") == "new"
