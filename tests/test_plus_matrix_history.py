"""O histórico de uma célula distingue os ensaios e usa a fonte do método."""
import pytest

from mt5_extracao.api import run_book
from mt5_extracao.api.studies import StudyError
from mt5_extracao.robots import catalog, matrix
from tests.test_mt5_plus_studies import env, _bars
from tests.test_robots_matrix import run


def exercise_history(db):
    robots = {r.key: r for r in catalog.python_robots()}
    ema, other = (robots["python:" + key] for key in ("ema_atr", "donchian"))
    # Mesmo instante: a ordem é completada pelo id como no carregamento da matriz.
    selection = [run(db, ema, "QA", "M5", 100-i, source="backtest", method_variant="Regra " + str(i),
                     method={"Compra": "Na abertura"}, exploratory=True) for i in range(29)]
    ids = sorted((r["run_id"] for r in selection), reverse=True)
    for rob, name, tf in ((ema, "QA", "M15"), (ema, "OUTRA", "M5"), (other, "QA", "M5")):
        run(db, rob, name, tf, 100, source="backtest")
    excluded = run(db, ema, "QA", "M5", 23, source="strategy tester", when="2025-12-31 09:00:00")
    data = matrix.build(db, None, [ema, other])
    cell, = [c for c in data["cells"] if (c["robot"], c["symbol"], c["timeframe"]) == (ema.key,"QA","M5")]
    latest = next(r for r in selection if r["run_id"] == ids[0])
    assert cell["status"] == matrix.EXPLORATORY and cell["run_id"] == ids[0]
    assert cell["source_timeframe"] == "M5" and cell["variant"] == latest["metrics"]["method_variant"]
    assert data["robots"][0]["positive_run_ids"] == [c["run_id"] for c in matrix.positives(data, ema.key)]
    assert cell["run_id"] not in data["robots"][0]["positive_run_ids"]
    first = run_book.history(db, series_of=ids[0])
    assert len(first["items"]) == 25 and first["more"]
    new = run(db, ema, "QA", "M5", 50, source="backtest", when="2026-01-02 20:00:00")
    last = run_book.history(db, first["size"], ids[0])
    assert not last["more"]
    assert [r["run_id"] for r in first["items"] + last["items"]] == ids
    assert run_book.history(db)["items"][0]["run_id"] == new["run_id"]
    with pytest.raises(StudyError):
        run_book.history(db, series_of=excluded["run_id"])
    return ids


def test_pages_are_bound_to_the_last_visible_record(env):
    client, ctx = env()
    ids = exercise_history(ctx.db)
    get = lambda key: client.get("/api/backtests/book", params={"series_of":key, "offset":25})
    assert get("inexistente").status_code == 404 and get("").status_code == 422
    assert [r["run_id"] for r in get(ids[0]).json()["items"]] == ids[25:]


def test_cross_uses_m1_and_does_not_claim_it_can_target_m1(env):
    client, ctx = env()
    assert ctx.db.save_ohlcv_data("ORIGEM", "1 minuto", _bars(1300, "min"))
    key = "python:super_atr_cross"
    data = client.get("/api/results-matrix").json()
    robot = next(item for item in data["robots"] if item["key"] == key)
    assert robot["source_timeframe"] == "M1"
    assert set(robot["targets"]) == {"M3", "M5", "M10", "M15", "M30", "H1"}
    assert set(robot["targets"]) <= set(data["timeframes"])
    assert matrix.cell_status(data, key, "ORIGEM", "M1") == matrix.INCOMPATIBLE
    assert matrix.cell_status(data, key, "ORIGEM", "M5") == matrix.UNTESTED
    assert matrix.cell_status(data, key, "X", "M5") == matrix.NO_DATA
    assert matrix.cell_status(data, "python:ema_atr", "ORIGEM", "M5") == matrix.NO_DATA
    assert matrix.cell_status(data, "python:ema_atr", "X", "M5") == matrix.UNTESTED
    assert "M5" not in data["inventory"]["ORIGEM"] and "M1" not in data["inventory"]["X"]
    assert not data["cells"]
