"""Resultados individuais e recuperação em SQLite, sem terminal."""

import pytest
from sqlalchemy import text

from tests.test_mt5_plus_studies import env  # noqa: F401

HISTORY = "/api/backtests/individuals"
CONTROL = "/api/backtests/monitor"
STRATEGY = "/api/backtests/strategy"
ROBOT = "/api/robots/python:ema_atr/backtest"
REQUEST = dict(strategy="ema_atr", timeframe="M5", symbol="X", params={"stop_atr":"2.5"})


def test_individual_results_survive_reopen_and_do_not_replace_earlier_results(env):
    client, ctx = env()
    original = client.post(STRATEGY, json=REQUEST)
    assert original.status_code == 200, original.text
    response = client.get(HISTORY)
    assert response.status_code == 200
    first, = response.json()["items"]
    assert first["kind"] == "strategy" and first["metrics"]["trades"] == original.json()["metrics"]["trades"]
    robot = client.post(ROBOT, json={"symbol":"Y","timeframe":"M5","period":"1 mês"})
    assert robot.status_code == 200, robot.text
    ctx.db.close()
    reopened, ctx = env()
    for _ in range(2):
        assert reopened.post(CONTROL, json={"action":"recover"}).json()["resumed"] == 0
    saved = reopened.get(HISTORY).json()["items"]
    assert len(saved) == 2 and first in saved
    second, = [r for r in saved if r["kind"] == "robot"]
    assert reopened.get(HISTORY + "/" + first["id"]).json() == original.json()
    assert reopened.get(HISTORY + "/" + second["id"]).json()["run"]["run_id"] == robot.json()["run"]["run_id"]
    assert reopened.get(HISTORY + "/missing").status_code == 404
    with ctx.db.engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM _robot_runs")).scalar() == 1
        assert conn.execute(text("SELECT COUNT(*) FROM _plus_backtest_recovery")).scalar() == 0
    ctx.db.close()


def test_refusal_does_not_arm_recovery(env):
    client, ctx = env()
    assert client.post(STRATEGY, json=dict(REQUEST, symbol="NADA")).status_code == 404
    assert client.post(STRATEGY, json=dict(REQUEST, date_from="2030-01-01")).status_code == 404
    assert client.post(ROBOT, json={"symbol":"Y","timeframe":"M5","period":"erro"}).status_code == 422
    assert client.get(HISTORY).json()["items"] == []
    assert client.post(CONTROL, json={"action":"recover"}).json()["resumed"] == 0
    ctx.db.close()


def _wait(predicate):
    import time
    from threading import Event
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        Event().wait(0.05)
    pytest.fail("O executor não atingiu o estado esperado.")


@pytest.mark.parametrize("path,body,paused", [
    (STRATEGY, REQUEST, False),
    (STRATEGY, REQUEST, True),
    (ROBOT, {"symbol": "Y", "timeframe": "M5", "period": "1 mês"}, False),
])
def test_interrupted_single_reclaims_frozen_plan_once(env, monkeypatch, path, body, paused):
    """Simula perda do dono após o primeiro progresso e antes de publicar."""
    from mt5_extracao import process_owner, timeframes
    from mt5_extracao.api import backtest_resume
    from mt5_extracao.backtest_progress import _Row
    from mt5_extracao.robots import budget
    from tests.test_mt5_plus_studies import _bars

    client, ctx = env()

    def interrupt(row, done):
        if done:
            if paused:
                snapshot = ctx.backtest_monitor.snapshot()
                ctx.backtest_monitor.control(snapshot["revision"], "pause", row.id)
            raise RuntimeError("processo encerrado")

    with monkeypatch.context() as patch:
        patch.setattr(_Row, "advance", interrupt)
        patch.setattr(backtest_resume.Resume, "close", lambda *_: None)
        patch.setattr(budget.Budget, "finish", lambda *a, **kw: None)
        with pytest.raises(RuntimeError, match="processo encerrado"):
            client.post(path, json=body)
    with ctx.db.engine.connect() as conn:
        bid = conn.execute(text("SELECT batch_id FROM _plus_backtest_recovery")).scalar_one()
    frozen, = budget.checkpoint(ctx.db, bid)["plan"]["jobs"]
    assert client.post(CONTROL, json={"action": "recover"}).json()["resumed"] == 0
    ctx.db.save_ohlcv_data(body["symbol"], timeframes.parse("M5").label, _bars(12, start="2025-03-01"))
    ctx.db.close()
    reopened, ctx = env()
    monkeypatch.setattr(process_owner, "is_alive", lambda _: False)
    monkeypatch.setattr(budget, "_alive", lambda _: False)
    response = reopened.post(CONTROL, json={"action": "recover"})
    assert response.json() == {"resumed": 1, "blocked": 0}
    assert reopened.post(CONTROL, json={"action": "recover"}).json()["resumed"] == 0
    if paused:
        _wait(lambda: ctx.backtest_monitor.snapshot()["paused"])
        assert reopened.get(HISTORY).json()["items"] == []
        snap = ctx.backtest_monitor.snapshot()
        action = dict(revision=snap["revision"], action="resume", target=snap["rows"][0]["id"])
        assert reopened.post(CONTROL, json=action).status_code == 200
    result = _wait(lambda: (r if (r := reopened.get(HISTORY + "/" + bid)).status_code != 202 else None))
    assert result.status_code == 200, result.text
    saved, = reopened.get(HISTORY).json()["items"]
    assert saved["id"] == bid and saved["manifest"] == frozen["data_manifest_id"]
    if path == STRATEGY:
        assert result.json()["bars"] == 800
    else:
        assert result.json()["run"]["data_manifest_id"] == frozen["data_manifest_id"]
    assert budget.checkpoint(ctx.db, bid)["status"] == "completed"
    ctx.db.close()


def test_robot_interrupted_between_run_and_history_does_not_recalculate(env, monkeypatch):
    from mt5_extracao import process_owner
    from mt5_extracao.api import backtest_resume, individual
    from mt5_extracao.robots import budget

    client, ctx = env()

    def interrupted(*args):
        raise RuntimeError("após gravar o robô")

    with monkeypatch.context() as patch:
        patch.setattr(individual, "_publish", interrupted)
        patch.setattr(backtest_resume.Resume, "close", lambda *_: None)
        patch.setattr(budget.Budget, "finish", lambda *a, **kw: None)
        with pytest.raises(RuntimeError, match="após gravar o robô"):
            client.post(ROBOT, json={"symbol": "Y", "timeframe": "M5"})
    with ctx.db.engine.connect() as conn:
        rid = conn.execute(text("SELECT run_id FROM _robot_runs")).scalar_one()
        bid = conn.execute(text("SELECT batch_id FROM _plus_backtest_recovery")).scalar_one()
    ctx.db.close()
    reopened, ctx = env()
    monkeypatch.setattr(process_owner, "is_alive", lambda _: False)
    monkeypatch.setattr(budget, "_alive", lambda _: False)
    # O hash do plano inclui o código carregado de run_python. Observar as admissões
    # persistidas pelo próprio orçamento mantém o motor idêntico nas duas sessões.
    def attempts():
        import json
        with ctx.db.engine.connect() as conn:
            journal = conn.execute(text("SELECT history_json FROM _robot_batch_jobs WHERE batch_id=:id"),
                                   {"id": bid}).scalar_one()
        return sum(entry["status"] == "running" for entry in json.loads(journal))

    assert attempts() == 1
    assert reopened.post(CONTROL, json={"action": "recover"}).json()["resumed"] == 1
    result = _wait(lambda: (r if (r := reopened.get(HISTORY + "/" + bid)).status_code != 202 else None))
    assert result.status_code == 200, result.text
    assert result.json()["run"]["run_id"] == rid
    assert attempts() == 1
    with ctx.db.engine.connect() as conn:
        assert conn.execute(text("SELECT run_id FROM _robot_runs")).scalar_one() == rid
    ctx.db.close()
