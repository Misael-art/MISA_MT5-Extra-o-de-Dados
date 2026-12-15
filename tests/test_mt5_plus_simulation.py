"""Ensaio F0 sem conta, ponte ou executor nativo."""
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

from mt5_extracao.api import simulation as sim


def request(seq, action, uid=None, **kwargs):
    data = dict(action=action, scope=sim.SCOPE, expected_seq=seq, request_id=str(uuid.uuid4()), **kwargs)
    if uid:
        data["intent_id"] = uid
    return data


@pytest.fixture
def book(tmp_path, monkeypatch):
    from types import SimpleNamespace
    clock = SimpleNamespace(ms=1000000000)
    monkeypatch.setattr(sim, "time", SimpleNamespace(time_ns=lambda: clock.ms * 1000000))
    path = tmp_path / "qa.ini"

    def step(action, **kwargs):
        return sim.run(path, request(sim.run(path)["seq"], action,
                                     None if action in {"halt", "resume", "mark"} else clock.uid, **kwargs))

    clock.uid, clock.path, clock.step = str(uuid.uuid4()), path, step
    return clock


def test_expiry_rejection_partial_cancel_and_independent_halt(book):
    step = book.step
    step("reserve", side="venda", volume=3)
    book.ms += 5000
    state = step("accept")
    assert state["reserved"] == 0 and state["intents"][0]["state"] == "EXPIRADA"
    book.uid = str(uuid.uuid4())
    step("reserve", side="venda", volume=1)
    assert step("reject")["intents"][-1]["state"] == "RECUSADA"
    book.uid = str(uuid.uuid4())
    step("reserve", side="venda", volume=1)
    step("accept")
    assert step("amend", volume=3)["reserved"] == 36
    partial = step("fill", volume=2)
    assert partial["reserved"] == 12 and partial["exposure"] == 24
    assert partial["intents"][-1]["state"] == "PARCIAL"
    assert step("halt")["halted"]
    with pytest.raises(sim.SimulationError):
        step("fill", volume=1)
    with pytest.raises(sim.SimulationError):
        step("exit", price=99, volume=2)
    assert step("cancel")["reserved"] == 0
    state = step("exit", price=105, volume=2)
    assert state["performance"]["summary"]["net"] == -14 and state["exposure"] == 0
    assert state["balance"] == 9986 and state["halted"]
    book.uid = str(uuid.uuid4())
    with pytest.raises(sim.SimulationError):
        step("reserve", side="compra", volume=1)
    assert not step("resume")["halted"]


@pytest.mark.parametrize("duplicate", [True, False])
def test_two_connections_disputing_last_reservation(book, duplicate):
    barrier = threading.Barrier(2)
    first = request(0, "reserve", book.uid, side="compra", volume=5)
    second = first if duplicate else request(0, "reserve", str(uuid.uuid4()), side="venda", volume=5)

    def reserve(command):
        barrier.wait()
        try:
            return sim.run(book.path, command)["reserved"]
        except sim.SimulationError:
            return 0

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(reserve, (first, second))) == ([60, 60] if duplicate else [0, 60])
    state = sim.run(book.path)
    assert state["reserved"] == 60 and state["seq"] == 1
    book.uid = str(uuid.uuid4())
    with pytest.raises(sim.SimulationError, match="limite conjunto"):
        book.step("reserve", side="venda", volume=1)
    assert sim.run(book.path) == state


@pytest.mark.parametrize("fault", ["ausente", "divergente"])
def test_no_evidence_never_releases_reservation(book, fault):
    from contextlib import closing
    step = book.step
    step("reserve", side="compra", volume=2)
    step("accept")
    state = step("lose_ack", volume=1)
    with closing(sqlite3.connect(book.path.with_suffix(".plus-simulation.sqlite3"))) as db, db:
        if fault == "ausente":
            db.execute("DELETE FROM receipts")
        else:
            db.execute("UPDATE receipts SET payload='{}'")
    for action in ["reconcile", "cancel", "accept", "resume"]:
        with pytest.raises(sim.SimulationError):
            step(action)
    assert sim.run(book.path) == state
    assert state["reserved"] == 24 and state["deals"] == []


def test_atomic_rollback_and_recovery_of_partial_receipt(book, monkeypatch):
    step = book.step
    step("reserve", side="compra", volume=2)
    accepted = step("accept")
    with monkeypatch.context() as patch:
        def fail(*args):
            raise RuntimeError("falha de projeção")
        patch.setattr(sim.projection, "performance", fail)
        with pytest.raises(RuntimeError):
            sim.run(book.path, request(2, "lose_ack", book.uid, volume=1))
    assert sim.run(book.path) == accepted
    step("lose_ack", volume=1)
    assert step("reconcile")["intents"][0]["state"] == "PARCIAL"
    with pytest.raises(sim.SimulationError):
        step("reconcile")
    assert step("fill", volume=1)["exposure"] == 24
    assert step("exit", volume=2, price=102)["balance"] == sim.CAPITAL


def test_refused_first_step_and_foreign_database(book):
    from contextlib import closing

    with pytest.raises(sim.SimulationError):
        book.step("accept")
    assert sim.run(book.path)["seq"] == 0
    other = book.path.with_name("other.ini")
    with closing(sqlite3.connect(other.with_suffix(".plus-simulation.sqlite3"))) as db, db:
        db.execute("CREATE TABLE original (id INTEGER)")
    with pytest.raises(sim.SimulationError, match="outra base"):
        sim.run(other, request(0, "reserve", book.uid, side="compra", volume=1))
    with closing(sqlite3.connect(other.with_suffix(".plus-simulation.sqlite3"))) as db:
        assert db.execute("SELECT name FROM sqlite_master").fetchall() == [("original",)]


def test_stream_limited_batches_and_missing_event(book):
    from contextlib import closing

    assert sim.since(book.path, 12) == ([], True, 0)
    for seq in range(65):
        sim.run(book.path, request(seq, "halt" if seq % 2 == 0 else "resume"))
    first, gap, last = sim.since(book.path, 0)
    assert len(first) == last == 64 and not gap
    second, gap, last = sim.since(book.path, last)
    assert len(second) == 1 and last == 65 and not gap
    assert first + second == sim.run(book.path)["events"]
    with closing(sqlite3.connect(book.path.with_suffix(".plus-simulation.sqlite3"))) as db, db:
        db.execute("DELETE FROM journal WHERE seq=2")
    with pytest.raises(sim.SimulationError, match="Lacuna"):
        sim.since(book.path, 0)


def test_synthetic_preflight_partial_balance_and_uncertain_equity(book):
    initial = sim.run(book.path)
    assert initial["equity"] == initial["balance"] == 10000
    assert initial["previews"][1] == dict(volume=2, reservation=24, risk_pct=0.24, fees=4,
                                         remaining=36, allowed=True)
    assert initial["seq"] == 0
    state = book.step("reserve", side="compra", volume=2)
    assert state["previews"][2]["allowed"] and not state["previews"][3]["allowed"]
    book.step("accept")
    missing = book.step("lose_ack", volume=2)
    assert missing["equity"] is None and missing["floating"] is None and not missing["reconciled"]
    assert all(not row["allowed"] for row in missing["previews"])
    current = book.step("reconcile")
    assert current["equity"] == current["balance"] == 9998 and current["floating"] == 0
    marked = book.step("mark", price=97)
    assert marked["balance"] == 9998 and marked["equity"] == 9992 and marked["floating"] == -6
    assert not marked["performance"]["summary"]["n"]
    assert sim.run(book.path) == marked
    partial = book.step("exit", price=108, volume=1)
    assert partial["realized"] == 5 and partial["balance"] == 10005 and partial["floating"] == 8
    assert partial["exposure"] == 12 and partial["equity"] == 10013
    assert partial["performance"]["summary"]["n"] == 0
    final = book.step("exit", price=93, volume=1)
    assert final["equity"] == final["balance"] == 9997
    assert final["performance"]["summary"]["net"] == final["realized"] == -3
    assert final["calendar"]["days"][0]["net"] == -3
    assert [(p["seq"], p["equity"]) for p in final["equity_curve"]] == [
        (0, 10000), (4, 9998), (5, 9992), (6, 10013), (7, 9997)]
    assert final["equity_curve"][-1]["balance"] == 9997


def test_one_mark_prices_both_sides_and_rejects_outside_band(book):
    for side in ("compra", "venda"):
        book.uid = str(uuid.uuid4())
        book.step("reserve", side=side, volume=2)
        book.step("accept")
        book.step("fill", volume=2)
    with pytest.raises(sim.SimulationError):
        book.step("mark", price=111)
    state = book.step("mark", price=105)
    assert state["floating"] == 0
    assert state["balance"] == state["equity"] == 9996
    assert [i["floating"] for i in state["intents"]] == [10, -10]
    assert state["exposure"] == 48
    assert state["previews"][0]["allowed"] and not state["previews"][1]["allowed"]


def test_disagreement_between_cash_and_projected_profit_blocks_result(book):
    import json
    from contextlib import closing

    book.step("reserve", side="compra", volume=1)
    book.step("accept")
    book.step("fill", volume=1)
    book.step("exit", price=110, volume=1)
    with closing(sqlite3.connect(book.path.with_suffix(".plus-simulation.sqlite3"))) as db, db:
        event = json.loads(db.execute("SELECT payload FROM journal WHERE seq=4").fetchone()[0])
        event["deal"]["profit"] = 15
        db.execute("UPDATE journal SET payload=? WHERE seq=4", (json.dumps(event),))
    with pytest.raises(sim.SimulationError, match="Fluxo de caixa"):
        sim.run(book.path)


def test_emergency_by_scope_is_atomic_and_survives_restart(book, monkeypatch):
    step = book.step
    for side, qty in [("compra", 2), ("venda", 1)]:
        book.uid = str(uuid.uuid4())
        step("reserve", side=side, volume=qty + 1)
        step("accept")
        step("fill", volume=qty)
    marked = step("mark", price=104)
    assert marked["reserved"] == 24 and marked["exposure"] == 36
    assert marked["equity"] == 10001
    with pytest.raises(sim.SimulationError, match="Bloqueie"):
        sim.run(book.path, request(marked["seq"], "cancel_scope"))
    halted = step("halt")
    assert halted["reserved"] == 24 and halted["halted"]
    with pytest.raises(sim.SimulationError, match="pendências"):
        sim.run(book.path, request(halted["seq"], "exit_scope"))
    cancel = request(halted["seq"], "cancel_scope")
    canceled = sim.run(book.path, cancel)
    assert canceled["reserved"] == 0 and canceled["exposure"] == 36
    assert sim.run(book.path, cancel) == canceled
    assert canceled["events"][-1]["affected"] == 2
    close = request(canceled["seq"], "exit_scope")
    with monkeypatch.context() as patch:
        original = sim._deal

        def fail_second(*args):
            if args[0]["side"] == "venda":
                raise RuntimeError("segunda posição")
            return original(*args)

        patch.setattr(sim, "_deal", fail_second)
        with pytest.raises(RuntimeError):
            sim.run(book.path, close)
    assert sim.run(book.path) == canceled
    final = sim.run(book.path, close)
    assert final["halted"] and final["reserved"] == final["exposure"] == 0
    assert final["balance"] == final["equity"] == 9998
    assert final["performance"]["summary"]["net"] == final["calendar"]["days"][0]["net"] == -2
    assert final["events"][-1]["affected"] == 2
    assert [e["parent_request"] for e in final["events"][-3:-1]] == [close["request_id"]] * 2
    assert sim.run(book.path, close) == sim.run(book.path) == final
    with pytest.raises(sim.SimulationError):
        sim.run(book.path, request(final["seq"], "exit_scope"))
    assert sim.run(book.path) == final


def test_scope_never_announces_emergency_success_without_receipt(book):
    book.step("reserve", side="compra", volume=1)
    book.step("accept")
    book.step("lose_ack", volume=1)
    state = book.step("halt")
    for action in ("cancel_scope", "exit_scope", "resume"):
        with pytest.raises(sim.SimulationError, match="incerta"):
            sim.run(book.path, request(state["seq"], action))
    assert sim.run(book.path) == state and state["reserved"] == 12
    resolved = book.step("reconcile")
    assert resolved["halted"] and resolved["exposure"] == 12
    assert sim.run(book.path, request(resolved["seq"], "exit_scope"))["balance"] == 9998


def test_simulated_losses_survive_restart_and_both_directions(book):
    step = book.step
    for side, price in (("compra", 90), ("venda", 110)):
        book.uid = str(uuid.uuid4())
        step("reserve", side=side, volume=2)
        step("accept")
        step("fill", volume=2)
        step("exit", price=price, volume=2)
    state = sim.run(book.path)
    assert state["remaining"] == 12
    assert state["daily_loss"] == 48 and state["previews"][0]["allowed"]
    assert not state["previews"][1]["allowed"]
    book.uid = str(uuid.uuid4())
    with pytest.raises(sim.SimulationError, match="limite conjunto"):
        step("reserve", side="compra", volume=2)
    assert sim.run(book.path) == state
    step("reserve", side="compra", volume=1)
    step("accept")
    step("fill", volume=1)
    exhausted = step("exit", price=90, volume=1)
    assert exhausted["daily_loss"] == 60 and exhausted["balance"] == 9940
    assert exhausted["remaining"] == 0 and all(not p["allowed"] for p in exhausted["previews"])
    assert step("halt")["remaining"] == step("resume")["remaining"] == 0
    book.ms += 86_400_000
    fresh = sim.run(book.path)
    assert fresh["remaining"] == 60 and fresh["daily_loss"] == 0
    assert fresh["balance"] == exhausted["balance"]
    past = sim.run(book.path, cut=(exhausted["seq"], exhausted["digest"]))
    assert past == exhausted


def test_simulated_loss_counts_two_commissions_on_closed_units_only(book):
    step = book.step
    step("reserve", side="compra", volume=5)
    step("accept")
    first = step("fill", volume=5)
    assert first["exposure"] == 60 and first["daily_loss"] == 0
    partial = step("exit", price=94, volume=2)
    assert partial["daily_loss"] == 16 and partial["remaining"] == 8
    profit = step("exit", price=110, volume=1)
    assert profit["daily_loss"] == 16 and profit["remaining"] == 20
    book.ms += 86_400_000
    today = sim.run(book.path)
    assert today["daily_loss"] == 0 and today["exposure"] == 24 and today["remaining"] == 36
    assert step("exit", price=100, volume=2)["daily_loss"] == 4


def test_next_day_dossier_without_new_deal_and_legacy_cut(book):
    book.step("reserve", side="compra", volume=1)
    book.step("accept")
    book.step("fill", volume=1)
    yesterday = book.step("exit", volume=1, price=90)
    book.ms += sim.DAY_MS
    new_day = sim.run(book.path)
    assert yesterday["seq"] == new_day["seq"] and yesterday["digest"] != new_day["digest"]
    assert new_day["remaining"] == 60 and yesterday["remaining"] == 48
    book.ms += sim.DAY_MS
    assert sim.run(book.path, cut=(new_day["seq"], new_day["digest"], new_day["risk_day"])) == new_day
    with pytest.raises(sim.SimulationError):
        sim.run(book.path, cut=(new_day["seq"], new_day["digest"], yesterday["risk_day"]))
    legacy = {k: v for k, v in new_day.items() if k not in ("digest", "risk_day", "daily_loss")}
    legacy["digest"] = sim._digest(legacy)
    assert sim.run(book.path, cut=(new_day["seq"], legacy["digest"])) == legacy


def test_unconfirmed_action_after_losses_keeps_budget_and_rejects_amendment(book):
    book.step("reserve", side="compra", volume=4)
    book.step("accept")
    book.step("fill", volume=4)
    book.step("exit", volume=4, price=90)
    book.uid = str(uuid.uuid4())
    book.step("reserve", side="venda", volume=1)
    before = book.step("accept")
    with pytest.raises(sim.SimulationError, match="limite conjunto"):
        book.step("amend", volume=2)
    assert sim.run(book.path) == before
    lost = book.step("lose_ack", volume=1)
    assert lost["daily_loss"] == 48 and lost["reserved"] == 12 and lost["remaining"] == 0
    assert book.step("reconcile")["exposure"] == 12
    assert book.step("exit", volume=1, price=110)["remaining"] == 0
