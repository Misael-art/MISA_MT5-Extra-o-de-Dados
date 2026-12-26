"""Ensaio F0 sem conta, ponte ou executor nativo."""
from contextlib import closing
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


def test_confirm_expiration_with_service_clock_and_preserve_receipt(book):
    reserved = book.step("reserve", side="compra", volume=1)
    assert reserved["reserved"] == 12 and reserved["remaining"] == 48
    assert sim.service_clock() == book.ms
    early = request(1, "expire", book.uid)
    book.ms += 4999
    with pytest.raises(sim.SimulationError, match="Prazo ainda não confirmado"):
        sim.run(book.path, early)
    assert sim.run(book.path)["digest"] == reserved["digest"]
    book.ms += 1
    # Outra carteira não pode liberar o risco de uma intenção que não lhe pertence.
    with pytest.raises(sim.SimulationError, match="outra carteira"):
        sim.run(book.path, {**early, "scope": sim.PORTFOLIOS[1]})
    confirmed = sim.run(book.path, early)
    assert confirmed["seq"] == 2 and confirmed["reserved"] == 0 and confirmed["remaining"] == 60
    assert confirmed["exposure"] == 0 and confirmed["deals"] == []
    receipt = confirmed["events"][-1]
    assert receipt["state"] == "EXPIRADA" and receipt["released_reservation"] == 12
    assert receipt["intent"]["open"] == 0 and receipt["intent"]["filled"] == 0
    assert sim.run(book.path, early)["digest"] == confirmed["digest"]
    assert sim.run(book.path, cut=(1, reserved["digest"], reserved["risk_day"])) == reserved
    with pytest.raises(sim.SimulationError):
        book.step("accept")
    with pytest.raises(sim.SimulationError):
        book.step("expire")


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


@pytest.mark.parametrize("legacy", [True, False])
def test_disagreement_between_cash_and_projected_profit_blocks_result(book, legacy):
    import json
    from contextlib import closing

    book.step("reserve", side="compra", volume=1)
    book.step("accept")
    book.step("fill", volume=1)
    book.step("exit", price=110, volume=1)
    with closing(sqlite3.connect(book.path.with_suffix(".plus-simulation.sqlite3"))) as db, db:
        if legacy:
            db.execute("DROP TABLE journal_checks")
        event = json.loads(db.execute("SELECT payload FROM journal WHERE seq=4").fetchone()[0])
        event["deal"]["profit"] = 15
        db.execute("UPDATE journal SET payload=? WHERE seq=4", (json.dumps(event),))
    with pytest.raises(sim.SimulationError, match="Fluxo de caixa" if legacy else "Conteúdo divergente"):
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
    legacy = {k: v for k, v in new_day.items() if k not in ("digest", "risk_day", "daily_loss", "wallet_commitments", "cash_days")}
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


@pytest.mark.parametrize("side,stop,target,price,trigger,net", [
    ("compra", 96, 105, 95, "stop", -7), ("venda", 104, 95, 95, "alvo", 3),
    ("venda", 104, 95, 104, "stop", -6), ("compra", 96, 105, 107, "alvo", 5),
])
def test_simulated_protection_after_partial_halt_and_restart(book, side, stop, target, price, trigger, net):
    step = book.step
    step("reserve", volume=2, side=side)
    step("accept")
    step("fill", volume=2)
    armed = step("protect", stop=stop, target=target)
    assert armed["intents"][0]["protection"] == {"stop": stop, "target": target}
    step("exit", price=100, volume=1)
    step("halt")
    reopened = sim.run(book.path)
    assert reopened["exposure"] == 12
    mark = request(reopened["seq"], "mark", price=price)
    result = sim.run(book.path, mark)
    assert result["halted"] and result["exposure"] == 0
    assert result["events"][-1]["trigger"] == trigger
    assert result["events"][-1]["parent_request"] == mark["request_id"]
    assert "protection" not in result["intents"][0]
    assert result["deals"][-1]["volume"] == 1 and result["deals"][-1]["price"] == price
    assert result["balance"] == result["equity"] == 10000 + net - 2
    assert result["daily_loss"] == 2 + max(0, -net)
    assert result["performance"]["summary"]["net"] == result["calendar"]["days"][0]["net"] == net - 2
    assert sim.run(book.path, mark) == result
    assert sim.run(book.path, cut=(armed["seq"], armed["digest"], armed["risk_day"])) == armed


def test_simulated_protection_rejects_stale_prices_and_quantity(book):
    step = book.step
    step("reserve", volume=2, side="compra")
    step("accept")
    step("fill", volume=1)
    with pytest.raises(sim.SimulationError):
        step("protect", stop=98, target=104)
    step("cancel")
    state = step("mark", price=104)
    for invalid in (dict(stop=95, target=104), dict(stop=101, target=108), dict(stop=98.5, target=107),
                    dict(stop=89, target=108), dict(stop=95, target=108, volume=1)):
        with pytest.raises(sim.SimulationError):
            step("protect", **invalid)
    assert sim.run(book.path) == state
    step("protect", stop=95, target=108)
    step("protect", stop=96, target=109)
    assert step("mark", price=108)["exposure"] == 12
    assert step("mark", price=96)["exposure"] == 0


def test_protected_stop_and_target_compete_on_same_revision(book):
    book.step("reserve", volume=1, side="compra")
    book.step("accept")
    book.step("fill", volume=1)
    armed = book.step("protect", stop=95, target=105)
    barrier = threading.Barrier(2)

    def cross(price):
        barrier.wait()
        try:
            return sim.run(book.path, request(armed["seq"], "mark", price=price))["events"][-1]["trigger"]
        except sim.SimulationError as error:
            assert "mudou" in str(error)
            return "obsoleta"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = set(pool.map(cross, (95, 105)))
    assert results in ({"obsoleta", "alvo"}, {"obsoleta", "stop"})
    final = sim.run(book.path)
    assert final["exposure"] == 0 and len(final["deals"]) == 2


def test_simulated_protection_rolls_back_mark_and_both_sides(book, monkeypatch):
    for side, stop, target in (("compra", 94, 105), ("venda", 105, 94)):
        book.uid = str(uuid.uuid4())
        book.step("reserve", volume=1, side=side)
        book.step("accept")
        book.step("fill", volume=1)
        book.step("protect", stop=stop, target=target)
    before = sim.run(book.path)
    mark = request(before["seq"], "mark", price=106)
    original = sim._deal

    def fail_second(*args):
        if args[0]["side"] == "venda":
            raise RuntimeError("falha ao executar stop")
        return original(*args)

    with monkeypatch.context() as patch:
        patch.setattr(sim, "_deal", fail_second)
        with pytest.raises(RuntimeError, match="executar stop"):
            sim.run(book.path, mark)
    assert sim.run(book.path) == before
    after = sim.run(book.path, mark)
    assert [e["trigger"] for e in after["events"][-2:]] == ["alvo", "stop"]
    assert after["balance"] == 9996 and after["daily_loss"] == 8
    assert after["exposure"] == 0 and len(after["deals"]) == 4


@pytest.mark.parametrize("volume", [1, 2])
def test_simulated_unknown_exit_holds_risk_across_restart_and_midnight(book, volume):
    book.step("reserve", side="compra", volume=2)
    book.step("accept")
    opened = book.step("fill", volume=2)
    book.ms = (book.ms // sim.DAY_MS + 1) * sim.DAY_MS - 10
    exit_request = request(opened["seq"], "lose_exit_ack", book.uid, volume=volume, price=98)
    uncertain = sim.run(book.path, exit_request)
    assert not uncertain["reconciled"] and uncertain["equity"] is None
    assert uncertain["deals"] == opened["deals"] and uncertain["exposure"] == 24
    assert uncertain["intents"][0]["open"] == 2
    assert sim.run(book.path, exit_request) == uncertain
    book.ms += 20
    book.step("halt")
    for action, payload in (("exit", {"volume": 1, "price": 99}), ("resume", {}), ("exit_scope", {})):
        with pytest.raises(sim.SimulationError, match="incerta"):
            sim.run(book.path, request(sim.run(book.path)["seq"], action,
                      book.uid if action == "exit" else None, **payload))
    confirmed = book.step("reconcile")
    assert confirmed["reconciled"] and confirmed["halted"]
    assert confirmed["deals"][-1]["time_msc"] == book.ms - 20
    assert confirmed["exposure"] == (2 - volume) * 12 and confirmed["daily_loss"] == 0
    assert confirmed["balance"] == 9998 - 3 * volume
    with pytest.raises(sim.SimulationError):
        book.step("reconcile")
    assert sim.run(book.path, exit_request) == confirmed


def test_simulated_missing_exit_receipt_never_releases_the_position(book):
    from contextlib import closing

    book.step("reserve", side="venda", volume=1)
    book.step("accept")
    book.step("fill", volume=1)
    state = book.step("lose_exit_ack", volume=1, price=99)
    with closing(sqlite3.connect(book.path.with_suffix(".plus-simulation.sqlite3"))) as db, db:
        db.execute("DELETE FROM receipts")
    with pytest.raises(sim.SimulationError, match="Sem prova"):
        book.step("reconcile")
    assert sim.run(book.path) == state
    assert state["exposure"] == 12 and len(state["deals"]) == 1


def test_amendment_credits_only_the_current_reservation_and_preserves_old_cut(book):
    book.step("reserve", side="venda", volume=2)
    book.step("accept")
    other = book.uid
    book.uid = str(uuid.uuid4())
    book.step("reserve", side="compra", volume=1)
    state = book.step("accept")
    assert state["reserved"] == 36 and state["remaining"] == 24
    choices = state["amendments"][book.uid]
    assert [row["remaining"] for row in choices] == [24, 12, 0, -12, -24]
    assert [row["allowed"] for row in choices] == [False, True, True, False, False]
    assert state["amendments"][other][3]["allowed"]
    assert not state["amendments"][other][1]["allowed"]
    with pytest.raises(sim.SimulationError, match="limite conjunto"):
        book.step("amend", volume=4)
    actual = book.step("amend", volume=3)
    assert actual["remaining"] == choices[2]["remaining"] == 0
    assert actual["reserved"] == 60 and len(actual["events"]) == 5
    assert sim.run(book.path, cut=(4, state["digest"], state["risk_day"])) == state
    legacy = {k: v for k, v in state.items() if k not in ("digest", "amendments", "wallet_commitments", "cash_days")}
    legacy["digest"] = sim._digest(legacy)
    assert sim.run(book.path, cut=(4, legacy["digest"], legacy["risk_day"])) == legacy
    stopped = book.step("halt")
    assert all(not opt["allowed"] for same in stopped["amendments"].values() for opt in same)


@pytest.mark.parametrize("fault", ["tail", "request", "pending", "json"])
def test_simulation_damaged_journal_never_releases_reserved_risk(book, fault):
    import json

    reserved = book.step("reserve", side="compra", volume=5)
    assert reserved["reserved"] == 60
    accepted = book.step("accept")
    assert accepted["reserved"] == 60
    path = book.path.with_suffix(".plus-simulation.sqlite3")
    with closing(sqlite3.connect(path)) as db, db:
        if fault == "tail":
            db.execute("DELETE FROM journal WHERE seq=2")
        elif fault == "request":
            db.execute("UPDATE journal SET request_id='outro' WHERE seq=2")
        elif fault == "json":
            db.execute("UPDATE journal SET payload='{' WHERE seq=2")
        else:
            event = accepted["events"][-1]
            event["intent"]["pending"] = 0
            db.execute("UPDATE journal SET payload=? WHERE seq=2", (json.dumps(event),))
        damaged = db.execute("SELECT * FROM journal ORDER BY seq").fetchall()
    with pytest.raises(sim.SimulationError, match="Lacuna|divergente"):
        sim.run(book.path)
    with pytest.raises(sim.SimulationError, match="Lacuna|divergente"):
        sim.since(book.path, 0)
    with pytest.raises(sim.SimulationError, match="Lacuna|divergente"):
        sim.run(book.path, request(len(damaged), "halt"))
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT * FROM journal ORDER BY seq").fetchall() == damaged


def test_legacy_simulation_preserves_cut_and_migrates_only_with_a_valid_command(book):
    snapshot = book.step("reserve", side="compra", volume=2)
    path = book.path.with_suffix(".plus-simulation.sqlite3")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DROP TABLE IF EXISTS journal_checks")
        original = db.execute("SELECT * FROM journal").fetchall()
    cut = (snapshot["seq"], snapshot["digest"], snapshot["risk_day"])
    assert sim.run(book.path, cut=cut) == snapshot
    assert sim.since(book.path, 0) == (snapshot["events"], False, 1)
    with pytest.raises(sim.SimulationError):
        sim.run(book.path, request(1, "fill", book.uid, volume=1))
    with closing(sqlite3.connect(path)) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='journal_checks'").fetchone()
    assert book.step("accept")["reserved"] == 24
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT * FROM journal WHERE seq=1").fetchall() == original
        assert db.execute("SELECT seq FROM journal_checks ORDER BY seq").fetchall() == [(1,), (2,)]
    assert sim.run(book.path, cut=cut) == snapshot


def _wallet_request(seq, wallet, action, uid=None, **params):
    cmd = request(seq, action, uid, **params)
    cmd["scope"] = f"sim-v1/isolada/QA/11/carteira-{wallet}/SIM"
    return cmd


def test_two_portfolios_compete_for_account_limit_without_access_to_other_reservations(book):
    first = book.step("reserve", side="compra", volume=3)
    second_id = str(uuid.uuid4())
    cmd = _wallet_request(1, 2, "reserve", second_id, side="venda", volume=1)
    second = sim.run(book.path, cmd)
    assert sim.run(book.path, cmd) == second
    assert second["remaining"] == 12
    assert [p["reserved"] for p in second["portfolios"]] == [36, 12]
    assert sim.run(book.path, cut=(1, first["digest"], first["risk_day"])) == first
    with pytest.raises(sim.SimulationError, match="outra carteira"):
        sim.run(book.path, request(2, "cancel", second_id))
    with pytest.raises(sim.SimulationError, match="outra carteira"):
        sim.run(book.path, _wallet_request(2, 2, "accept", book.uid))
    barrier = threading.Barrier(2)

    def reserve(wallet):
        last = _wallet_request(2, wallet, "reserve", str(uuid.uuid4()), side="venda", volume=1)
        barrier.wait()
        try:
            return sim.run(book.path, last)
        except sim.SimulationError as exc:
            assert "mudou" in str(exc)
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        states = list(pool.map(reserve, [1, 2]))
    assert states.count(None) == 1
    final = sim.run(book.path)
    assert final["remaining"] == 0 and final["reserved"] == 60
    assert sum(p["reserved"] for p in final["portfolios"]) == 60
    for wallet in (1, 2):
        with pytest.raises(sim.SimulationError, match="limite conjunto"):
            sim.run(book.path, _wallet_request(3, wallet, "reserve", str(uuid.uuid4()), side="compra", volume=1))
    assert sim.run(book.path) == final


def test_portfolio_exit_leaves_other_side_open_and_loss_charged_once(book):
    first = book.uid
    second = str(uuid.uuid4())

    def act(wallet, action, uid=None, **params):
        state = sim.run(book.path)
        cmd = _wallet_request(state["seq"], wallet, action, uid, **params)
        if action in ("mark", "halt", "resume"):
            cmd["scope"] = state["scope"]
        return sim.run(book.path, cmd)

    for wallet, uid, side in [(1, first, "compra"), (2, second, "venda")]:
        act(wallet, "reserve", uid, side=side, volume=1)
        act(wallet, "accept", uid)
        act(wallet, "fill", uid, volume=1)
    marked = act(1, "mark", price=94)
    assert [p["floating"] for p in marked["portfolios"]] == [-6, 6]
    halted = act(1, "halt")
    assert halted["halted"]
    result = act(1, "exit_scope")
    assert result["exposure"] == 12
    assert [p["exposure"] for p in result["portfolios"]] == [0, 12]
    assert [p["daily_loss"] for p in result["portfolios"]] == [8, 0]
    assert result["remaining"] == 40
    assert result["intents"][1]["open"] == 1
    assert result["balance"] == 9991
    final = act(2, "exit_scope")
    assert final["balance"] == 9996 and final["daily_loss"] == 8
    assert final["equity"] == 9996 and final["remaining"] == 52
    assert [p["realized"] for p in final["portfolios"]] == [-8, 4]
    assert final["performance"]["summary"]["net"] == -4
    assert sim.run(book.path, cut=(result["seq"], result["digest"], result["risk_day"])) == result


def test_portfolio_unknown_receipt_cannot_cross_scope_or_be_unblocked_from_old_client(book):
    first = book.uid
    second = str(uuid.uuid4())
    book.step("reserve", side="compra", volume=1)
    book.step("accept")
    book.step("fill", volume=1)
    book.step("protect", stop=95, target=105)

    def submit(wallet, action, uid, **params):
        seq = sim.run(book.path)["seq"]
        return sim.run(book.path, _wallet_request(seq, wallet, action, uid, **params))

    submit(2, "reserve", second, side="venda", volume=2)
    submit(2, "accept", second)
    lost = submit(2, "lose_ack", second, volume=2)
    assert not lost["reconciled"] and lost["equity"] is None
    assert all(p["floating"] is None for p in lost["portfolios"])
    assert lost["remaining"] == 24
    with pytest.raises(sim.SimulationError, match="outra carteira"):
        submit(1, "reconcile", second)
    with pytest.raises(sim.SimulationError, match="incerta"):
        submit(1, "reserve", str(uuid.uuid4()), side="venda", volume=1)
    assert sim.run(book.path) == lost
    submit(2, "reconcile", second)
    submit(2, "protect", second, stop=105, target=95)
    halted = sim.run(book.path, dict(request(9, "halt"), scope=lost["scope"]))
    with pytest.raises(sim.SimulationError, match="escopo"):
        sim.run(book.path, request(10, "resume"))
    assert sim.run(book.path) == halted
    state = sim.run(book.path, dict(request(10, "mark", price=94), scope=halted["scope"]))
    assert [e["trigger"] for e in state["events"][-2:]] == ["stop", "alvo"]
    assert [e["command"]["scope"] for e in state["events"][-2:]] == [
        p["scope"] for p in state["portfolios"]]
    assert state["exposure"] == 0 and state["daily_loss"] == 8
    assert state["balance"] == 10000 and state["remaining"] == 52


def test_wallet_limit_survives_restart_and_binds_amendment_losses_and_old_cut(book):
    first = book.step("reserve", side="compra", volume=1)
    before = book.step("accept")
    limit = request(2, "wallet_limit", limit=24)
    approved = sim.run(book.path, limit)
    assert sim.run(book.path, limit) == approved == sim.run(book.path)
    assert approved["remaining"] == 48
    assert approved["wallet_commitments"] == {sim.SCOPE: 12, sim.PORTFOLIOS[1]: 0}
    assert approved["portfolios"][0]["available"] == 12
    assert approved["portfolios"][1]["available"] == 48
    assert sim.run(book.path, cut=(2, before["digest"], before["risk_day"])) == before
    assert sim.run(book.path, cut=(1, first["digest"], first["risk_day"])) == first
    assert [row["allowed"] for row in approved["amendments"][book.uid]] == [False, True, False, False, False]
    with pytest.raises(sim.SimulationError, match="limite da carteira"):
        book.step("amend", volume=3)
    with pytest.raises(sim.SimulationError, match="limite da carteira"):
        sim.run(book.path, request(3, "wallet_limit", limit=11))
    assert sim.run(book.path) == approved
    book.step("amend", volume=2)
    book.step("fill", volume=2)
    book.step("exit", volume=1, price=94)
    after = book.step("exit", volume=1, price=108)
    assert after["portfolios"][0]["available"] == 16
    assert after["portfolios"][1]["available"] == 52
    assert after["daily_loss"] == 8
    assert after["wallet_commitments"] == {sim.SCOPE: 8, sim.PORTFOLIOS[1]: 0}
    with pytest.raises(sim.SimulationError, match="limite da carteira"):
        sim.run(book.path, request(7, "reserve", str(uuid.uuid4()), volume=2, side="compra"))
    other = _wallet_request(7, 2, "reserve", str(uuid.uuid4()), volume=3, side="venda")
    held = sim.run(book.path, other)
    assert [row["available"] for row in held["portfolios"]] == [16, 16]
    book.ms += sim.DAY_MS
    today = sim.run(book.path)
    assert [row["available"] for row in today["portfolios"]] == [24, 24]
    assert sim.run(book.path, cut=(8, held["digest"], held["risk_day"])) == held


def test_wallet_limit_and_reservation_use_one_revision(book):
    gate = threading.Barrier(2)
    commands = [_wallet_request(0, 2, "wallet_limit", limit=0),
                _wallet_request(0, 2, "reserve", book.uid, volume=1, side="venda")]

    def submit(cmd):
        gate.wait()
        try:
            return sim.run(book.path, cmd)["seq"]
        except sim.SimulationError as exc:
            assert "Releia" in str(exc)
            return 0

    with ThreadPoolExecutor(2) as pool:
        result = list(pool.map(submit, commands))
    assert sorted(result) == [0, 1]
    with pytest.raises(sim.SimulationError, match="limite da carteira"):
        sim.run(book.path, dict(commands[result.index(0)], expected_seq=1))
    assert sim.run(book.path)["seq"] == 1


def test_wallet_limit_rejects_unconfirmed_or_invalid_changes(book):
    for bad in (-1, 61, True, 1.5, "12"):
        with pytest.raises(sim.SimulationError) as error:
            sim.run(book.path, request(0, "wallet_limit", limit=bad))
        assert error.value.status == 400
    limited = sim.run(book.path, _wallet_request(0, 2, "wallet_limit", limit=0))
    assert limited["scope"] == sim.ACCOUNT
    assert not any(p["allowed"] for p in limited["portfolios"][1]["previews"])
    book.step("reserve", volume=1, side="compra")
    book.step("accept")
    pending = book.step("lose_ack", volume=1)
    with pytest.raises(sim.SimulationError, match="incerta"):
        sim.run(book.path, _wallet_request(4, 2, "wallet_limit", limit=60))
    assert sim.run(book.path) == pending


def test_simulated_cash_days_follow_native_deal_clock_not_reconciliation_or_cycle(book):
    book.step("reserve", side="compra", volume=2)
    book.step("accept")
    opened = book.step("fill", volume=2)
    first = sim.projection.server_date(book.ms // 1000)
    assert opened["cash_days"] == [
        dict(date=first, gross=0, commissions=-2, cash=-2, closed=0, loss=0, tickets=[1], balance=9998)]
    book.ms = (book.ms // sim.DAY_MS + 2) * sim.DAY_MS - 1
    second = sim.projection.server_date(book.ms // 1000)
    lost = book.step("lose_exit_ack", volume=1, price=94)
    assert lost["cash_days"] == opened["cash_days"]
    book.ms += 2
    third = sim.projection.server_date(book.ms // 1000)
    receipt = book.step("reconcile")
    assert receipt["cash_days"][-1] == dict(date=second, gross=-6, commissions=-1, cash=-7,
                                             closed=0, loss=8, tickets=[2], balance=9991)
    assert not receipt["calendar"]["days"]
    final = book.step("exit", volume=1, price=109)
    assert final["cash_days"][-1] == dict(date=third, gross=9, commissions=-1, cash=8,
                                          closed=-1, loss=0, tickets=[3], balance=9999)
    assert final["calendar"]["days"][0]["n"] == 1
    assert final["daily_loss"] == 0 and final["balance"] == 9999
    for frozen in (opened, lost, receipt, final):
        cut = (frozen["seq"], frozen["digest"], frozen["risk_day"])
        assert sim.run(book.path, cut=cut) == frozen
        old = {k: v for k, v in frozen.items() if k not in ("cash_days", "digest")}
        prior = (frozen["seq"], sim._digest(old), frozen["risk_day"])
        assert sim.run(book.path, cut=prior) == dict(old, digest=prior[1])


def test_simulated_cash_days_group_two_wallets_by_ticket_and_admit_one_lost_receipt(book):
    first = book.uid
    second = str(uuid.uuid4())
    for wallet, uid, side in ((1, first, "compra"), (2, second, "venda")):
        for action, values in (("reserve", dict(side=side, volume=1)), ("accept", {}), ("fill", dict(volume=1))):
            seq = sim.run(book.path)["seq"]
            sim.run(book.path, _wallet_request(seq, wallet, action, uid, **values))
    book.step("exit", price=105, volume=1)
    unknown = _wallet_request(7, 2, "lose_exit_ack", second, price=102, volume=1)
    assert sim.run(book.path, unknown)["cash_days"][0]["tickets"] == [1, 2, 3]
    proof = _wallet_request(8, 2, "reconcile", second)
    state = sim.run(book.path, proof)
    assert sim.run(book.path, proof) == state
    assert state["cash_days"] == [dict(date=sim.projection.server_date(book.ms // 1000), gross=3,
                                       commissions=-4, cash=-1, closed=-1, loss=4,
                                       tickets=[1, 2, 3, 4], balance=9999)]


def test_block_delayed_simulated_delivery_is_positive_proof_and_not_a_retry(book):
    cmd = request(0, "reserve", book.uid, volume=1, side="compra")
    stop = request(0, "block_delivery", blocked_id=cmd["request_id"])
    blocked = sim.run(book.path, stop)
    assert blocked["halted"] and blocked["reserved"] == 0 and not blocked["intents"]
    assert blocked["events"][0]["state"] == "BLOQUEADA"
    assert blocked["events"][0]["command"] == stop
    assert sim.run(book.path, stop) == blocked
    assert sim.run(book.path) == blocked
    book.step("resume")
    for seq in (0, 2):
        with pytest.raises(sim.SimulationError, match="entrega bloqueada"):
            sim.run(book.path, dict(cmd, expected_seq=seq))
    assert sim.run(book.path)["seq"] == 2


def test_simulated_delayed_and_block_delivery_cannot_both_win(book):
    pending = request(0, "reserve", book.uid, volume=1, side="venda")
    barrier = request(0, "block_delivery", blocked_id=pending["request_id"])
    ready = threading.Barrier(2)

    def perform(command):
        ready.wait()
        try:
            return sim.run(book.path, command)["seq"]
        except sim.SimulationError as exc:
            assert exc.status == 409
            return 0

    with ThreadPoolExecutor(2) as pool:
        answers = list(pool.map(perform, (pending, barrier)))
    assert sorted(answers) == [0, 1]
    state = sim.run(book.path)
    assert state["seq"] == 1
    if answers[0]:
        assert state["reserved"] == 12 and not state["halted"]
        with pytest.raises(sim.SimulationError, match="já registrado"):
            sim.run(book.path, dict(barrier, expected_seq=1))
    else:
        assert state["halted"] and state["reserved"] == 0
    assert sim.run(book.path) == state


@pytest.mark.parametrize("side,stop,target,price,trigger,net", [
    ("compra", 95, 105, 94, "stop", -16), ("venda", 105, 95, 94, "alvo", 8),
    ("compra", 95, 105, 105, "alvo", 6), ("venda", 105, 95, 105, "stop", -14),
])
def test_planned_protection_cancels_pending_remainder_before_exit(book, side, stop, target, price, trigger, net):
    step = book.step
    initial = step("reserve", side=side, volume=3, stop=stop, target=target)
    assert initial["reserved"] == 36 and not initial["deals"]
    assert initial["intents"][0]["protection"] == dict(stop=stop, target=target)
    step("accept")
    step("lose_ack", volume=2)
    with pytest.raises(sim.SimulationError, match="incerta"):
        step("mark", price=price)
    partial = step("reconcile")
    assert partial["reserved"] == 12 and partial["exposure"] == 24
    assert sim.run(book.path) == partial
    assert step("halt")["halted"]
    command = request(sim.run(book.path)["seq"], "mark", price=price)
    closed = sim.run(book.path, command)
    assert closed == sim.run(book.path, command)
    assert [e["command"]["action"] for e in closed["events"][-3:]] == ["mark", "cancel", "exit"]
    assert all(e["parent_request"] == command["request_id"] for e in closed["events"][-2:])
    assert closed["events"][-1]["trigger"] == trigger
    assert closed["reserved"] == closed["exposure"] == 0
    assert closed["halted"] and len(closed["deals"]) == 2
    assert closed["balance"] == 10000 + net and closed["performance"]["summary"]["net"] == net
    assert closed["calendar"]["days"][0]["net"] == net
    assert closed["daily_loss"] == max(-net, 0)
    step("resume")
    with pytest.raises(sim.SimulationError):
        step("fill", volume=1)


def test_planned_protection_rolls_back_cancel_if_stop_fails(book, monkeypatch):
    book.step("reserve", side="compra", volume=2, stop=95, target=105)
    book.step("accept")
    before = book.step("fill", volume=1)
    command = request(before["seq"], "mark", price=95)

    def failure(*args):
        raise RuntimeError("saída falhou")

    with monkeypatch.context() as patch:
        patch.setattr(sim, "_deal", failure)
        with pytest.raises(RuntimeError, match="saída falhou"):
            sim.run(book.path, command)
    assert sim.run(book.path) == before
    assert sim.run(book.path, command)["balance"] == 9993


def test_plan_validates_both_levels_and_leaves_other_unfilled_intent_untouched(book):
    for fields in (dict(stop=95), dict(target=105), dict(stop=100, target=110),
                   dict(stop=99.5, target=101), dict(stop=105, target=95), dict(stop=90, target=112)):
        with pytest.raises(sim.SimulationError):
            book.step("reserve", side="compra", volume=1, **fields)
    assert sim.run(book.path)["seq"] == 0
    book.step("reserve", side="compra", volume=1, stop=95, target=105)
    book.step("accept")
    book.step("fill", volume=1)
    book.uid = str(uuid.uuid4())
    book.step("reserve", side="venda", volume=2, stop=105, target=95)
    book.step("accept")
    after = book.step("mark", price=94)
    assert len(after["deals"]) == 2 and after["reserved"] == 24
    assert after["intents"][1]["state"] == "ACEITA"
    assert "protection" not in book.step("cancel")["intents"][1]


def test_stop_competes_with_fill_on_same_partial_revision(book):
    book.step("reserve", side="compra", volume=2, stop=95, target=105)
    book.step("accept")
    current = book.step("fill", volume=1)
    seq = current["seq"]
    barrier = threading.Barrier(2)

    def submit(command):
        barrier.wait()
        try:
            return sim.run(book.path, command)["seq"]
        except sim.SimulationError as exc:
            assert "mudou" in str(exc)
            return None

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(submit, [request(seq, "mark", price=95),
                                        request(seq, "fill", book.uid, volume=1)]))
    assert results.count(None) == 1
    after = sim.run(book.path)
    if after["exposure"]:
        assert after["exposure"] == 24 and after["reserved"] == 0
        after = book.step("mark", price=95)
        assert after["balance"] == 9986
    else:
        assert after["balance"] == 9993
    assert after["exposure"] == after["reserved"] == 0
    assert sum(d["volume"] for d in after["deals"] if d["entry"] == 1) == after["intents"][0]["filled"]


def test_each_simulation_level_preview_matches_the_deal_contract(book):
    levels = sim.protection_levels()
    assert set(levels) == {"compra", "venda"}
    for side, sign in (("compra", 1), ("venda", -1)):
        assert {row["price"] for row in levels[side]} == set(range(90, 111)) - {100}
        for row in levels[side]:
            movement = sign * (row["price"] - 100)
            assert row["kind"] == ("stop" if movement < 0 else "target")
            assert row["results"] == [dict(volume=q, net=(movement - 2) * q) for q in range(1, 6)]


@pytest.mark.parametrize("unit,minimum,total,expected", [
    (1, 1, 5, [1, 1, 3]),
    ("0.01", "0.01", "0.05", ["0.01", "0.01", "0.03"]),
    (5, 5, 25, [5, 5, 15]),
])
def test_exit_volume_floor_and_last_leg_keep_exact_remainder(unit, minimum, total, expected):
    from decimal import Decimal
    from mt5_extracao.api.partials import allocation
    result = allocation(total, [33, 33, 34], step=unit, minimum=minimum, maximum=total)
    assert result == [Decimal(str(v)) for v in expected]
    assert sum(result) == Decimal(str(total))


def test_exit_volume_bounds_and_non_monotone_remainder():
    from mt5_extracao.api.partials import allocation
    with pytest.raises(ValueError, match="mínimo 4.*máximo 5"):
        allocation(3, [25, 25, 50], step=1, minimum=1, maximum=5)
    for volume, percentages in [(2.5, [50, 50]), (3, [60, 30]), (1, [False, 100]), (1, [101, -1]),
                                (5, [10, 10, 10, 10, 10, 50]), (6, [100]), (0, [100])]:
        with pytest.raises(ValueError):
            allocation(volume, percentages, step=1, minimum=1, maximum=5)
    # O saldo da última pode diminuir quando duas pernas alcançam o próximo degrau.
    assert allocation(9, [40, 40, 20], step=1, minimum=3, maximum=10) == [3, 3, 3]
    with pytest.raises(ValueError, match="mínimo 9.*máximo 9"):
        allocation(10, [40, 40, 20], step=1, minimum=3, maximum=10)


@pytest.mark.parametrize("side,sign", [("compra", 1), ("venda", -1)])
def test_simulated_exit_ladder_restarts_gap_and_final_stop(book, side, sign):
    step = book.step
    step("reserve", side=side, volume=5)
    step("accept")
    step("fill", volume=5)
    levels = [dict(price=100 + sign * n, percent=p) for n, p in [(3, 33), (5, 33), (8, 34)]]
    plan = step("plan_exits", stop=100 - sign * 5, targets=levels)
    assert plan["exposure"] == 60 and plan["reserved"] == 0
    cut = (plan["seq"], plan["digest"], plan["risk_day"])
    quote = request(plan["seq"], "mark", price=100 + sign * 6)
    partial = sim.run(book.path, quote)
    assert sim.run(book.path, quote) == partial
    assert partial == sim.run(book.path)
    assert [d["volume"] for d in partial["deals"]] == [5, 1, 1]
    assert [e["trigger"] for e in partial["events"][-2:]] == ["alvo 1", "alvo 2"]
    assert partial["exposure"] == 36 and partial["intents"][0]["open"] == 3
    assert len(step("mark", price=100 + sign * 6)["deals"]) == 3
    final = step("mark", price=100 - sign * 6)
    assert [d["volume"] for d in final["deals"]] == [5, 1, 1, 3]
    assert final["exposure"] == 0 and final["balance"] == 9984 and final["daily_loss"] == 24
    assert final["performance"]["summary"]["net"] == final["calendar"]["days"][0]["net"] == -16
    assert sim.run(book.path, cut=cut) == plan


def test_exit_ladder_rejects_wrong_side_stale_volume_and_partial_entry(book):
    step = book.step
    step("reserve", side="compra", volume=4)
    step("accept")
    step("fill", volume=3)
    levels = [dict(price=104, percent=50), dict(price=108, percent=50)]
    with pytest.raises(sim.SimulationError):
        step("plan_exits", stop=95, targets=levels)
    step("cancel")
    for invalid in (levels[::-1], [levels[0], levels[0]], [dict(price=100, percent=100)],
                    [dict(price=105.5, percent=100)], [dict(price=105, percent=100, volume=3)],
                    [dict(price=105, percent=25), dict(price=106, percent=75)]):
        with pytest.raises(sim.SimulationError):
            step("plan_exits", stop=95, targets=invalid)
    step("plan_exits", stop=95, targets=levels)
    step("lose_exit_ack", price=102, volume=1)
    recovered = step("reconcile")
    assert [leg["remaining"] for leg in recovered["intents"][0]["protection"]["legs"]] == [0, 2]
    assert step("mark", price=104)["exposure"] == 24
    final = step("mark", price=109)
    assert final["exposure"] == 0 and final["balance"] == 10014


def test_exit_ladder_multiple_targets_rollback_is_atomic(book, monkeypatch):
    step = book.step
    step("reserve", side="compra", volume=3)
    step("accept")
    step("fill", volume=3)
    plan = step("plan_exits", stop=95, targets=[dict(price=104, percent=50), dict(price=108, percent=50)])
    original = sim._deal

    def fail_second(item, *args, **kwargs):
        if item["open"] == 2:
            raise sqlite3.OperationalError("segunda saída")
        return original(item, *args, **kwargs)

    monkeypatch.setattr(sim, "_deal", fail_second)
    with pytest.raises(sqlite3.OperationalError, match="segunda saída"):
        step("mark", price=110)
    assert sim.run(book.path) == plan
    with pytest.raises(sim.SimulationError, match="plano"):
        step("protect", stop=95, target=105)


def test_five_targets_and_simultaneous_quote_only_exit_once(book):
    book.step("reserve", volume=5, side="compra")
    book.step("accept")
    book.step("fill", volume=5)
    plan = book.step("plan_exits", stop=95, targets=[dict(price=p, percent=20) for p in range(101, 106)])
    quote = request(plan["seq"], "mark", price=105)
    ready = threading.Barrier(2)

    def cycle():
        ready.wait()
        return sim.run(book.path, quote)

    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = [future.result() for future in [pool.submit(cycle), pool.submit(cycle)]]
    assert a == b == sim.run(book.path)
    assert a["exposure"] == 0 and a["balance"] == 10015
    assert len(a["deals"]) == 6
    assert [e["trigger"] for e in a["events"][-5:]] == [f"alvo {i}" for i in range(1, 6)]
    assert all(e["parent_request"] == quote["request_id"] for e in a["events"][-5:])
    assert [e["intent"]["open"] for e in a["events"][-5:]] == [4, 3, 2, 1, 0]
    assert [leg["remaining"] for leg in a["events"][3]["intent"]["protection"]["legs"]] == [1] * 5


@pytest.mark.parametrize("side,sign", [("compra", 1), ("venda", -1)])
def test_protect_each_target_independently_and_restore_scope(book, side, sign):
    step = book.step
    step("reserve", side=side, volume=5)
    step("accept")
    step("fill", volume=5)
    levels = [dict(price=100 + sign * p, percent=q, stop=100 - sign * s)
              for p, q, s in [(3, 20, 7), (6, 40, 2), (9, 40, 5)]]
    command = request(3, "plan_stops", book.uid, targets=levels)
    preview = sim.preview_exits(book.path, command)
    original = sim.run(book.path, command)
    assert preview == original["intents"][0]["protection"]
    assert preview["estimate"] == dict(volume=5, fees=10, risk=60, at_stops=-31, at_targets=23)
    assert sim.run(book.path) == original
    initial = (original["seq"], original["digest"], original["risk_day"])
    middle = step("mark", price=100 - sign * 3)
    assert middle["events"][-1]["trigger"] == "stop 2"
    assert [leg["remaining"] for leg in middle["intents"][0]["protection"]["legs"]] == [1, 0, 2]
    assert middle["exposure"] == 36 and middle["daily_loss"] == 10
    assert sim.run(book.path) == middle
    up = step("mark", price=100 + sign * 7)
    assert up["events"][-1]["trigger"] == "alvo 1"
    assert [leg["remaining"] for leg in up["intents"][0]["protection"]["legs"]] == [0, 0, 2]
    end = step("mark", price=100 - sign * 8)
    assert end["events"][-1]["trigger"] == "stop 3"
    assert [d["volume"] for d in end["deals"]] == [5, 2, 1, 2]
    assert end["daily_loss"] == 30 and end["exposure"] == 0
    assert end["balance"] == 9975 and end["calendar"]["days"][0]["net"] == -25
    assert sim.run(book.path, cut=initial) == original


def test_stops_require_all_levels_and_do_not_override_other_legs(book):
    step = book.step
    step("reserve", side="compra", volume=4)
    step("accept")
    before = step("fill", volume=4)
    first = dict(price=104, percent=50, stop=94)
    second = dict(price=108, percent=50, stop=97)
    for invalid in [dict(price=108, percent=50), *(dict(second, stop=s) for s in [None, False, 99.0, 89, 100, 103])]:
        with pytest.raises(sim.SimulationError):
            step("plan_stops", targets=[first, invalid])
        assert sim.run(book.path) == before
    with pytest.raises(sim.SimulationError):
        step("plan_exits", targets=[first, second], stop=93)
    step("plan_stops", targets=[first, second])
    step("lose_exit_ack", price=96, volume=1)
    settled = step("reconcile")
    assert settled["events"][-1]["trigger"] == "stop 2"
    assert settled["exposure"] == 12
    assert [leg["remaining"] for leg in settled["intents"][0]["protection"]["legs"]] == [1, 0]
    assert step("mark", price=104)["exposure"] == 0


def test_gap_stops_only_remaining_at_new_price_even_while_halted(book):
    step = book.step
    step("reserve", side="compra", volume=4)
    step("accept")
    step("fill", volume=4)
    step("plan_stops", targets=[dict(price=104, percent=50, stop=92), dict(price=106, percent=50, stop=97)])
    step("halt")
    closed = step("mark", price=90)
    assert [e["trigger"] for e in closed["events"][-2:]] == ["stop 2", "stop 1"]
    assert closed["daily_loss"] == 48 and closed["exposure"] == 0 and closed["halted"]
    assert [d["volume"] for d in closed["deals"]] == [4, 2, 2]


def test_exit_plan_target_can_lose_after_commission(book):
    book.step("reserve", side="venda", volume=5)
    book.step("accept")
    book.step("fill", volume=5)
    event = book.step("plan_exits", stop=105, targets=[dict(price=p, percent=20) for p in range(99, 94, -1)])
    plan = event["intents"][0]["protection"]
    assert [t["target_net"] for t in plan["legs"]] == [-1, 0, 1, 2, 3]
    assert [t["stop_net"] for t in plan["legs"]] == [-7] * 5
    assert plan["estimate"]["at_targets"] == 5
    for price in range(99, 94, -1):
        book.step("mark", price=price)
    result = sim.run(book.path)
    assert result["balance"] == 10005 and result["daily_loss"] == 1
    assert result["events"][3]["intent"]["protection"] == plan


def test_wallet_volume_and_stop_rules_survive_restart_and_guard_old_clients(book):
    path = book.path
    def change(wallet, action, intent=None, **kwargs):
        return sim.run(path, _wallet_request(sim.run(path)["seq"], wallet, action, intent, **kwargs))

    a, b, c = (str(uuid.uuid4()) for _ in range(3))
    first = change(1, "reserve", a, side="compra", volume=1)
    old = (1, first["digest"], first["risk_day"])
    rule = change(2, "wallet_rules", max_volume=3, require_stop=True)
    assert rule == sim.run(path)
    assert rule["scope"] == sim.ACCOUNT and not rule["portfolios"][0]["require_stop"]
    assert rule["portfolios"][1]["require_stop"] and rule["portfolios"][1]["max_volume"] == 3
    with pytest.raises(sim.SimulationError, match="stop obrigatório"):
        change(2, "reserve", b, side="compra", volume=1)
    with pytest.raises(sim.SimulationError, match="sem proteção"):
        change(1, "wallet_rules", max_volume=4, require_stop=True)
    assert sim.run(path) == rule
    change(2, "reserve", b, side="venda", volume=2, stop=105, target=95)
    approved = change(2, "accept", b)
    assert [p["volume"] for p in approved["amendments"][b] if p["allowed"]] == [1, 3]
    with pytest.raises(sim.SimulationError, match="volume"):
        change(2, "amend", b, volume=4)
    partial = change(2, "fill", b, volume=1)
    assert partial["portfolios"][1]["volume_used"] == 2
    assert [p["volume"] for p in partial["portfolios"][1]["previews"] if p["allowed"]] == [1]
    with pytest.raises(sim.SimulationError, match="volume"):
        change(2, "reserve", c, side="compra", volume=2, stop=95, target=105)
    with pytest.raises(sim.SimulationError, match="volume"):
        change(2, "wallet_rules", max_volume=1, require_stop=True)
    assert sim.run(path) == partial
    change(2, "cancel", b)
    change(2, "reserve", c, side="compra", volume=2, stop=95, target=105)
    limited = sim.run(path)
    assert not any(p["allowed"] for p in limited["portfolios"][1]["previews"])
    assert limited["portfolios"][0]["previews"][0]["allowed"]
    assert sim.run(path, cut=old) == first
    change(2, "cancel", c)
    closed = change(2, "exit", b, volume=1, price=99)
    assert closed["portfolios"][1]["volume_used"] == 0
    assert closed["reserved"] == 12 and closed["exposure"] == 0


def test_wallet_rule_race_cannot_allow_unprotected_reservation(book):
    gate = threading.Barrier(2)
    requests = [_wallet_request(0, 1, "wallet_rules", max_volume=1, require_stop=True),
                _wallet_request(0, 1, "reserve", book.uid, side="venda", volume=2)]

    def attempt(command):
        gate.wait()
        try:
            return sim.run(book.path, command)
        except sim.SimulationError as exc:
            assert exc.status == 409
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(attempt, requests))
    assert sum(bool(r) for r in results) == 1
    state = sim.run(book.path)
    assert state["seq"] == 1
    losing = requests[results.index(None)]
    with pytest.raises(sim.SimulationError, match="volume|stop obrigatório|sem proteção"):
        sim.run(book.path, dict(losing, expected_seq=1))
    assert sim.run(book.path) == state


def test_wallet_rule_validation_does_not_coerce_numbers_and_flags(book):
    for volume, flag in [(0, True), (6, True), (True, True), (2.5, False), (5, 1), (5, None), (5, "false")]:
        with pytest.raises(sim.SimulationError) as error:
            sim.run(book.path, _wallet_request(0, 1, "wallet_rules", max_volume=volume, require_stop=flag))
        assert error.value.status == 400
    assert not sim.run(book.path)["events"]
    valid = sim.run(book.path, _wallet_request(0, 1, "wallet_rules", max_volume=5, require_stop=True))
    assert valid["portfolios"][0]["require_stop"] is True


@pytest.mark.parametrize("side,sign", [("compra", 1), ("venda", -1)])
def test_close_selected_leg_uses_mark_and_preserves_other_stops(book, side, sign):
    step = book.step
    step("reserve", side=side, volume=3)
    step("accept")
    step("fill", volume=3)
    step("plan_stops", targets=[dict(price=100 + sign * p, percent=50, stop=100 - sign * s)
                                for p, s in [(4, 7), (8, 2)]])
    step("mark", price=100 + sign * 3)
    before = step("halt")
    cut = (before["seq"], before["digest"], before["risk_day"])
    command = request(before["seq"], "exit_leg", book.uid, leg_number=2)
    after = sim.run(book.path, command)
    assert after == sim.run(book.path, command)
    assert [leg["remaining"] for leg in after["intents"][0]["protection"]["legs"]] == [1, 0]
    assert after["events"][-1]["leg_number"] == 2
    assert after["deals"][-1]["volume"] == 2 and after["deals"][-1]["price"] == 100 + sign * 3
    assert after["exposure"] == 12 and after["halted"]
    with pytest.raises(sim.SimulationError, match="sem saldo"):
        step("exit_leg", leg_number=2)
    assert sim.run(book.path) == after
    end = step("mark", price=100 - sign * 7)
    assert end["events"][-1]["trigger"] == "stop 1"
    assert end["exposure"] == 0 and end["balance"] == 9993
    assert end["performance"]["summary"]["net"] == end["calendar"]["days"][0]["net"] == -7
    assert sim.run(book.path, cut=cut) == before


def test_close_leg_rejects_stale_plan_wrong_scope_and_supplied_execution(book):
    step = book.step
    step("reserve", side="compra", volume=4)
    step("accept")
    step("fill", volume=4)
    first = step("plan_exits", stop=95, targets=[dict(price=104, percent=50), dict(price=108, percent=50)])
    command = request(first["seq"], "exit_leg", book.uid, leg_number=2)
    current = step("plan_exits", stop=96, targets=[dict(price=105, percent=25), dict(price=108, percent=75)])
    with pytest.raises(sim.SimulationError, match="mudou"):
        sim.run(book.path, command)
    command["expected_seq"] = current["seq"]
    with pytest.raises(sim.SimulationError, match="outra carteira"):
        sim.run(book.path, dict(command, scope=sim.PORTFOLIOS[1]))
    for change in (dict(volume=1), dict(price=110), dict(leg_number=True), dict(leg_number=2.0),
                   dict(leg_number=0), dict(leg_number=6)):
        with pytest.raises(sim.SimulationError) as exc:
            sim.run(book.path, {**command, **change})
        assert exc.value.status == 400
    assert sim.run(book.path) == current
    assert sim.run(book.path, command)["exposure"] == 12
    assert step("exit_leg", leg_number=1)["balance"] == 9992


def test_manual_leg_and_quote_race_close_once(book):
    step = book.step
    step("reserve", side="compra", volume=3)
    step("accept")
    step("fill", volume=3)
    state = step("plan_exits", stop=95, targets=[dict(price=104, percent=50), dict(price=108, percent=50)])
    barrier = threading.Barrier(2)

    def execute(command):
        barrier.wait()
        try:
            sim.run(book.path, command)
        except sim.SimulationError as exc:
            assert exc.status == 409 and "mudou" in str(exc)
            return False
        return True

    close = request(state["seq"], "exit_leg", book.uid, leg_number=2)
    mark = request(state["seq"], "mark", price=108)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(execute, [close, mark]))
    assert sum(results) == 1
    if results[0]:
        step("mark", price=108)
    end = sim.run(book.path)
    assert sorted(d["volume"] for d in end["deals"]) == [1, 2, 3]
    assert sorted(e["leg_number"] for e in end["events"] if "leg_number" in e) == [1, 2]
    assert end["balance"] == (10002 if results[0] else 10018)
    assert end["exposure"] == end["reserved"] == 0


def _moving_plan(book, sign=1):
    step = book.step
    step("reserve", side="compra" if sign == 1 else "venda", volume=3)
    step("accept")
    step("fill", volume=3)
    return step("plan_stops", targets=[dict(price=100 + sign * p, percent=50, stop=100 - sign * s)
                                       for p, s in [(4, 7), (8, 2)]])


@pytest.mark.parametrize("sign", [1, -1])
def test_moving_stop_restarts_steps_and_never_loosens(book, sign):
    _moving_plan(book, sign)
    step = book.step
    state = step("manage_leg", leg_number=2, breakeven=dict(trigger=3, lock=1),
                 trailing=dict(trigger=4, distance=2, step=2))
    cut = (state["seq"], state["digest"], state["risk_day"])
    step("halt")

    def move(points, protected):
        result = step("mark", price=100 + sign * points)
        legs = result["intents"][0]["protection"]["legs"]
        assert legs[0]["stop"] == 100 - sign * 7
        assert legs[1]["stop"] == 100 + sign * protected
        assert legs[1]["stop_net"] == 2 * (protected - 2)
        assert sim.run(book.path) == result
        return result

    move(2, -2)
    locked = move(3, 1)
    assert locked["events"][-1]["parent_request"] == locked["events"][-2]["command"]["request_id"]
    assert locked["events"][-1]["state"] == "STOP_AJUSTADO"
    paid = move(4, 2)
    assert paid["exposure"] == 24 and paid["deals"][-1]["volume"] == 1
    move(5, 2)
    move(6, 4)
    move(5, 4)
    end = step("mark", price=100 + sign * 3)
    assert end["events"][-1]["trigger"] == "stop 2"
    assert [d["volume"] for d in end["deals"]] == [3, 1, 2]
    assert end["balance"] == 10004 and end["exposure"] == 0 and end["halted"]
    assert end["performance"]["summary"]["net"] == end["calendar"]["days"][0]["net"] == 4
    assert sim.run(book.path, cut=cut) == state


def test_moving_stop_refuses_bad_rules_backdating_and_replacement(book):
    _moving_plan(book)
    step = book.step
    state = step("mark", price=101)
    for be, trail in [(None, None), (dict(trigger=1, lock=0), None), (dict(trigger=3, lock=3), None),
                      (dict(trigger=3, lock=-1), None), (dict(trigger=True, lock=0), None),
                      (dict(trigger=8, lock=0), None), (dict(trigger=4, lock=0, extra=1), None),
                      (None, dict(trigger=4, distance=0, step=1)), (None, dict(trigger=4, distance=1, step=0)),
                      (None, dict(trigger=4, distance=2, step=True)), (None, [])]:
        with pytest.raises(sim.SimulationError):
            step("manage_leg", leg_number=2, breakeven=be, trailing=trail)
    assert sim.run(book.path) == state
    step("manage_leg", leg_number=2, breakeven=dict(trigger=3, lock=0), trailing=None)
    active = step("mark", price=103)
    with pytest.raises(sim.SimulationError, match="gestão"):
        step("manage_leg", leg_number=2, breakeven=None, trailing=dict(trigger=4, distance=1, step=1))
    with pytest.raises(sim.SimulationError, match="gestão"):
        step("plan_exits", targets=[dict(price=110, percent=100)], stop=90)
    assert sim.run(book.path) == active
    step("mark", price=100)
    assert sim.run(book.path)["daily_loss"] == 4


def test_moving_stop_checks_entry_price_after_lost_confirmation(book):
    _moving_plan(book)
    step = book.step
    step("manage_leg", leg_number=1, breakeven=None, trailing=dict(trigger=2, distance=1, step=1))
    step("mark", price=103)
    book.uid = str(uuid.uuid4())
    step("reserve", side="venda", volume=1)
    step("accept")
    step("lose_ack", volume=1)
    with pytest.raises(sim.SimulationError, match="incerta"):
        step("mark", price=105)
    result = step("reconcile")
    assert result["events"][-1]["trigger"] == "stop 1"
    assert [i["open"] for i in result["intents"]] == [2, 1]
    assert result["deals"][-1]["price"] == 100 and result["exposure"] == 36


def test_moving_stop_adjustment_and_target_roll_back_together(book, monkeypatch):
    _moving_plan(book)
    before = book.step("manage_leg", leg_number=2, breakeven=dict(trigger=2, lock=1),
                       trailing=dict(trigger=4, distance=2, step=1))
    command = request(before["seq"], "mark", price=106)
    original = sim._append

    def capture_then_fail(db, events, data, now, **options):
        original(db, events, data, now, **options)
        if data["action"] == "exit":
            assert events[-2]["state"] == "STOP_AJUSTADO"
            raise RuntimeError("falha após ajuste")

    with monkeypatch.context() as patch:
        patch.setattr(sim, "_append", capture_then_fail)
        with pytest.raises(RuntimeError, match="após ajuste"):
            sim.run(book.path, command)
    assert sim.run(book.path) == before
    updated = sim.run(book.path, command)
    assert sim.run(book.path, command) == updated
    assert [e["state"] for e in updated["events"][-3:]] == ["COTACAO", "STOP_AJUSTADO", "SAIDA_PARCIAL"]
    assert all(e["parent_request"] == command["request_id"] for e in updated["events"][-2:])
    internal = updated["events"][-2]["command"]
    with pytest.raises(sim.SimulationError, match="desconhecida"):
        sim.run(book.path, internal)
    assert sim.run(book.path) == updated


def test_moving_stop_both_legs_stronger_lock_and_gap_through_targets(book):
    _moving_plan(book)
    for number in (1, 2):
        book.step("manage_leg", leg_number=number, breakeven=dict(trigger=3, lock=2),
                  trailing=dict(trigger=2, distance=2, step=1))
    state = book.step("mark", price=103)
    assert [leg["stop"] for leg in state["intents"][0]["protection"]["legs"]] == [102, 102]
    assert [e["command"]["change"]["reason"] for e in state["events"][-2:]] == ["breakeven"] * 2
    end = book.step("mark", price=110)
    assert end["seq"] == state["seq"] + 3
    assert end["balance"] == 10024 and end["exposure"] == 0


def test_moving_stop_exit_keeps_remaining_envelope_and_exact_cut(book):
    _moving_plan(book)
    step = book.step
    step("manage_leg", leg_number=2, breakeven=dict(trigger=3, lock=1), trailing=None)
    active = step("mark", price=103)
    assert active["intents"][0]["protection"]["stop"] == 101
    state = step("exit_leg", leg_number=2)
    assert state["intents"][0]["protection"]["stop"] == 93
    assert state["intents"][0]["protection"]["legs"][0]["remaining"] == 1
    assert sim.run(book.path, cut=(active["seq"], active["digest"], active["risk_day"])) == active
    end = step("mark", price=100)
    assert end["intents"][0]["open"] == 1


def _wallet_profile(seq, scope=sim.SCOPE, **changes):
    values = dict(name="Tendência", code="TND", color="#2255aa", magic=71, capital=4000)
    return dict(request(seq, "wallet_create", **{**values, **changes}), scope=scope)


def test_wallet_identity_is_unique_and_preserves_frozen_cash(book):
    before = sim.run(book.path, _wallet_profile(0))
    assert before["portfolios"][0]["profile"]["magic"] == 71
    assert before["portfolios"][0]["return_pct"] == 0
    other = sim.PORTFOLIOS[1]
    with pytest.raises(sim.SimulationError, match="magic"):
        sim.run(book.path, _wallet_profile(1, other, code="REV", name="Reversão", capital=None))
    with pytest.raises(sim.SimulationError, match="capital"):
        sim.run(book.path, _wallet_profile(1, other, code="REV", name="Reversão", capital=6001, magic=72))
    second = sim.run(book.path, _wallet_profile(1, other, code="REV", name="Reversão", capital=None, magic=72))
    assert second["portfolios"][1]["return_pct"] is None and second["capital"] == 10000
    step = book.step
    step("reserve", side="compra", volume=2)
    step("accept")
    step("lose_ack", volume=2)
    open_state = step("reconcile")
    assert open_state["intents"][0]["magic"] == 71 and open_state["deals"][0]["magic"] == 71
    with pytest.raises(sim.SimulationError, match="saldo"):
        sim.run(book.path, request(open_state["seq"], "wallet_archive"))
    end = step("exit", volume=2, price=110)
    assert [d["magic"] for d in end["deals"]] == [71, 71]
    assert end["performance"]["ranking"][0]["origin"] == "manual"
    assert end["performance"]["ranking"][0]["label"] == "TND · Tendência"
    assert end["portfolios"][0]["return_pct"] == pytest.approx(0.4)
    assert end["portfolios"][1]["return_pct"] is None
    archived = sim.run(book.path, request(end["seq"], "wallet_archive"))
    assert archived["portfolios"][0]["archived"] and archived["deals"] == end["deals"]
    assert all(not row["allowed"] for row in archived["portfolios"][0]["previews"])
    assert sim.run(book.path, cut=(end["seq"], end["digest"], end["risk_day"])) == end
    book.uid = str(uuid.uuid4())
    with pytest.raises(sim.SimulationError, match="arquivada"):
        step("reserve", side="venda", volume=1)
    assert sim.run(book.path) == archived
    other_state = sim.run(book.path, dict(request(archived["seq"], "reserve", book.uid, side="venda", volume=1),
                                          scope=other))
    assert other_state["intents"][-1]["magic"] == 72 and other_state["reserved"] == 12


def test_wallet_profile_validation_and_no_reclassification(book):
    for edit in (dict(code=""), dict(name=" "), dict(name="A\nB"), dict(magic=0), dict(magic=True),
                 dict(capital=0), dict(capital=True), dict(color="red"), dict(color="#11111Z")):
        with pytest.raises(sim.SimulationError) as problem:
            sim.run(book.path, _wallet_profile(0, **edit))
        assert problem.value.status == 400
    book.step("reserve", side="venda", volume=1)
    canceled = book.step("cancel")
    with pytest.raises(sim.SimulationError, match="histórico"):
        sim.run(book.path, _wallet_profile(2))
    assert sim.run(book.path) == canceled


def test_wallet_concurrent_magic_reservation_has_only_one_owner(book):
    barrier = threading.Barrier(2)
    a = _wallet_profile(0)
    b = _wallet_profile(0, sim.PORTFOLIOS[1], name="Reversão", code="REV")

    def create(command):
        barrier.wait()
        try:
            sim.run(book.path, command)
            return True
        except sim.SimulationError as exc:
            assert exc.status == 409 and "mudou" in str(exc)
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(create, (a, b)))
    assert sum(results) == 1
    loser = b if results[0] else a
    with pytest.raises(sim.SimulationError, match="magic"):
        sim.run(book.path, dict(loser, expected_seq=1))
    state = sim.run(book.path)
    assert sum("profile" in p for p in state["portfolios"]) == state["seq"] == 1


def test_wallet_archived_retains_identifier_risk_and_history(book):
    sim.run(book.path, _wallet_profile(0))
    step = book.step
    step("reserve", side="venda", volume=1)
    step("accept")
    step("fill", volume=1)
    closed = step("exit", volume=1, price=110)
    assert closed["portfolios"][0]["return_pct"] == pytest.approx(-.3)
    end = sim.run(book.path, request(closed["seq"], "wallet_archive"))
    assert end["remaining"] == 48 and end["portfolios"][0]["daily_loss"] == 12
    with pytest.raises(sim.SimulationError, match="magic"):
        sim.run(book.path, _wallet_profile(6, sim.PORTFOLIOS[1], name="Outra", code="OUT"))
    with pytest.raises(sim.SimulationError, match="arquivada"):
        sim.run(book.path, request(6, "wallet_limit", limit=31))
    assert sim.run(book.path) == end


def _save_plan(book, side="compra"):
    sign = 1 if side == "compra" else -1
    book.step("reserve", side=side, volume=3)
    book.step("accept")
    book.step("fill", volume=3)
    plan = book.step("plan_stops", targets=[dict(price=100 + 4 * sign, stop=100 - 7 * sign, percent=50),
                                           dict(price=100 + 8 * sign, stop=100 - 2 * sign, percent=50)])
    command = request(plan["seq"], "save_exit_preset", book.uid, name="Duas saídas", revision=1, source_seq=4)
    saved = sim.run(book.path, command)
    assert saved["events"][-1]["state"] == "PRESET_SALVO"
    assert sim.run(book.path, command) == saved
    for key in ("intents", "exposure", "reserved", "performance", "deals"):
        assert saved[key] == plan[key]
    return saved


@pytest.mark.parametrize("side,sign", [("compra", 1), ("venda", -1)])
def test_plan_preset_history_keeps_the_original_exit_prices_and_allocates_again(book, side, sign):
    saved = _save_plan(book, side)
    cut = (saved["seq"], saved["digest"], saved["risk_day"])
    step = book.step
    step("plan_exits", stop=100 - 5 * sign, targets=[dict(price=100 + 6 * sign, percent=100)])
    step("save_exit_preset", name="Duas saídas", revision=2, source_seq=6)
    assert sim.run(book.path, cut=cut) == saved
    step("mark", price=100 + 6 * sign)
    book.uid = str(uuid.uuid4())
    step("reserve", side=side, volume=4)
    step("accept")
    state = step("fill", volume=4)
    replay = request(state["seq"], "apply_exit_preset", book.uid, name="Duas saídas", revision=1)
    plan = sim.preview_exits(book.path, replay)
    assert sim.run(book.path) == state
    assert [leg["volume"] for leg in plan["legs"]] == [2, 2]
    assert plan["estimate"] == dict(volume=4, fees=8, risk=48, at_stops=-26, at_targets=16)
    assert plan["preset"] == dict(name="Duas saídas", revision=1, source_seq=4, saved_seq=5)
    armed = sim.run(book.path, replay)
    assert armed["intents"][-1]["protection"] == plan
    assert sim.run(book.path, replay) == armed
    step("mark", price=100 + 4 * sign)
    final = step("mark", price=100 - 2 * sign)
    assert final["performance"]["summary"]["net"] == final["calendar"]["days"][0]["net"] == 8
    assert final["balance"] == 10008 and not final["exposure"]
    assert sim.run(book.path, cut=cut) == saved


def test_plan_preset_refuses_stale_forged_and_cross_wallet_requests(book):
    saved = _save_plan(book)
    for fields in (dict(name=""), dict(name="Duas saídas "), dict(name="duas saídas"), dict(revision=1),
                   dict(source_seq=3), dict(source_seq=True), dict(revision=3), dict(source_seq=8),
                   dict(revision=False), dict(source_seq=5), dict(scope=sim.PORTFOLIOS[1])):
        data = request(saved["seq"], "save_exit_preset", book.uid, name="Duas saídas", source_seq=4, revision=2)
        with pytest.raises(sim.SimulationError):
            sim.run(book.path, {**data, **fields})
    cmd = request(saved["seq"], "apply_exit_preset", book.uid, name="Duas saídas", revision=1)
    for fields in (dict(stop=99), dict(revision=2), dict(scope=sim.PORTFOLIOS[1]), dict(name="Outra"),
                   dict(revision=True), dict(intent_id=str(uuid.uuid4()))):
        for function in (sim.preview_exits, sim.run):
            with pytest.raises(sim.SimulationError):
                function(book.path, {**cmd, **fields})
    assert sim.run(book.path) == saved
    book.step("mark", price=105)
    with pytest.raises(sim.SimulationError):
        sim.run(book.path, cmd)
    with pytest.raises(sim.SimulationError):
        book.step("apply_exit_preset", name="Duas saídas", revision=1)
    book.step("mark", price=108)
    book.uid = str(uuid.uuid4())
    book.step("reserve", side="venda", volume=2)
    book.step("accept")
    book.step("fill", volume=2)
    with pytest.raises(sim.SimulationError, match="lado"):
        book.step("apply_exit_preset", name="Duas saídas", revision=1)


@pytest.mark.parametrize("side,stop,target", [("compra", 95, 108), ("venda", 105, 92)])
def test_amend_risk_uses_real_wallet_denominator_and_reopens_the_previous_receipt(book, side, stop, target):
    from copy import deepcopy
    sim.run(book.path, _wallet_profile(0))
    book.step("reserve", side=side, volume=1, stop=stop, target=target)
    state = book.step("accept")
    old = deepcopy(state)
    del old["digest"]
    for choice in old["amendments"][book.uid]:
        choice.pop("wallet_risk_pct", None)
        choice.pop("protection", None)
    old["digest"] = sim._digest(old)
    option = state["amendments"][book.uid][2]
    assert option["wallet_risk_pct"] == 0.9 and option["risk_pct"] == 0.36
    assert option["protection"] == dict(stop_distance=5, target_distance=8, stop_net=-21, target_net=18)
    assert option["reservation"] == 36 and option["fees"] == 6
    assert sim.run(book.path, cut=(state["seq"], old["digest"], state["risk_day"])) == old
    amended = book.step("amend", volume=3)
    assert option["remaining"] == amended["remaining"]
    book.step("fill", volume=3)
    end = book.step("mark", price=stop)
    assert end["balance"] == 9979 and end["performance"]["summary"]["net"] == option["protection"]["stop_net"]
    assert sim.run(book.path, cut=(state["seq"], state["digest"], state["risk_day"])) == state


def test_amend_risk_omits_wallet_ratio_if_capital_unknown_and_distances_follow_the_entry(book):
    sim.run(book.path, _wallet_profile(0, capital=None))
    book.step("reserve", side="venda", volume=2)
    option = book.step("accept")["amendments"][book.uid][0]
    assert "wallet_risk_pct" not in option and "protection" not in option
    for levels in sim.protection_levels().values():
        assert all(row["distance"] == abs(row["price"] - 100) for row in levels)


def _robot_step(book, action, uid, *, scope=sim.SCOPE, **kwargs):
    state = sim.run(book.path)
    data = request(state["seq"], "robot." + action, None if action != "reserve" else book.uid,
                   deployment_id=uid, **kwargs)
    return sim.run(book.path, {**data, "scope": scope})


def _register_sim_robot(book, magic, *, scope=sim.SCOPE, revision=1):
    uid = str(uuid.uuid4())
    state = _robot_step(book, "register", uid, scope=scope, magic=magic, preset_revision=revision)
    robot = state["deployments"][-1]
    assert robot["state"] == "PARADO" and robot["deployment_id"] == uid
    assert len(robot["inputs_sha"]) == len(robot["fingerprint"]) == 64
    assert robot["scope"] == scope and robot["magic"] == magic
    return robot


def _observe_robot(book, robot, action="ack", **changes):
    receipt = {k: robot[k] for k in ("inputs_sha", "fingerprint")}
    receipt["control_id"] = next(r["control_id"] for r in sim.run(book.path)["deployments"]
                                 if r["deployment_id"] == robot["deployment_id"])
    return _robot_step(book, action, robot["deployment_id"], scope=robot["scope"], **{**receipt, **changes})


def _start_sim_robot(book, robot):
    start = _robot_step(book, "start", robot["deployment_id"], scope=robot["scope"])
    assert next(r for r in start["deployments"] if r["magic"] == robot["magic"])["state"] == "INICIANDO"
    return _observe_robot(book, robot)


def test_sim_robot_heartbeat_controls_entry_and_keeps_existing_risk_after_restart(book):
    robot = _register_sim_robot(book, 72)
    uid = robot["deployment_id"]
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "reserve", uid)
    active = _start_sim_robot(book, robot)
    assert active["deployments"][0]["state"] == "ATIVO"
    cut = (active["seq"], active["digest"], active["risk_day"])
    reserved = _robot_step(book, "reserve", uid)
    assert reserved["reserved"] == 12 and reserved["intents"][0]["magic"] == 72
    book.step("accept")
    book.ms += 30000
    with pytest.raises(sim.SimulationError, match="sinal"):
        book.step("fill", volume=1)
    assert sim.run(book.path)["reserved"] == 12
    assert sim.run(book.path, cut=cut) == active
    _observe_robot(book, robot, "heartbeat")
    book.step("lose_ack", volume=1)
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "pause", uid)
    assert book.step("reconcile")["exposure"] == 12
    assert _robot_step(book, "pause", uid)["deployments"][0]["state"] == "PAUSANDO"
    assert _observe_robot(book, robot)["deployments"][0]["state"] == "PAUSADO"
    book.uid = str(uuid.uuid4())
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "reserve", uid)
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "stop", uid)
    closed = book.step("mark", price=105)
    assert closed["exposure"] == 0 and closed["balance"] == 10003
    assert closed["performance"]["ranking"][0]["magic"] == 72
    assert closed["calendar"]["days"][0]["net"] == 3
    assert _robot_step(book, "stop", uid)["deployments"][0]["state"] == "PARANDO"
    stopped = _observe_robot(book, robot)
    assert stopped["deployments"][0]["state"] == "PARADO"
    assert sim.run(book.path) == stopped and sim.run(book.path, cut=cut) == active


def test_sim_robot_receipt_never_starts_on_stale_mismatching_or_foreign_evidence(book):
    robot = _register_sim_robot(book, 70)
    uid = robot["deployment_id"]
    start = _robot_step(book, "start", uid)
    original = start["events"][-1]["command"]["request_id"]
    for changes in (dict(fingerprint="a" * 64), dict(inputs_sha="b" * 64)):
        with pytest.raises(sim.SimulationError):
            _observe_robot(book, robot, **changes)
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "ack", uid, scope=sim.PORTFOLIOS[1], inputs_sha=robot["inputs_sha"],
                    fingerprint=robot["fingerprint"], control_id=original)
    book.ms += 30000
    with pytest.raises(sim.SimulationError):
        _observe_robot(book, robot)
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "reserve", uid)
    _robot_step(book, "stop", uid)
    _observe_robot(book, robot)
    _start_sim_robot(book, robot)
    assert book.step("halt")["deployments"][0]["state"] == "TRAVADO"
    assert book.step("resume")["deployments"][0]["state"] == "TRAVADO"
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "reserve", uid)
    _robot_step(book, "pause", uid)
    _observe_robot(book, robot)
    pending = _robot_step(book, "resume", uid)
    with pytest.raises(sim.SimulationError, match="outro pedido"):
        _observe_robot(book, robot, control_id=original)
    assert sim.run(book.path) == pending
    assert _observe_robot(book, robot)["deployments"][0]["state"] == "ATIVO"


def test_sim_robot_magic_is_unique_across_wallets_and_shares_last_slot(book):
    sim.run(book.path, _wallet_profile(0))
    with pytest.raises(sim.SimulationError, match="Tendência"):
        _register_sim_robot(book, 71, scope=sim.PORTFOLIOS[1])
    first = _register_sim_robot(book, 72)
    with pytest.raises(sim.SimulationError):
        _register_sim_robot(book, 72, scope=sim.PORTFOLIOS[1])
    with pytest.raises(sim.SimulationError):
        sim.run(book.path, _wallet_profile(2, sim.PORTFOLIOS[1], magic=72, code="B", name="B"))
    other = _register_sim_robot(book, 73, scope=sim.PORTFOLIOS[1], revision=2)
    _start_sim_robot(book, first)
    _start_sim_robot(book, other)
    book.step("reserve", volume=4, side="compra")
    seq = sim.run(book.path)["seq"]

    def reserve(robot):
        command = request(seq, "robot.reserve", str(uuid.uuid4()), deployment_id=robot["deployment_id"])
        try:
            return sim.run(book.path, {**command, "scope": robot["scope"]})["reserved"]
        except sim.SimulationError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert set(pool.map(reserve, [first, other])) == {60, None}
    state = sim.run(book.path)
    assert state["remaining"] == 0 and state["intents"][0]["magic"] == 71
    assert state["intents"][1]["magic"] in (72, 73)
    assert sum(w["reserved"] for w in state["portfolios"]) == 60
    with pytest.raises(sim.SimulationError):
        book.step("amend", volume=5)


@pytest.mark.parametrize("count", [1, 5, 10])
def test_sim_robot_receipts_are_isolated_for_one_five_ten_instances(book, count):
    robots = []
    for index in range(count):
        scope = sim.PORTFOLIOS[index % 2]
        row = _register_sim_robot(book, 800 + index, scope=scope, revision=1 + index % 2)
        _start_sim_robot(book, row)
        robots.append(row)
    reopened = sim.run(book.path)
    assert len({r["inputs_sha"] for r in reopened["deployments"]}) == count
    assert {r["state"] for r in reopened["deployments"]} == {"ATIVO"}
    assert not reopened["deals"] and not reopened["exposure"] and not reopened["reserved"]
    for row in robots[::2]:
        _robot_step(book, "pause", row["deployment_id"], scope=row["scope"])
        _observe_robot(book, row)
    after = sim.run(book.path)
    for index, robot in enumerate(after["deployments"]):
        assert robot["state"] == ("ATIVO" if index % 2 else "PAUSADO")
        assert robot["magic"] == 800 + index
        assert robot["inputs_sha"] == robots[index]["inputs_sha"]
    assert sim.run(book.path, cut=(reopened["seq"], reopened["digest"], reopened["risk_day"])) == reopened


def test_sim_robot_foreign_magic_refused_before_profile_and_position_never_reclassified(book):
    robot = _register_sim_robot(book, 101, revision=2)
    _start_sim_robot(book, robot)
    with pytest.raises(sim.SimulationError, match="SIM Controle 101"):
        sim.run(book.path, _wallet_profile(3, magic=101))
    _robot_step(book, "reserve", robot["deployment_id"])
    book.step("accept")
    with pytest.raises(sim.SimulationError, match="Volume fixo"):
        book.step("amend", volume=2)
    book.step("fill", volume=1)
    assert book.step("halt")["deployments"][0]["state"] == "TRAVADO"
    final = book.step("mark", price=94)
    assert final["balance"] == 10004 and final["performance"]["summary"]["net"] == 4
    assert len(final["deals"]) == 2 and all(d["magic"] == 101 for d in final["deals"])


def test_stopped_robot_can_change_preset_only_with_new_receipt(book):
    old = _register_sim_robot(book, 104)
    uid = old["deployment_id"]

    def change(revision=2):
        return _robot_step(book, "revision", uid, preset_revision=revision)

    live = _start_sim_robot(book, old)
    cut = live["seq"], live["digest"], live["risk_day"]
    with pytest.raises(sim.SimulationError, match="PARADO"):
        change()
    _robot_step(book, "pause", uid)
    _observe_robot(book, old)
    with pytest.raises(sim.SimulationError, match="PARADO"):
        change()
    _robot_step(book, "stop", uid)
    with pytest.raises(sim.SimulationError, match="PARADO"):
        change()
    stopped = _observe_robot(book, old)
    for invalid in (True, 0, 1, 4, "2"):
        with pytest.raises(sim.SimulationError):
            change(invalid)
    assert sim.run(book.path) == stopped
    updated = change()
    new, = updated["deployments"]
    assert new["state"] == "PARADO" and new["preset_revision"] == 2
    assert new["magic"] == 104 and new["inputs_sha"] != old["inputs_sha"]
    assert new["heartbeat"] is None and not new.get("receipt_id") and not new["control_id"]
    assert sim.run(book.path, updated["events"][-1]["command"]) == updated
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "reserve", uid)
    _robot_step(book, "start", uid)
    with pytest.raises(sim.SimulationError, match="divergente"):
        _observe_robot(book, old)
    _observe_robot(book, new)
    item, = _robot_step(book, "reserve", uid)["intents"]
    assert item["side"] == "venda" and item["inputs_sha"] == new["inputs_sha"]
    assert item["protection"]["stop"] == 105 and item["protection"]["target"] == 95
    assert sim.run(book.path, cut=cut) == live


@pytest.mark.parametrize("constraint", ["conta", "carteira", "volume"])
def test_robot_start_rechecks_manual_load_and_limits_on_receipt(book, constraint):
    robot = _register_sim_robot(book, 121)
    uid = robot["deployment_id"]
    _robot_step(book, "start", uid)
    if constraint == "carteira":
        sim.run(book.path, request(2, "wallet_limit", limit=12))
    if constraint == "volume":
        sim.run(book.path, request(2, "wallet_rules", max_volume=1, require_stop=False))
    count = 5 if constraint == "conta" else 1
    prior = book.step("reserve", volume=count, side="compra")
    with pytest.raises(sim.SimulationError, match="limite|Máximo"):
        _observe_robot(book, robot)
    assert sim.run(book.path) == prior
    assert prior["reserved"] == count * 12 and len(prior["intents"]) == 1
    book.step("cancel")
    assert _observe_robot(book, robot)["deployments"][0]["state"] == "ATIVO"
    _robot_step(book, "stop", uid)
    _observe_robot(book, robot)
    book.uid = str(uuid.uuid4())
    loaded = book.step("reserve", volume=count, side="venda")
    with pytest.raises(sim.SimulationError, match="limite|Máximo"):
        _robot_step(book, "start", uid)
    assert sim.run(book.path) == loaded


def test_resume_uses_its_own_existing_reservation_and_never_releases_it(book):
    robot = _register_sim_robot(book, 121)
    uid = robot["deployment_id"]
    sim.run(book.path, request(1, "wallet_limit", limit=12))
    _start_sim_robot(book, robot)
    _robot_step(book, "reserve", uid)
    _robot_step(book, "pause", uid)
    _observe_robot(book, robot)
    _robot_step(book, "resume", uid)
    restored = _observe_robot(book, robot)
    assert restored["reserved"] == 12 and restored["deployments"][0]["state"] == "ATIVO"
    assert book.step("accept")["reserved"] == 12
    assert book.step("fill", volume=1)["exposure"] == 12


def test_last_simulated_deployment_slot_is_atomic_until_confirmed_stop(book):
    robots = [_register_sim_robot(book, 900+i, scope=sim.PORTFOLIOS[i%2]) for i in range(11)]
    for robot in robots[:9]:
        _start_sim_robot(book, robot)
    first = robots[0]
    uid = first["deployment_id"]
    _robot_step(book, "pause", uid)
    prior = _observe_robot(book, first)

    def start(robot):
        command = request(prior["seq"], "robot.start", deployment_id=robot["deployment_id"])
        try:
            sim.run(book.path, {**command, "scope": robot["scope"]})
            return True
        except sim.SimulationError:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        winners = list(pool.map(start, robots[9:]))
    assert sum(winners) == 1
    denied = robots[9+winners.index(False)]
    late = robots[9+winners.index(True)]
    book.ms += 30000
    with pytest.raises(sim.SimulationError):
        _observe_robot(book, late)

    def retry_start():
        return _robot_step(book, "start", denied["deployment_id"], scope=denied["scope"])

    def assert_full():
        saved = sim.run(book.path)
        with pytest.raises(sim.SimulationError, match="10 de 10"):
            retry_start()
        assert sim.run(book.path) == saved

    assert_full()
    _robot_step(book, "stop", uid)
    assert_full()
    _observe_robot(book, first)
    after = retry_start()
    assert after["deployments"][0]["state"] == "PARADO"
    assert sum(d["state"] != "PARADO" for d in after["deployments"]) == 10
    assert not after["intents"] and not after["deals"] and after["exposure"] == 0


def test_sim_robot_monitor_excludes_manual_risk_and_previous_day(book):
    from mt5_extracao.api.simulation_robots import monitor_rows
    a = _register_sim_robot(book, 101)
    b = _register_sim_robot(book, 102, scope=sim.PORTFOLIOS[1])
    _start_sim_robot(book, a)
    _robot_step(book, "reserve", a["deployment_id"])
    book.step("accept")
    unknown = book.step("lose_ack", volume=1)
    assert monitor_rows(unknown)[a["deployment_id"]]["cash"] is None
    fill = book.step("reconcile")
    snapshot = monitor_rows(fill)[a["deployment_id"]]
    assert (snapshot["cash"], snapshot["open"], snapshot["exposure"]) == (-1, 1, 12)
    book.uid = str(uuid.uuid4())
    mixed = book.step("reserve", side="venda", volume=2)
    rows = monitor_rows(mixed)
    assert mixed["reserved"] == 24 and rows[a["deployment_id"]]["reserved"] == 0
    assert rows[b["deployment_id"]]["cash"] == rows[b["deployment_id"]]["open"] == 0
    book.ms += sim.DAY_MS
    closed = sim.run(book.path, dict(request(mixed["seq"], "mark", price=105), scope=sim.ACCOUNT))
    today = monitor_rows(closed)[a["deployment_id"]]
    assert (today["cash"], today["open"], today["exposure"]) == (4, 0, 0)
    assert closed["realized"] == 3 and closed["reserved"] == 24
    assert sim.run(book.path)["digest"] == closed["digest"]


def test_sim_robot_decision_evidence_never_submits_or_renews_and_only_links_exact_revision(book):
    robot = _register_sim_robot(book, 299)
    uid = robot["deployment_id"]
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "decision", uid, scope=sim.PORTFOLIOS[1])
    idle = _robot_step(book, "decision", uid)
    assert idle["events"][-1]["decision"]["eligible"] is False
    assert idle["reserved"] == 0 and not idle["intents"]
    active = _start_sim_robot(book, robot)
    book.ms += 25000
    result = _robot_step(book, "decision", uid)
    checked = result["events"][-1]
    assert checked["state"] == "AVALIADA" and checked["deal"] is None and checked["intent"] is None
    assert result["deployments"] == active["deployments"]
    assert checked["decision"]["eligible"] is True
    assert checked["decision"]["inputs_sha"] == robot["inputs_sha"]
    assert not result["intents"] and not result["deals"] and result["reserved"] == 0
    assert sim.run(book.path, checked["command"]) == result
    cut = (result["seq"], result["digest"], result["risk_day"])
    book.ms += 5000
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "reserve", uid)
    stale = _robot_step(book, "decision", uid)
    assert stale["events"][-1]["decision"]["state"] == "DESCONHECIDO"
    _observe_robot(book, robot, "heartbeat")
    unrelated = _robot_step(book, "reserve", uid)
    assert not unrelated["intents"][0].get("decision_id")
    assert not _robot_step(book, "decision", uid)["events"][-1]["decision"]["eligible"]
    book.step("cancel")
    book.uid = str(uuid.uuid4())
    current = _robot_step(book, "decision", uid)["events"][-1]
    linked = _robot_step(book, "reserve", uid)["intents"][-1]
    assert linked["decision_id"] == current["command"]["request_id"]
    book.step("accept")
    final = book.step("fill", volume=1)
    assert final["deals"][0]["intent_id"] == linked["intent_id"]
    assert sim.run(book.path, cut=cut) == result
    assert final["exposure"] == 12 and final["reserved"] == 0


@pytest.mark.parametrize("action", ["reserve", "accept", "fill", "lose_ack", "target"])
def test_sim_robot_calendar_closes_new_entry_only_after_midnight(book, action):
    from datetime import datetime, timezone
    # Sexta 11/12, faixa das 22h até as 02h de sábado, relógio do cenário em UTC.
    end = int(datetime(2026, 12, 12, 2, tzinfo=timezone.utc).timestamp()) * 1000
    book.ms = end - 1000
    robot = _register_sim_robot(book, 610, revision=3)
    uid = robot["deployment_id"]
    _start_sim_robot(book, robot)
    assert robot["entry_calendar"]["weekdays"] == [4]
    assert robot["entry_calendar"]["ranges"] == [[1320, 120]]
    if action != "reserve":
        _robot_step(book, "reserve", uid)
    if action not in ("reserve", "accept"):
        book.step("accept")
    if action == "target":
        book.step("fill", volume=1)
    before = sim.run(book.path)
    book.ms = end
    if action == "target":
        settled = book.step("mark", price=105)
        assert settled["balance"] == 10003 and settled["exposure"] == 0
        assert len(settled["deals"]) == 2
    else:
        with pytest.raises(sim.SimulationError, match="janela"):
            if action == "reserve":
                _robot_step(book, "reserve", uid)
            elif action == "accept":
                book.step("accept")
            else:
                book.step(action, volume=1)
        assert sim.run(book.path) == before
        if action != "reserve":
            assert book.step("cancel")["reserved"] == 0
    decision = _robot_step(book, "decision", uid)["events"][-1]["decision"]
    assert not decision["eligible"] and "janela" in " ".join(decision["reasons"])
    assert sim.run(book.path, cut=(before["seq"], before["digest"], before["risk_day"])) == before
    book.ms += 7 * sim.DAY_MS - 4 * 3600000
    _observe_robot(book, robot, "heartbeat")
    book.uid = str(uuid.uuid4())
    assert _robot_step(book, "reserve", uid)["reserved"] == 12


@pytest.mark.parametrize("mode", ["manage", "flatten", "cancel"])
def test_expert_stop_policy_never_spends_manual_or_another_robot_budget(book, mode):
    own = _register_sim_robot(book, 606)
    uid = own["deployment_id"]
    foreign = _register_sim_robot(book, 607)
    for robot in (own, foreign):
        _start_sim_robot(book, robot)
    book.step("reserve", side="venda", volume=1)
    book.step("accept")
    manual = book.step("fill", volume=1)["intents"][0]
    book.uid = str(uuid.uuid4())
    _robot_step(book, "reserve", foreign["deployment_id"])
    other = book.step("accept")["intents"][1]
    book.uid = str(uuid.uuid4())
    _robot_step(book, "reserve", uid)
    book.step("accept")
    if mode != "cancel":
        book.step("fill", volume=1)
    before = book.step("mark", price=102)
    cmd = request(before["seq"], "robot.stop_policy", book.uid, deployment_id=uid,
                  inputs_sha=own["inputs_sha"], policy="manage" if mode == "manage" else "flatten")
    result = sim.run(book.path, cmd)
    assert result == sim.run(book.path, cmd)
    assert sim.run(book.path, cut=(before["seq"], before["digest"], before["risk_day"])) == before
    if mode == "manage":
        assert result["deployments"][0]["state"] == "GERINDO"
        assert result["exposure"] == 24 and result["reserved"] == 12
        with pytest.raises(sim.SimulationError):
            _observe_robot(book, own)
        with pytest.raises(sim.SimulationError):
            _robot_step(book, "resume", uid)
        book.ms += 31000
        result = book.step("mark", price=105)
        assert result["performance"]["summary"]["net"] == 3
    else:
        effects = [e for e in result["events"] if e.get("parent_request") == cmd["request_id"]]
        assert len(effects) == 1
        assert effects[0]["command"]["action"] == ("exit" if mode == "flatten" else "cancel")
        if mode == "flatten":
            assert effects[0]["deal"]["price"] == 102
            assert result["performance"]["summary"]["net"] == 0
    assert result["deployments"][0]["state"] == "PARANDO"
    assert result["exposure"] == 12 and result["reserved"] == 12
    assert result["intents"][0]["intent_id"] == manual["intent_id"] and result["intents"][0]["open"] == 1
    assert result["intents"][1]["intent_id"] == other["intent_id"] and result["intents"][1]["pending"] == 1
    assert _observe_robot(book, own)["deployments"][0]["state"] == "PARADO"


def test_expert_policy_rejects_stale_identity_and_rolls_back_effects(book, monkeypatch):
    own = _register_sim_robot(book, 606)
    uid = own["deployment_id"]
    _start_sim_robot(book, own)
    _robot_step(book, "reserve", uid)
    before = book.step("accept")
    cmd = request(before["seq"], "robot.stop_policy", book.uid, deployment_id=uid,
                  inputs_sha=own["inputs_sha"], policy="flatten")
    for bad in (dict(intent_id=str(uuid.uuid4())), dict(inputs_sha="a"*64), dict(policy="orphan"),
                dict(scope=sim.PORTFOLIOS[1]), dict(deployment_id=str(uuid.uuid4())), dict(expected_seq=0)):
        with pytest.raises(sim.SimulationError):
            sim.run(book.path, {**cmd, **bad})
        assert sim.run(book.path) == before
    real = sim._append

    def interrupt(db, events, command, now, **kw):
        real(db, events, command, now, **kw)
        if kw.get("parent") == cmd["request_id"]:
            raise RuntimeError("falha após o efeito")

    with monkeypatch.context() as error:
        error.setattr(sim, "_append", interrupt)
        with pytest.raises(RuntimeError, match="após o efeito"):
            sim.run(book.path, cmd)
    assert sim.run(book.path) == before
    uncertain = book.step("lose_ack", volume=1)
    with pytest.raises(sim.SimulationError):
        sim.run(book.path, {**cmd, "expected_seq": uncertain["seq"]})
    assert sim.run(book.path) == uncertain


def test_sim_pause_batch_freezes_both_wallets_and_waits_for_each_receipt(book, monkeypatch):
    a = _register_sim_robot(book, 601)
    b = _register_sim_robot(book, 602, scope=sim.PORTFOLIOS[1])
    stopped = _register_sim_robot(book, 603)
    for robot in (a, b):
        _start_sim_robot(book, robot)
    before = book.step("reserve", volume=1, side="venda")
    evidence = [{k: r[k] for k in ("deployment_id", "scope", "inputs_sha")} for r in (a, b)]
    batch = {**request(before["seq"], "robot.pause_batch", targets=evidence), "scope": sim.ACCOUNT}
    for bad in ([], None, evidence[:1], evidence * 2, [evidence[0], dict(evidence[1], scope=sim.SCOPE)],
                [evidence[0], dict(evidence[1], inputs_sha="a"*64)], [evidence[0], None]):
        with pytest.raises(sim.SimulationError):
            sim.run(book.path, dict(batch, targets=bad))
        assert sim.run(book.path) == before
    original = sim._append

    def fault(db, events, command, now, **kwargs):
        original(db, events, command, now, **kwargs)
        if command.get("deployment_id") == b["deployment_id"]:
            raise RuntimeError("falha no segundo pedido")

    with monkeypatch.context() as error:
        error.setattr(sim, "_append", fault)
        with pytest.raises(RuntimeError, match="segundo pedido"):
            sim.run(book.path, batch)
    assert sim.run(book.path) == before
    result = sim.run(book.path, batch)
    assert sim.run(book.path, batch) == result
    assert result["reserved"] == 12 and not result["deals"]
    assert result["events"][-1]["affected"] == 2
    assert result["events"][-1]["state"] == "PAUSAS_SOLICITADAS"
    children = [e for e in result["events"] if e.get("parent_request") == batch["request_id"]]
    assert [e["command"]["deployment_id"] for e in children] == [a["deployment_id"], b["deployment_id"]]
    assert len(set(e["command"]["request_id"] for e in children)) == 2
    assert [r["state"] for r in result["deployments"]] == ["PAUSANDO", "PAUSANDO", "PARADO"]
    half = _observe_robot(book, b)
    assert [r["state"] for r in half["deployments"]] == ["PAUSANDO", "PAUSADO", "PARADO"]
    final = _observe_robot(book, a)
    assert final["deployments"][-1] == stopped
    assert final["intents"] == before["intents"]
    assert sim.run(book.path, cut=(result["seq"], result["digest"], result["risk_day"])) == result
    with pytest.raises(sim.SimulationError):
        sim.run(book.path, dict(batch, request_id=str(uuid.uuid4())))


def _reserved_start(robot, seq, intent):
    return dict(request(seq, "robot.start_reserved", intent, deployment_id=robot["deployment_id"],
                        inputs_sha=robot["inputs_sha"], fingerprint=robot["fingerprint"]), scope=robot["scope"])


def test_start_with_budget_and_manual_compete_for_last_slot_across_wallets(book):
    robot = _register_sim_robot(book, 821, scope=sim.PORTFOLIOS[1])
    state = book.step("reserve", side="compra", volume=4)
    seq = state["seq"]
    start = _reserved_start(robot, seq, str(uuid.uuid4()))
    manual = request(seq, "reserve", str(uuid.uuid4()), side="venda", volume=1)
    barrier = threading.Barrier(2)

    def send(command):
        barrier.wait()
        try:
            return sim.run(book.path, command)
        except sim.SimulationError as error:
            assert "mudou" in str(error)
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = list(pool.map(send, (start, manual)))
    assert attempts.count(None) == 1
    winner = sim.run(book.path)
    assert winner["reserved"] == 60 and len(winner["intents"]) == 2
    assert winner["seq"] == seq + 1 and not winner["deals"]
    losing = (start, manual)[attempts.index(None)]
    with pytest.raises(sim.SimulationError, match="limite"):
        sim.run(book.path, dict(losing, expected_seq=winner["seq"]))
    assert sim.run(book.path) == winner


def test_start_with_budget_requires_receipt_and_explicit_acceptance_after_restart(book):
    robot = _register_sim_robot(book, 822, revision=2)
    before = sim.run(book.path)
    start = _reserved_start(robot, before["seq"], book.uid)
    for field in ("inputs_sha", "fingerprint", "scope"):
        with pytest.raises(sim.SimulationError):
            sim.run(book.path, {**start, field: sim.PORTFOLIOS[1]})
        assert sim.run(book.path) == before
    opened = sim.run(book.path, start)
    assert opened == sim.run(book.path, start)
    assert opened["reserved"] == 12 and opened["exposure"] == 0
    assert opened["deployments"][0]["state"] == "INICIANDO"
    assert opened["intents"][0]["side"] == "venda" and opened["intents"][0]["magic"] == 822
    with pytest.raises(sim.SimulationError):
        book.step("accept")
    with pytest.raises(sim.SimulationError):
        _observe_robot(book, robot, inputs_sha="0"*64)
    assert sim.run(book.path) == opened
    ready = _observe_robot(book, robot)
    assert ready["reserved"] == 12 and not ready["deals"]
    book.step("accept")
    lost = book.step("lose_ack", volume=1)
    assert not lost["reconciled"] and lost["reserved"] == 12
    recovered = book.step("reconcile")
    assert recovered["exposure"] == 12 and recovered["reserved"] == 0
    result = book.step("mark", price=95)
    assert result["realized"] == 3 and len(result["deals"]) == 2
    assert sim.run(book.path, cut=(opened["seq"], opened["digest"], opened["risk_day"])) == opened


def test_start_with_budget_denied_leaves_neither_request_nor_reservation(book):
    robot = _register_sim_robot(book, 823)
    state = book.step("reserve", side="venda", volume=5)
    start = _reserved_start(robot, state["seq"], str(uuid.uuid4()))
    with pytest.raises(sim.SimulationError, match="limite"):
        sim.run(book.path, start)
    assert sim.run(book.path) == state
    empty = book.step("cancel")
    sim.run(book.path, dict(start, expected_seq=empty["seq"]))
    book.ms += 5000
    _observe_robot(book, robot)
    book.uid = start["intent_id"]
    expired = book.step("accept")
    assert expired["intents"][-1]["state"] == "EXPIRADA"
    assert expired["reserved"] == 0 and not expired["deals"]


def test_synthetic_host_restart_needs_exact_inventory_and_fresh_receipts(book):
    a = _register_sim_robot(book, 451)
    b = _register_sim_robot(book, 452, scope=sim.PORTFOLIOS[1])
    idle = _register_sim_robot(book, 453)
    for r in a, b:
        _start_sim_robot(book, r)
    _robot_step(book, "reserve", a["deployment_id"])
    book.step("accept")
    book.step("fill", volume=1)
    _robot_step(book, "pause", a["deployment_id"])
    _observe_robot(book, a)
    book.uid = str(uuid.uuid4())
    before = book.step("reserve", side="venda", volume=2)
    targets = [{k: r[k] for k in ("deployment_id", "scope", "inputs_sha", "state")}
               for r in before["deployments"][:2]]
    restart = dict(request(before["seq"], "robot.restart", targets=targets), scope=sim.ACCOUNT)
    for bad in ([], targets[:1], targets[::-1], targets+targets, [targets[0], dict(targets[1], state="PAUSADO")]):
        with pytest.raises(sim.SimulationError):
            sim.run(book.path, dict(restart, targets=bad))
    assert sim.run(book.path) == before
    held = sim.run(book.path, restart)
    assert held == sim.run(book.path, restart)
    assert [r["state"] for r in held["deployments"]] == ["RECONCILIANDO", "RECONCILIANDO", "PARADO"]
    assert held["deployments"][2] == idle
    assert held["intents"] == before["intents"]
    assert held["reserved"] == 24 and held["exposure"] == 12
    with pytest.raises(sim.SimulationError):
        _observe_robot(book, b, "heartbeat")
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "reserve", b["deployment_id"], scope=b["scope"])
    position, manual = held["intents"]
    proof = [{k: position[k] for k in ("intent_id", "position_id", "magic", "open", "pending", "inputs_sha")}]
    for invalid in ([], proof*2, [dict(proof[0], magic=452)], [dict(proof[0], open=True)],
                    [dict(proof[0], intent_id=manual["intent_id"])], [dict(proof[0], open=0)]):
        with pytest.raises(sim.SimulationError):
            _observe_robot(book, a, "restore", inventory=invalid)
        assert sim.run(book.path) == held
    with pytest.raises(sim.SimulationError):
        _observe_robot(book, a, "restore", inventory=proof, control_id=before["deployments"][0]["control_id"])
    recovered = _observe_robot(book, a, "restore", inventory=proof)
    assert recovered["deployments"][0]["state"] == "PAUSADO"
    receipt = recovered["events"][-1]["command"]
    assert sim.run(book.path, receipt) == recovered
    with pytest.raises(sim.SimulationError, match="reutilizado"):
        sim.run(book.path, dict(receipt, inventory=[dict(proof[0], open=True)]))
    with pytest.raises(sim.SimulationError):
        _observe_robot(book, a, "restore", inventory=proof)
    ready = _observe_robot(book, b, "restore", inventory=[])
    assert ready["deployments"][1]["state"] == "ATIVO"
    assert ready["intents"] == before["intents"] and ready["deals"] == before["deals"]
    closed = sim.run(book.path, dict(request(ready["seq"], "mark", price=105), scope=sim.ACCOUNT))
    assert closed["reserved"] == 24 and closed["exposure"] == 0 and closed["balance"] == 10003
    assert sim.run(book.path, cut=(held["seq"], held["digest"], held["risk_day"])) == held


def _restart_for_qa(book):
    prior = sim.run(book.path)
    targets = [{k: r[k] for k in ("deployment_id", "scope", "inputs_sha", "state")}
               for r in prior["deployments"] if r["state"] != "PARADO"]
    command = dict(request(prior["seq"], "robot.restart", targets=targets), scope=prior["scope"])
    return sim.run(book.path, command)


def test_host_recovery_gates_account_until_every_owner_is_known(book):
    first = _register_sim_robot(book, 621)
    second = _register_sim_robot(book, 622, scope=sim.PORTFOLIOS[1])
    for robot in first, second:
        _start_sim_robot(book, robot)
    book.step("reserve", side="compra", volume=1)
    book.step("accept")
    _restart_for_qa(book)
    half = _observe_robot(book, first, "restore", inventory=[])
    assert not any(p["allowed"] for p in half["previews"])
    for command in (request(half["seq"], "reserve", str(uuid.uuid4()), side="compra", volume=1),
                    request(half["seq"], "fill", book.uid, volume=1),
                    request(half["seq"], "amend", book.uid, volume=2),
                    request(half["seq"], "robot.reserve", str(uuid.uuid4()), deployment_id=first["deployment_id"])):
        with pytest.raises(sim.SimulationError, match="posse"):
            sim.run(book.path, command)
    assert sim.run(book.path) == half
    assert not _robot_step(book, "decision", first["deployment_id"])["events"][-1]["decision"]["eligible"]
    assert book.step("cancel")["reserved"] == 0
    final = _observe_robot(book, second, "restore", inventory=[])
    assert final["previews"][0]["allowed"] and final["reserved"] == 0
    assert sim.run(book.path, cut=(half["seq"], half["digest"], half["risk_day"])) == half


def test_emergency_halt_never_clears_missing_host_proof(book):
    robot = _register_sim_robot(book, 623)
    _start_sim_robot(book, robot)
    _restart_for_qa(book)
    stopped = book.step("halt")
    assert stopped["halted"] and stopped["deployments"][0]["state"] == "RECONCILIANDO"
    book.step("resume")
    with pytest.raises(sim.SimulationError, match="posse"):
        book.step("reserve", side="venda", volume=1)
    restored = _observe_robot(book, robot, "restore", inventory=[])
    assert restored["deployments"][0]["state"] == "PAUSADO"
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "reserve", robot["deployment_id"])


def test_recovery_without_headroom_stays_paused_and_cannot_replay_implicit_entry(book):
    robot = _register_sim_robot(book, 624)
    _start_sim_robot(book, robot)
    book.step("reserve", side="compra", volume=5)
    _restart_for_qa(book)
    proof = _observe_robot(book, robot, "restore", inventory=[])
    assert proof["reserved"] == 60 and proof["exposure"] == 0
    assert proof["deployments"][0]["state"] == "PAUSADO"
    assert "limite" in proof["deployments"][0]["restore_reason"]
    assert not proof["deals"]
    with pytest.raises(sim.SimulationError):
        _robot_step(book, "resume", robot["deployment_id"])
    book.step("cancel")
    _robot_step(book, "resume", robot["deployment_id"])
    ready = _observe_robot(book, robot)
    assert ready["deployments"][0]["state"] == "ATIVO"
    assert "restore_reason" not in ready["deployments"][0]
