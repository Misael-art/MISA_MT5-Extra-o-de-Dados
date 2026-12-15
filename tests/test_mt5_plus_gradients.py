"""Preços sintéticos. Nenhum teste dispara um passe histórico ou conecta ao MT5."""
import base64
import io
import zipfile

import pytest

from mt5_extracao.api import simulation as sim
from mt5_extracao.api.market_simulation import market_session
from tests.test_mt5_plus_chart_trading import _replay_context, place


@pytest.mark.parametrize("mode", ["gradiente_direcional", "gradiente_vetor", "gradiente_reancorado"])
def test_grid_reacts_once_and_recovers(tmp_path, mode):
    ctx = _replay_context(tmp_path)
    base = dict(source="base", symbol="EURUSD", timeframe="M1")
    snap = market_session(ctx, dict(base, op="sync"))
    base["book"] = snap["book"]
    sale = mode != "gradiente_vetor"
    order = place(tmp_path / "blank.ini", side="venda" if sale else "compra", price=10900,
                  stop=10908 if sale else 10892, target=10890 if sale else 10910, expected_seq=snap["seq"])
    grid = dict(mode=mode, levels=2, distance=1 if mode == "gradiente_reancorado" else 2)
    if not sale:
        for volumes in ([1, 2], [1, 4, 1], [2, 1, 1], [1, 1.5, 1], [True, 2, 1]):
            with pytest.raises(sim.SimulationError):
                market_session(ctx, dict(base, op="confirm", command=order, grid=dict(grid, volumes=volumes)))
        grid["volumes"] = [1, 2, 1]
    cmd = dict(base, op="confirm", command=order, grid=grid)
    market_session(ctx, dict(cmd, op="preview"))
    assert not market_session(ctx, dict(base, op="sync"))["intents"]
    armed = market_session(ctx, cmd)
    assert market_session(ctx, cmd)["seq"] == armed["seq"]
    nxt = dict(base, op="next", seq=armed["seq"])
    state = market_session(ctx, nxt)
    with pytest.raises(sim.SimulationError):
        market_session(ctx, nxt)
    assert market_session(ctx, dict(base, op="sync")) == state
    legs = state["intents"]
    if not sale:
        assert [i["open"] for i in legs] == [1, 2, 0]
        assert {i["protection"]["target"] for i in legs} == {10909}
    elif mode == "gradiente_direcional":
        assert [i["open"] for i in legs] == [1, 1, 0]
        assert {i["protection"]["stop"] for i in legs} == {10900}
    else:
        assert [i["chart"]["level"] for i in legs] == [10900, 10900, 10902]
    for _ in range(2):
        state = market_session(ctx, dict(nxt, seq=state["seq"]))
    assert state["reserved_plan"] == 0 and all(not i["pending"] and not i["open"] for i in state["intents"])


def tape(ticker="PETR4", prices=(4100, 4095, 4095, 4100, 4100)):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        header = "DataReferencia;CodigoInstrumento;AcaoAtualizacao;PrecoNegocio;QuantidadeNegociada;HoraFechamento;CodigoIdentificadorNegocio;TipoSessaoPregao;DataNegocio"
        rows = [f"2025-01-02;{ticker};0;{p//100},{p%100:02}0;100;100000{i:03};{10+i};1;2025-01-02"
                for i, p in enumerate(prices)]
        archive.writestr("negocios.txt", "\n".join([header] + rows))
    return base64.b64encode(buf.getvalue()).decode()


def test_cash_partial_and_reconcile(tmp_path):
    from mt5_extracao.api.harmonic_replay import replay
    path = tmp_path / "config.ini"
    for bad in (tape("WINZ26"), "x", tape(prices=(4100, 0))):
        with pytest.raises(sim.SimulationError):
            replay(path, dict(op="load", archive=bad, start=1))
    state = replay(path, dict(op="load", archive=tape(), start=1))
    run = state["run"]
    arm = dict(run=run, op="arm", seq=0, low=4095, levels=1, cash=900000, fee=50, sell=100)
    with pytest.raises(sim.SimulationError):
        replay(path, dict(arm, cash=10000))
    state = replay(path, arm)
    with pytest.raises(sim.SimulationError):
        replay(path, arm)
    for shares in (100, 200, 100, 0):
        state = replay(path, dict(op="next", run=run, seq=state["seq"], count=100))
        assert state["shares"] == shares
        assert state["equity"] == state["cash"] + shares * state["price"]
        assert state["cash"] >= 0 and replay(path, dict(op="read", run=run)) == state
    assert state["equity"] == 900800 and len(state["fills"]) == 4


def test_conditional_replacement_is_reserved_once(tmp_path):
    ctx = _replay_context(tmp_path)
    base = dict(source="base", symbol="EURUSD", timeframe="M1")
    snap = market_session(ctx, dict(base, op="sync"))
    base["book"] = snap["book"]
    order = place(tmp_path / "blank.ini", side="venda", price=10900, stop=10905, target=10890,
                  expected_seq=snap["seq"])
    grid = dict(mode="gradiente_reposicao", levels=2, distance=2)
    cmd = dict(base, op="confirm", command=order, grid=grid)
    with pytest.raises(sim.SimulationError):
        market_session(ctx, dict(cmd, command=dict(order, stop=10910)))
    state = market_session(ctx, cmd)
    assert state["reserved_plan"] == 43
    assert [i["pending"] for i in state["intents"]] == [0, 1, 1, 1, 1]
    assert len(state["deals"]) == 1
    for expected in (2, 3, 0):
        state = market_session(ctx, dict(base, op="next", seq=state["seq"]))
        assert sum(i["open"] for i in state["intents"]) == expected
        assert market_session(ctx, dict(base, op="sync")) == state
    assert state["reserved_plan"] == 0 and len(state["deals"]) == 6


def test_harmonic_floor_retention_liquidity_and_manual_flatten(tmp_path):
    from mt5_extracao.api.harmonic_replay import replay
    path = tmp_path / "config.ini"
    state = replay(path, dict(op="load", archive=tape(prices=(4100, 4080, 4080, 4105, 4090)), start=1))
    run = state["run"]
    state = replay(path, dict(op="arm", run=run, seq=0, low=4095, levels=1, cash=900000, fee=50, sell=50))
    for volume in (100, 200, 100):
        state = replay(path, dict(op="next", run=run, seq=state["seq"], count=1))
        assert state["shares"] == volume
    assert state["fills"][-1]["side"] == "Venda"
    state = replay(path, dict(op="liquidate", run=run, seq=state["seq"]))
    assert state["shares"] == 100
    state = replay(path, dict(op="next", run=run, seq=state["seq"], count=1))
    assert state["shares"] == 0 and state["cash"] == 903300
    with pytest.raises(sim.SimulationError):
        replay(path, dict(op="next", run=run, seq=state["seq"], count=1))


def test_concurrent_advance_has_one_winner(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from mt5_extracao.api.harmonic_replay import replay
    path = tmp_path / "config.ini"
    run = replay(path, dict(op="load", archive=tape(), start=1))["run"]
    replay(path, dict(op="arm", run=run, seq=0, low=4095, levels=1, cash=900000, fee=50, sell=100))

    def advance(_):
        try:
            replay(path, dict(op="next", run=run, seq=1, count=1))
            return True
        except sim.SimulationError:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sum(pool.map(advance, range(2))) == 1
    assert len(replay(path, dict(op="read", run=run))["fills"]) == 1
