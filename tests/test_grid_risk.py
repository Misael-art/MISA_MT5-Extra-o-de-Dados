import json

import pytest

from mt5_extracao import b3_public, cli, sdk
from mt5_extracao.analytics import datasets, instruments
from mt5_extracao.database_manager import DatabaseManager
from tests.test_backtester import bars


SYMBOL = "WINZ26"
CUTOFF = "2026-10-26T10:01:00Z"
PLAN = {"version": 1, "mode": "fixed_adverse", "side": "long", "anchor_ticks": 20000, "stop_ticks": 19940,
        "spacing": 10, "volumes": [1] * 6, "currency": "BRL", "risk_cap_cash": 210,
        "round_trip_cost_per_lot": 0, "adverse_stop_ticks": 0}


@pytest.fixture
def frozen_grid(tmp_path):
    path = tmp_path / "grid.sqlite"
    db = DatabaseManager(db_path=str(path), broker_utc_offset=0)
    data = bars([[100000, 100010, 99990, 100005]], start="2026-10-26 10:00", freq="min")
    assert db.save_ohlcv_data(SYMBOL, "1 minuto", data.assign(tick_volume=1, real_volume=1))
    spec = b3_public.spec_for(SYMBOL)
    rev = instruments.record(db, SYMBOL, "specification", spec, source="fixture",
                             known_at="2026-10-01T00:00:00Z", valid_from="2026-10-01T00:00:00Z")
    instruments.record(db, SYMBOL, "specification", {**spec, "tick_value": 2}, source="fixture",
                       known_at="2026-10-27T00:00:00Z", valid_from="2026-10-02T00:00:00Z")
    manifest = datasets.capture(db, SYMBOL, "M1").manifest_id
    try:
        yield db, path, manifest, rev
    finally:
        db.close()


def test_win_grid_reconciles_six_levels_and_further_adverse_mark(frozen_grid, tmp_path, capsys):
    db, path, manifest, revision = frozen_grid
    intent = tmp_path / "plan.json"
    intent.write_text(json.dumps(PLAN), encoding="utf-8")
    (tmp_path / "manifest.txt").write_text(manifest, encoding="utf-8")
    assert cli.main(["--db", str(path), "--json", "analytics", "grid-risk", "--manifest", manifest,
                     "--file", str(intent), "--as-of", CUTOFF]) == 0
    grid = json.loads(capsys.readouterr().out)["data"]["grid_risk"]
    assert grid["specification_revision"] == revision
    assert grid["spacing_ticks"] == 10 and grid["tick_size"] == 5
    assert [row["price_ticks"] for row in grid["levels"]] == [20000, 19990, 19980, 19970, 19960, 19950]
    assert grid["levels"][-1]["gross_mark_at_level_cash"] == -150
    assert grid["loss_at_stop_cash"] == 210 and grid["total_volume"] == 6
    assert grid["margin_status"] == grid["execution_status"] == "unassessed"
    assert grid["risk_status"] == "within_modeled_cap"
    stressed = sdk.grid_risk(db, manifest, {**PLAN, "adverse_stop_ticks": 3, "round_trip_cost_per_lot": 2},
                             as_of=CUTOFF)
    assert stressed["loss_at_stress_cash"] == 240
    assert stressed["stress_stop_ticks"] == 19937
    assert stressed["risk_status"] == "exceeds_modeled_cap"


def _pair(legacy, control_volume, margin):
    common = {key: value for key, value in legacy.items() if key not in ("version", "mode", "spacing", "volumes")}
    return dict(version=2, common=common, control_volume=control_volume,
                variant={key: legacy[key] for key in ("mode", "spacing", "volumes")}, margin=margin)


def test_win_pair_reports_risk_delta_and_peak_open_plus_pending_margin(frozen_grid, tmp_path, capsys):
    db, path, manifest, revision = frozen_grid
    margin = dict(evidence_id="QA-WIN", account_mode="exchange", currency="BRL",
                  cap_cash=300, open_per_lot_cash=50, pending_per_lot_cash=60)
    plan = _pair(PLAN, 3, margin)
    intent = tmp_path / "pair.json"
    intent.write_text(json.dumps(plan), encoding="utf-8")
    assert cli.main(["--db", str(path), "--json", "analytics", "grid-risk", "--manifest", manifest,
                     "--file", str(intent), "--as-of", CUTOFF]) == 0
    pair = json.loads(capsys.readouterr().out)["data"]["grid_risk"]
    assert pair["specification_revision"] == revision and pair["margin"]["account_mode"] == "exchange"
    control, variant = pair["arms"]["control"], pair["arms"]["variant"]
    assert control["risk_headroom_cash"] == 30 and variant["risk_headroom_cash"] == 0
    assert control["peak_margin_cash"] == 150 and variant["peak_margin_cash"] == 350
    assert variant["states"][0] == dict(level=0, open_volume=1, pending_volume=5,
                                        open_margin_cash=50, pending_margin_cash=300, total_margin_cash=350)
    assert variant["states"][-1]["pending_volume"] == 0
    assert variant["margin_status"] == "exceeds_modeled_cap" and pair["execution_status"] == "unassessed"
    assert pair["delta"]["peak_margin_cash"] == 200 and pair["delta"]["loss_at_stress_cash"] == 30
    with pytest.raises(ValueError, match="moeda da margem"):
        sdk.grid_risk(db, manifest, dict(plan, margin=dict(margin, currency="USD")), as_of=CUTOFF)


def test_pair_preserves_fractional_forex_volume_and_absent_margin(frozen_grid):
    db, _, _, _ = frozen_grid
    symbol = "EURUSD"
    spec = dict(b3_public.spec_for(SYMBOL), digits=5, point=.00001, tick_size=.00001, tick_value=1.0,
                currency_profit="USD", volume_min=.01, volume_step=.01, volume_max=10, contract_size=100_000)
    market = bars([[1.1, 1.101, 1.099, 1.1001]], start="2026-10-26 10:00", freq="min")
    assert db.save_ohlcv_data(symbol, "1 minuto", market.assign(tick_volume=1, real_volume=1))
    instruments.record(db, symbol, "specification", spec, source="fixture", known_at="2026-10-01T00:00:00Z",
                       valid_from="2026-10-01T00:00:00Z")
    manifest = datasets.capture(db, symbol, "M1").manifest_id
    plan = _pair(dict(PLAN, anchor_ticks=110000, stop_ticks=110090, spacing=25, volumes=[.1, .25],
                      side="short", currency="USD", risk_cap_cash=30, round_trip_cost_per_lot=2,
                      adverse_stop_ticks=4), .25, None)
    pair = sdk.grid_risk(db, manifest, plan, as_of=CUTOFF)
    assert pair["currency"] == "USD" and pair["margin"] is None
    assert pair["arms"]["control"]["loss_at_stress_cash"] == pytest.approx(24)
    assert pair["arms"]["variant"]["loss_at_stress_cash"] == pytest.approx(27.35)
    assert pair["arms"]["variant"]["margin_status"] == "unassessed" and pair["delta"]["peak_margin_cash"] is None
    with pytest.raises(ValueError, match="passo"):
        sdk.grid_risk(db, manifest, dict(plan, variant=dict(plan["variant"], volumes=[.101, .25])), as_of=CUTOFF)


@pytest.mark.parametrize(("mode", "spacing", "lots", "entries", "intents"), [
    ("direct", 0, [1], [20000], ["entry"]),
    ("fixed_adverse", 5, [1, 2], [20000, 20005], ["entry", "limit_entry"]),
    ("atr_adverse", {"atr_in_ticks": 3.5, "multiplier": 1.25}, [1, 2], [20000, 20005], ["entry", "limit_entry"]),
    ("directional", 5, [1, 2], [20000, 19995], ["entry", "stop_entry"]),
])
def test_grid_projects_short_mirrors_and_declared_lot_vectors(frozen_grid, mode, spacing, lots, entries, intents):
    db, _, manifest, _ = frozen_grid
    plan = {**PLAN, "mode": mode, "spacing": spacing, "volumes": lots, "side": "short", "stop_ticks": 20015}
    result = sdk.grid_risk(db, manifest, plan, as_of=CUTOFF)
    assert [row["price_ticks"] for row in result["levels"]] == entries
    assert [row["intent"] for row in result["levels"]] == intents
    assert result["loss_at_stop_cash"] == sum((20015 - price) * lot for price, lot in zip(entries, lots))


@pytest.mark.parametrize(("overrides", "message"), [
    ({"currency": "USD"}, "moeda"),
    ({"stop_ticks": 19950}, "Nível 5"),
    ({"volumes": [1, 1.5]}, "passo"),
    ({"adverse_stop_ticks": True}, "inteiro"),
    ({"partial": True}, "desconhecidos"),
])
def test_grid_rejects_unusable_plan(frozen_grid, overrides, message):
    db, _, manifest, _ = frozen_grid
    with pytest.raises(ValueError, match=message):
        sdk.grid_risk(db, manifest, {**PLAN, **overrides}, as_of=CUTOFF)
