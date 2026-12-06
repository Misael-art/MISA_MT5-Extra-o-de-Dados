"""PREP-INS-01, PREP-AGN-01 e PREP-ULT-01 sem MT5 real."""
import json
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import inspect

from mt5_extracao import data_quality, instrument_dossier, timeframes
from mt5_extracao.database_manager import DatabaseManager
from mt5_extracao.historical_extractor import HistoricalExtractor
from mt5_extracao.laboratory import ultra_catalog, ultra_evidence
from mt5_extracao.market_data_analyzer import MarketDataAnalyzer
from mt5_extracao.presets import NATIVE_PRESET_KEYS, preset_catalog_keys
from mt5_extracao.robots import agent_profile, battery, campaign_matrix, catalog, contract, operational_methods, scaffold
from mt5_extracao.strategies import asset_screener, research, specs
from mt5_extracao.ui.robot_controls import CardControls
from tests.test_robots_contract import MANIFEST, make_robot

PROFILE = {"engine": "motor_futuro", "entries": ["market_next_open"], "exits": [],
           "filters": ["entry_calendar"], "adapter": "adaptador_teste"}
SPEC = {"point": 0.01, "digits": 2, "tick_size": 0.01, "tick_value": 1, "volume_min": 1,
        "volume_step": 1, "volume_max": 100, "contract_size": 1, "currency_profit": "BRL", "spread": 1}


def _bars(times):
    n = len(times)
    return pd.DataFrame({"time": pd.to_datetime(times), "open": [10.0] * n, "high": [11.0] * n,
                         "low": [9.0] * n, "close": [10.5] * n, "tick_volume": [5] * n})


@pytest.fixture
def db(tmp_path):
    return DatabaseManager(db_path=str(tmp_path / "prep.db"))


def test_symbol_session_overrides_the_app_fallback_and_old_spec_still_loads(db):
    instrument_dossier.save(db, "COM", session_start="08:00", session_end="17:00",
                            filling_mode="FOK", margin_initial=1.5, currency_base="EUR",
                            currency_margin="USD", trade_mode="FULL")
    assert instrument_dossier.session_window(db, "COM", ("09:00", "18:30")) == ("08:00", "17:00")
    assert instrument_dossier.session_window(db, "SEM", ("09:00", "18:30")) == ("09:00", "18:30")
    db.save_symbol_spec("ANTIGO", SPEC)
    loaded = instrument_dossier.load(db, "ANTIGO")
    assert loaded["point"] == 0.01 and loaded["currency_profit"] == "BRL"
    assert (loaded["session_start"], loaded["session_end"]) == ("09:00", "18:30")
    assert "filling_mode" not in loaded
    own = instrument_dossier.load(db, "COM")
    assert own["filling_mode"] == "FOK" and own["currency_base"] == "EUR"
    assert own["session_start"] == "08:00"
    times = ["2024-01-02 08:00", "2024-01-02 08:05"]
    outside = data_quality.check_quality(_bars(times), bar_minutes=1, session_start="09:00", session_end="18:30")
    inside = data_quality.check_quality(_bars(times), bar_minutes=1, session_start="08:00", session_end="18:30")
    assert outside["gaps"]["count"] == 0 and inside["gaps"]["count"] == 1
    extractor = HistoricalExtractor(None, db, None, session=("09:00", "18:30"))
    assert extractor.session_for("COM") == ("08:00", "17:00")
    assert extractor.session_for("SEM") == ("09:00", "18:30")


def test_new_alias_is_used_before_the_hardcoded_symbols(db, connector):
    instrument_dossier.remember_alias(db, "meucontin", "MEU$N")
    instrument_dossier.remember_alias(db, "x", "GENERICO")
    instrument_dossier.remember_alias(db, "x", "ESPECIFICO", server="Fake-Demo")
    instrument_dossier.bind(connector, db)
    assert connector.auto_correct_symbol("meucontin") == "MEU$N"
    assert connector.auto_correct_symbol("x") == "ESPECIFICO"
    assert connector.auto_correct_symbol("DOL$N") == "DOL$N"
    assert instrument_dossier.canonical(db, "desconhecido") is None


def test_readonly_database_does_not_create_dossier_tables(tmp_path):
    path = tmp_path / "antiga.db"
    DatabaseManager(db_path=str(path)).close()
    readonly = DatabaseManager(db_path=str(path), read_only=True)
    assert instrument_dossier.session_window(readonly, "QQ") == instrument_dossier.FALLBACK_SESSION
    with pytest.raises(ValueError, match="somente leitura"):
        instrument_dossier.remember_alias(readonly, "A", "B")
    assert not inspect(readonly.engine).has_table("_instrument_dossier")
    assert not inspect(readonly.engine).has_table("_symbol_aliases")


def test_expiration_and_rollover_are_instrument_facts_not_the_analyzer(db):
    known, valid = "2026-01-01T00:00:00+00:00", "2026-06-15T21:00:00+00:00"
    instrument_dossier.record_expiration(db, "MEU$N", "MEU$N", source="boletim", known_at=known, valid_from=valid)
    instrument_dossier.record_rollover(db, "MEU$N", "MEU$N", "MEU$M", source="boletim",
                                      known_at=known, valid_from=valid)
    fact = instrument_dossier.expiration(db, "MEU$N", "MEU$N", known_at="2026-02-01T00:00:00+00:00")
    assert fact is not None and json.loads(fact["payload_json"])["contract"] == "MEU$N"
    assert len(instrument_dossier.rollovers(db, "MEU$N")) == 1
    analyzer = MarketDataAnalyzer()
    assert analyzer.futures_expirations == {}
    assert analyzer.days_to_expiration("WIN$N", pd.Timestamp("2025-04-01")) is None
    assert analyzer.days_to_expiration("MEU$N", pd.Timestamp("2026-06-01")) is None


def test_calibrated_spread_hour_follows_the_declared_broker_clock(tmp_path):
    ticks = pd.DataFrame({"time_msc": [12 * 3_600_000], "bid": [1.0], "ask": [1.1]})
    clock = {"time_basis": "broker", "offset_state": "declared", "broker_utc_offset": -3}
    shifted = specs.spread_profile(ticks, 0.1, clock=clock)
    assert shifted["time_basis"] == "broker" and shifted["hours"][9] == 1.0 and shifted["hours"][12] is None
    plain = specs.spread_profile(ticks, 0.1)
    assert plain["time_basis"] == "UTC" and plain["hours"][12] == 1.0
    unknown = {"time_basis": "broker", "offset_state": "unknown", "broker_utc_offset": None}
    assert specs.spread_profile(ticks, 0.1, clock=unknown)["time_basis"] == "UTC"
    db = DatabaseManager(db_path=str(tmp_path / "ticks.db"), time_basis="broker", broker_utc_offset=-3)
    db.save_symbol_spec("MEU", {**SPEC, "point": 0.1})
    table = db.get_table_name_for_symbol("MEU", "ticks")
    db.save_ticks(table, ticks.assign(last=1.0, volume=1))
    calibrated = specs.calibrate_spread(db, "MEU")
    assert calibrated["time_basis"] == "broker" and calibrated["hours"][9] == 1.0


def test_screen_uses_each_symbol_session(db, monkeypatch):
    early = ["2024-01-02 08:00", "2024-01-02 08:05"]
    later = list(pd.date_range("2024-01-02 09:00", periods=130, freq="min"))
    frame = _bars(early + later)
    data = {"CURTA": frame, "LONGA": frame.copy()}
    rows = {row["symbol"]: row for row in asset_screener.screen(
        data, {}, 1, sessions={"CURTA": ("09:00", "18:30"), "LONGA": ("08:00", "18:30")})}
    def gaps(symbol):
        text = next(item["text"] for item in rows[symbol]["filter_a"]["checks"] if "lacunas" in item["text"])
        return text
    assert ", 0 lacunas," in gaps("CURTA") and ", 2 lacunas," in gaps("LONGA")
    instrument_dossier.save(db, "COM", session_start="08:00", session_end="12:00")
    captured = {}

    def fake_load(_db, symbols, tf, progress=None):
        return {symbol: frame for symbol in symbols}, []

    def fake_screen(*args, **kwargs):
        captured["sessions"] = kwargs.get("sessions")
        return []

    monkeypatch.setattr(research, "load_data", fake_load)
    monkeypatch.setattr(research.asset_screener, "screen", fake_screen)
    research.run_screen(db, ["COM", "SEM"], timeframes.parse("M5"))
    assert captured["sessions"]["COM"] == ("08:00", "12:00")
    assert captured["sessions"]["SEM"] == ("09:00", "18:30")


def test_contract_v1_stays_closed_and_v2_profile_coexists(tmp_path):
    rejected = contract.validate(make_robot(tmp_path, {**MANIFEST, "profile": PROFILE}))
    assert any(item.field == "profile" and "desconhecido" in item.message and "contrato 1" in item.message
               for item in rejected)
    admitted = {**MANIFEST, "contract": 2, "profile": {**PROFILE, "entries": [], "adapter": ""}}
    robot = make_robot(tmp_path, admitted)
    assert contract.validate(robot) == []
    items = {item.id: item for item in battery.static_items(robot)}
    assert items["contract"].detail == "contrato 2"
    schema = json.loads((Path(contract.__file__).parent / "robot.schema.json").read_text(encoding="utf-8"))
    schema_v2 = json.loads((Path(contract.__file__).parent / "robot.v2.schema.json").read_text(encoding="utf-8"))
    assert schema["properties"]["contract"]["const"] == 1 and "profile" not in schema["properties"]
    assert schema_v2["properties"]["contract"]["const"] == 2 and "profile" in schema_v2["properties"]


def _agent(manifest=None):
    return catalog.Robot(key="mql5:agente_novo", kind=catalog.MQL5, name="Agente Novo", has_source=True,
                         path="ausente.mq5", manifest=manifest or {})


def test_declared_profile_enters_campaign_and_preset_catalog_when_the_adapter_is_present():
    bare = _agent()
    assert campaign_matrix._expert_reason(bare) == operational_methods.NO_STRATEGY
    waiting = _agent({"contract": 2, "profile": PROFILE})
    assert campaign_matrix._expert_reason(waiting) == "Perfil sem adaptador instalado."
    assert not agent_profile.ready(waiting)
    native = catalog.Robot(key=next(iter(NATIVE_PRESET_KEYS)), kind=catalog.MQL5, name="Nativo", has_source=False)
    assert "pacote de preset" in campaign_matrix._expert_reason(native)
    try:
        agent_profile.register_adapter("adaptador_teste", object())
        assert agent_profile.ready(waiting)
        assert campaign_matrix._expert_reason(waiting) == ""
        combos, _excluded, _pending = campaign_matrix.combinations(waiting)
        assert combos and combos[0]["entry"] == "market_next_open"
        assert waiting.key in preset_catalog_keys([waiting])
        assert CardControls._has_native_presets(waiting)
    finally:
        agent_profile.unregister_adapter("adaptador_teste")
    assert waiting.key not in preset_catalog_keys([waiting])
    assert set(NATIVE_PRESET_KEYS) <= preset_catalog_keys()


def test_scaffold_writes_contract_2_with_an_empty_adapter(tmp_path):
    robot = catalog.robot_from_file(scaffold.create("MeuRoboPrep", tmp_path, magic=123456)[0])
    assert robot.manifest["contract"] == 2
    assert robot.manifest["profile"] == {"engine": "mt5x_scaffold", "entries": [], "exits": [],
                                         "filters": [], "adapter": ""}
    assert contract.validate(robot) == []
    source = (tmp_path / "Experts" / "MeuRoboPrep" / "MeuRoboPrep.mq5").read_text(encoding="utf-8")
    assert "return 0;" in source and "OrderSend" not in source


def test_ultra_evidence_is_the_triad_and_names_do_not_grant_market_support(db):
    assert ultra_evidence.evidence_for("donchian", "EURUSD", "M1")["state"] == "sem evidência"
    assert ultra_evidence.evidence_for("donchian", "fita-sintetica", "M5")["state"] == "sem evidência"
    seeded = ultra_evidence.evidence_for("donchian", "fita-sintetica", "M1")
    assert seeded["state"] == "evidência" and seeded["record"]["kind"] == "synthetic"
    assert "Sintética M1" in seeded["record"]["label"] and "EURUSD" in seeded["record"]["label"]
    assert ultra_evidence.evidence_for("s09_reference", "fita-sintetica", "M1", account_mode="netting")["state"] == "sem evidência"
    with pytest.raises(ValueError, match="sem evidência"):
        ultra_evidence.export_name("donchian", "EURUSD", "M1")
    assert ultra_evidence.make_ultra_name("donchian", "fita-sintetica", "M1").startswith("Ultra__")
    stored = ultra_evidence.record(db, "agente_novo", "PETR4", "M5", account_mode="netting", cost="corretagem")
    assert stored["state"] == "evidência" and stored["record"]["kind"] == "market"
    assert ultra_evidence.market_triad("agente_novo", "VALE3", "M5", db=db) == "sem evidência"
    assert "Ultra__" in ultra_evidence.export_name("agente_novo", "PETR4", "M5", account_mode="netting",
                                                   cost="corretagem", db=db)
    catalog = ultra_catalog.catalog()
    assert all(row["full_reference_execution"] is False for row in catalog["strategies"])
    assert all(row["market_triad"] == "sem evidência" and row["name_list_grants_support"] is False
               for row in catalog["strategies"])
    assert ultra_catalog.physical_signal_supported("donchian")
    assert "super_atr_triple_plot" in catalog["missing_portfolio"]
    for module in (instrument_dossier, agent_profile, ultra_evidence):
        text = Path(module.__file__).read_text(encoding="utf-8")
        assert "OrderSend" not in text and "order_send" not in text
