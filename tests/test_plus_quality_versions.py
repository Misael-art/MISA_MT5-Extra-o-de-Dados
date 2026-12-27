"""Leitura das avaliações de duas linhas do projeto, sem reescrever o manifesto."""
from copy import deepcopy
import json

import pytest

from mt5_extracao.analytics import data_eligibility as q, datasets
from mt5_extracao.database_manager import DatabaseManager
from tests.test_data_eligibility import prices, save_ticks, ticks


@pytest.fixture
def db(tmp_path):
    database = DatabaseManager(db_path=str(tmp_path / "revisao.sqlite"), broker_utc_offset=0)
    yield database
    database.close()


def change_id(bundle):
    bundle["manifest_id"] = datasets._hash(datasets._json(bundle["manifest"]))


def check_import(db, with_ticks):
    db.save_ohlcv_data("X", "1 hora", prices())
    if with_ticks:
        save_ticks(db)
    families = ("ticks",) if with_ticks else ()
    first = datasets.capture(db, "X", "H1", families=families)
    original = datasets._bundle(db, first.manifest_id)
    assert first.quality["version"] == 1
    assert "executable_quotes" not in first.quality["capabilities"]
    assert not q.evaluate(first.quality, ("executable_quotes",))["eligible"]

    # Esquema v2 da linha operacional. A expectativa é independente do novo leitor.
    bundle = deepcopy(original)
    report = bundle["manifest"]["derivation"]["data_quality"]
    report["version"] = 2
    report["capabilities"]["executable_quotes"] = {
        "state": "available" if with_ticks else "not_captured",
        "reason": "Execução exige bid/ask positivos, finitos e ordenados; negócios sem cotação não formam preços de fill.",
        "usable_quotes": 4 if with_ticks else 0, "crossed_quotes": 0, "unquoted_rows": 0,
    }
    change_id(bundle)
    saved = datasets.import_snapshot_text(db, json.dumps(bundle))
    assert saved.manifest_id == bundle["manifest_id"] != first.manifest_id
    assert datasets.load(db, saved.manifest_id).quality == report
    assert datasets._bundle(db, saved.manifest_id) == bundle
    assert datasets.capture(db, "X", "H1", families=families).manifest_id == first.manifest_id
    assert datasets._bundle(db, first.manifest_id) == original
    assert q.evaluate(report, ("executable_quotes",))["eligible"] == with_ticks
    assert not q.evaluate(report, ("complete_real_ticks",))["eligible"]
    return bundle


@pytest.mark.parametrize("with_ticks", [True, False])
def test_historical_import_preserves_both_identities(db, with_ticks):
    check_import(db, with_ticks)


def test_invalid_report_even_with_recalculated_manifest_hash(db):
    original = check_import(db, True)
    for field, value in (("usable_quotes", 5), ("crossed_quotes", False), ("state", "missing"),
                         ("reason", "novo motivo"), ("inventado", 1)):
        bundle = deepcopy(original)
        report = bundle["manifest"]["derivation"]["data_quality"]
        report["capabilities"]["executable_quotes"][field] = value
        change_id(bundle)
        with pytest.raises(ValueError, match="sem integridade"):
            datasets.import_snapshot_text(db, json.dumps(bundle))
    for version in (1, 3, 2.0, True, None, "2"):
        bundle = deepcopy(original)
        bundle["manifest"]["derivation"]["data_quality"]["version"] = version
        change_id(bundle)
        with pytest.raises(ValueError, match="sem integridade"):
            datasets.import_snapshot_text(db, json.dumps(bundle))
    assert datasets.load(db, original["manifest_id"]).manifest_id == original["manifest_id"]


@pytest.mark.parametrize("ask,bid,state,usable,crossed,absent", [
    (101., 100., "available", 4, 0, 0),
    (100., 100., "available", 4, 0, 0),
    (99., 100., "invalid", 0, 4, 0),
    (101., 0., "missing", 0, 0, 4),
    (-1., 100., "missing", 0, 0, 4),
    ([101., 102., 0., 99.], 100., "invalid", 2, 1, 1),
    ([101., 102., 0., 0.], 100., "available", 2, 0, 2),
    (float("inf"), 100., "invalid", 0, 0, 0),
])
def test_quote_accounting(ask, bid, state, usable, crossed, absent):
    raw = ticks().assign(ask=ask, bid=bid)
    report = q.assess(prices(), ticks=raw, version=2)
    cap = report["capabilities"]["executable_quotes"]
    assert cap["state"] == state
    assert (cap["usable_quotes"], cap["crossed_quotes"], cap["unquoted_rows"]) == (usable, crossed, absent)
    assert not q.evaluate(report, ("observed_ticks",))["eligible"]
    assert not q.evaluate(report, ("complete_real_ticks",))["eligible"]


@pytest.mark.parametrize("version", [True, 1.0, 2.0, 0, 3, None, {}, "2"])
def test_version_is_an_explicit_integer(version):
    with pytest.raises(ValueError, match="Versão desconhecida"):
        q.assess(prices(), version=version)
