"""Desenhos em Operar, independentes de estudo, Replay e diário de ordens."""
from copy import deepcopy

import pytest
import sqlalchemy as sa

from mt5_extracao.api import chart_drawings as drawings
from tests.test_mt5_plus_api import make_client, authed

ITEM = dict(kind="text", points=[[1750000000, 12.75]], color="#0435ab", width=3, font=14, text="Faixa 2")
URL = "/api/chart/drawings?source=base&symbol=EURUSD&timeframe=M5"


def test_read_does_not_migrate_save_detects_simultaneous_edits_and_keeps_series_separate(tmp_path):
    db = sa.create_engine("sqlite:///" + str(tmp_path / "desenhos.sqlite"))
    with db.begin() as conn:
        conn.execute(sa.text("CREATE TABLE antiga(x INT)"))
    key = db, "terminal", "WIN$N", "M1"
    assert drawings.load(*key) == dict(version=0, items=[])
    assert sa.inspect(db).get_table_names() == ["antiga"]
    body = dict(version=0, items=[ITEM])
    assert drawings.save(*key, body) == dict(version=1)
    with pytest.raises(drawings.DrawingConflict):
        drawings.save(*key, body)
    assert drawings.load(*key) == dict(version=1, items=[ITEM])
    assert sa.inspect(db).has_table("antiga")
    for other in [(db, "base", "WIN$N", "M1"), (db, "terminal", "WDO$N", "M1"), (db, "terminal", "WIN$N", "H1")]:
        assert drawings.load(*other) == dict(version=0, items=[])
    assert drawings.save(*key, dict(version=1, items=[])) == dict(version=2)
    with pytest.raises(drawings.DrawingConflict):
        drawings.save(*key, dict(version=1, items=[ITEM]))
    db.dispose()


def test_operate_annotations_require_session_and_valid_scope(make_client):
    client, guard = make_client()
    assert client.get(URL).status_code in (401, 403)
    authed(client, guard)
    body = dict(version=0, items=[ITEM])
    assert client.get(URL).json() == dict(version=0, items=[])
    assert client.post(URL, json=body).json() == dict(version=1)
    assert client.post(URL, json=body).status_code == 409
    assert client.get(URL).json() == dict(version=1, items=[ITEM])
    assert client.post(URL, json=dict(body, command="cancel")).status_code == 422
    assert client.post(URL.replace("base", "replay"), json=body).status_code == 422
    assert client.get(URL.replace("M5", "ZZZ")).status_code == 422
    assert client.post(URL, content=b'['*280000).status_code == 413


@pytest.mark.parametrize("bad", [
    dict(kind="line"), dict(kind="signal"), dict(kind=None), dict(width=True), dict(font=300),
    dict(color="url(test)"), dict(points=[[-1, 1]]), dict(points=[[123, float("nan")]]), dict(text=" "),
    dict(points=[[True, False]]), dict(points=[]), dict(kind="pen", points=[[123, 2.]] * 257),
    dict(text="a"*141), dict(text="nota\nsegunda linha"), dict(unexpected=1),
])
def test_invalid_drawing_does_not_create_tables(bad):
    with pytest.raises(ValueError):
        drawings.save(None, "base", "EURUSD", "M1", dict(version=0, items=[dict(ITEM, **bad)]))


def test_geometry_limit():
    items = [dict(ITEM, kind=name, points=[[123+j, 100+j] for j in range(count or 3)])
             for name, count in drawings._ANCHORS.items()]
    assert drawings._validate(deepcopy(items)) == items
    with pytest.raises(ValueError):
        drawings._validate([ITEM]*101)
    with pytest.raises(ValueError):
        drawings._validate([dict(ITEM, kind="pen", points=[[123, 3]]*256)]*9)
