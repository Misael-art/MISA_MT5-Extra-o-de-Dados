"""Boletim de teste no PostgreSQL do projeto com schema privativo."""
import os

import pytest

from mt5_extracao.analytics import instruments
from tests.postgres_helpers import isolated_postgresql_database
from tests.test_mt5_plus_studies import env
from tests.test_plus_contract_history import prepare, bulletin, body, ROOT, REQUEST, _review


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="Requer PostgreSQL isolado")
def test_reviewed_instrument_revision_pg(env):
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        client, ctx = env()
        ctx._db = db
        prepare(ctx)
        original = bulletin()
        another = dict(original, bulletin="Revisão B", known_at="2024-12-22T12:00:00Z")
        one, two = [client.post(ROOT,json=body(doc)).json()["review_id"] for doc in (original,another)]
        assert instruments.history(db,"Q").empty
        data = body(original,review_id=one,attested=True)
        result = client.post(ROOT,json=data)
        assert result.status_code == 200,result.text
        assert client.post(ROOT,json=data).json()["revision"] == result.json()["revision"]
        assert client.post(ROOT,json=body(another,review_id=two,attested=True)).status_code == 409
        facts = instruments.history(db,"Q")
        instruments.validate_history(facts)
        assert facts.revision_id.tolist() == [result.json()["revision"]]
        assert _review(client, REQUEST)["exploratory"] == 0
        assert _review(client, REQUEST)["eligible"] == 2
