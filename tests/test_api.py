"""HTTP behavior when revisions, events, and parse timestamps differ."""

from datetime import datetime
from datetime import UTC
import json

from conftest import output
from conftest import rows
from conftest import source
from fastapi.testclient import TestClient
import pytest

from tgcn_web.api import create_app
from tgcn_web.backfill import insert
from tgcn_web.consumer import ingest
from tgcn_web.consumer import Record


@pytest.fixture
def client(engine):
    """Run the API against this test's isolated database schema."""
    with TestClient(create_app(engine)) as client:
        yield client


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_any_website_can_read_the_api(client):
    response = client.get("/v1/circulars/available", headers={"Origin": "https://example.org"})
    assert response.headers["access-control-allow-origin"] == "*"


def test_browsers_may_send_last_event_id_cross_origin(client):
    preflight = {
        "Origin": "https://example.org",
        "Access-Control-Request-Method": "GET",
        "Access-Control-Request-Headers": "last-event-id",
    }
    response = client.options("/v1/stream", headers=preflight)
    assert response.status_code == 200
    assert "last-event-id" in response.headers["access-control-allow-headers"].lower()


def test_empty_lookups(client):
    assert client.get("/v1/circulars/121").status_code == 404
    for route in ("/v1/circulars?eventId=e1", "/v1/circulars/available"):
        response = client.get(route)
        assert response.status_code == 200
        assert response.json() == []


def test_latest_revision_wins(engine, files, client):
    latest = output(121, 2)
    older = output(121, 1, completed=datetime(2026, 1, 2, tzinfo=UTC))
    insert(engine, *files([source(121, 2), source(121, 1)], [latest, older]))

    assert client.get("/v1/circulars/121").json() == latest
    revisions = rows(engine, "circulars")
    assert [row["version"] for row in revisions] == [2, 1]
    assert len({row["id"] for row in revisions}) == 2


@pytest.mark.parametrize("timestamps_tie", [False, True])
def test_latest_parse_and_tie_break(engine, files, client, timestamps_tie):
    p1 = output()
    p2 = output(completed=None if timestamps_tie else datetime(2026, 1, 2, tzinfo=UTC))
    insert(engine, *files([source(), source()], [p2, p1]))

    response = client.get("/v1/circulars/121")
    assert response.status_code == 200
    assert response.json() == (p1 if timestamps_tie else p2)
    (revision,) = rows(engine, "circulars")
    assert [row["circular_id"] for row in rows(engine, "parsed")] == [revision["id"]] * 2


def test_event_changes_with_latest_revision(engine, files, client):
    p123, p124_v1, p124_v2 = output(123), output(124), output(124, 2)
    insert(engine, *files([source(123), source(124), source(124, 2, eventId="e2")], [p123, p124_v1, p124_v2]))

    assert client.get("/v1/circulars?eventId=e1").json() == [p123]
    assert client.get("/v1/circulars?eventId=e2").json() == [p124_v2]


def test_event_results_in_nasa_id_order(engine, files, client):
    ids = [127, 123, 125]
    outputs = [output(n) for n in ids]
    insert(engine, *files([source(n) for n in ids], outputs))

    assert client.get("/v1/circulars?eventId=e1").json() == [outputs[1], outputs[2], outputs[0]]


def test_event_preserves_imported_json(engine, files, client):
    parsed = output()
    del parsed["info"]["circular_version"]
    insert(engine, *files([source()], [parsed]))

    assert client.get("/v1/circulars?eventId=e1").text == f"[{json.dumps(parsed)}]"


def test_available_ranges_exclude_unparsed_latest_revision(engine, files, client):
    ids = [12, 9, 7, 8, 10]
    sources = [source(n, eventId="shared" if n == 9 else "e1") for n in ids]
    outputs = [output(n) for n in ids]
    insert(engine, *files(sources, outputs))
    ingest(engine, Record("gcn.circulars", 0, 0, json.dumps(source(10, 2, eventId="shared")).encode()))

    assert client.get("/v1/circulars/available").json() == [[7, 10], [12, 13]]
    assert client.get("/v1/circulars/10").status_code == 404
    assert client.get("/v1/circulars?eventId=shared").json() == [outputs[1]]
