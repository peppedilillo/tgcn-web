"""HTTP behavior when revisions, events, and parse timestamps differ."""

from datetime import datetime
from datetime import UTC
import json

from conftest import make_tcircular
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


def test_head_works_like_get(client):
    response = client.head("/v1/circulars")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"


def test_head_on_stream_sends_headers_and_stops(client):
    # The test client waits for the app to finish, so a running stream would hang here.
    response = client.head("/v1/stream")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")


def test_any_website_can_read_the_api(client):
    response = client.get("/v1/circulars", headers={"Origin": "https://example.org"})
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
    for route in ("/v1/circulars", "/v1/circulars?eventId=e1", "/v1/events"):
        response = client.get(route)
        assert response.status_code == 200
        assert response.json() == []


@pytest.mark.parametrize("circular_id", [-1, 2**70])
def test_unknown_ids_return_404(client, circular_id):
    assert client.get(f"/v1/circulars/{circular_id}").status_code == 404


def test_latest_revision_wins(engine, files, client):
    latest = make_tcircular(121, 2)
    older = make_tcircular(121, 1, completed=datetime(2026, 1, 2, tzinfo=UTC))
    insert(engine, *files([source(121, 2), source(121, 1)], [latest, older]))

    assert client.get("/v1/circulars/121").json() == latest
    revisions = rows(engine, "circulars")
    assert [row["version"] for row in revisions] == [2, 1]
    assert len({row["id"] for row in revisions}) == 2


@pytest.mark.parametrize("timestamps_tie", [False, True])
def test_latest_parse_and_tie_break(engine, files, client, timestamps_tie):
    p1 = make_tcircular()
    p2 = make_tcircular(completed=None if timestamps_tie else datetime(2026, 1, 2, tzinfo=UTC))
    insert(engine, *files([source(), source()], [p2, p1]))

    response = client.get("/v1/circulars/121")
    assert response.status_code == 200
    assert response.json() == (p1 if timestamps_tie else p2)
    (revision,) = rows(engine, "circulars")
    assert [row["circular_id"] for row in rows(engine, "parsed")] == [revision["id"]] * 2


def test_event_changes_with_latest_revision(engine, files, client):
    p123, p124_v1, p124_v2 = make_tcircular(123), make_tcircular(124), make_tcircular(124, 2)
    insert(engine, *files([source(123), source(124), source(124, 2, eventId="e2")], [p123, p124_v1, p124_v2]))

    assert client.get("/v1/circulars?eventId=e1").json() == [p123]
    assert client.get("/v1/circulars?eventId=e2").json() == [p124_v2]


def test_event_results_start_with_newest(engine, files, client):
    ids = [127, 123, 125]
    tcirculars = [make_tcircular(n) for n in ids]
    insert(engine, *files([source(n) for n in ids], tcirculars))

    assert client.get("/v1/circulars?eventId=e1").json() == [tcirculars[0], tcirculars[2], tcirculars[1]]


def test_event_preserves_imported_json(engine, files, client):
    tcircular = make_tcircular()
    del tcircular["info"]["circular_version"]
    insert(engine, *files([source()], [tcircular]))

    assert client.get("/v1/circulars?eventId=e1").text == f"[{json.dumps(tcircular)}]"


def test_list_starts_with_newest(engine, files, client):
    ids = [127, 123, 125]
    tcirculars = [make_tcircular(n) for n in ids]
    insert(engine, *files([source(n) for n in ids], tcirculars))

    assert client.get("/v1/circulars").json() == [tcirculars[0], tcirculars[2], tcirculars[1]]


def test_pages_cover_every_circular_once(engine, files, client):
    ids = range(121, 126)
    tcirculars = [make_tcircular(n) for n in ids]
    insert(engine, *files([source(n) for n in ids], tcirculars))

    pages, params = [], {"limit": 2}
    while page := client.get("/v1/circulars", params=params).json():
        pages.append(page)
        params["before"] = page[-1]["info"]["circularId"]
    assert [len(page) for page in pages] == [2, 2, 1]
    assert sum(pages, []) == tcirculars[::-1]


def test_event_filter_combines_with_paging(engine, files, client):
    ids = [121, 122, 123, 124]
    tcirculars = [make_tcircular(n) for n in ids]
    insert(engine, *files([source(n, eventId="e2" if n == 122 else "e1") for n in ids], tcirculars))

    page = client.get("/v1/circulars", params={"eventId": "e1", "before": 124, "limit": 1}).json()
    assert page == [tcirculars[2]]


def test_unparsed_newest_revision_hides_circular(engine, files, client):
    p122 = make_tcircular(122)
    insert(engine, *files([source(121), source(122)], [make_tcircular(121), p122]))
    ingest(engine, Record("gcn.circulars", 0, 0, json.dumps(source(121, 2)).encode()))

    assert client.get("/v1/circulars").json() == [p122]
    assert client.get("/v1/circulars/121").status_code == 404


@pytest.mark.parametrize("before, expected", [(-(2**70), 0), (2**70, 2)])
def test_before_accepts_any_integer(engine, files, client, before, expected):
    insert(engine, *files([source(121), source(122)], [make_tcircular(121), make_tcircular(122)]))

    assert len(client.get("/v1/circulars", params={"before": before}).json()) == expected


@pytest.mark.parametrize("route", ["/v1/circulars", "/v1/events"])
@pytest.mark.parametrize("limit", [0, 1001])
def test_out_of_range_limit_returns_422(client, route, limit):
    assert client.get(route, params={"limit": limit}).status_code == 422


def test_large_responses_are_gzipped(engine, files, client):
    ids = range(121, 131)
    insert(engine, *files([source(n) for n in ids], [make_tcircular(n) for n in ids]))

    response = client.get("/v1/circulars", headers={"Accept-Encoding": "gzip"})
    assert response.headers["content-encoding"] == "gzip"
    assert len(response.json()) == 10


def test_events_start_with_newest(engine, files, client):
    events = {121: "e1", 122: "e2", 123: "e1", 124: None}
    insert(engine, *files([source(n, eventId=e) for n, e in events.items()], [make_tcircular(n) for n in events]))

    assert client.get("/v1/events").json() == [
        {"eventId": "e2", "circularIds": [122]},
        {"eventId": "e1", "circularIds": [121, 123]},
    ]


def test_event_pages_cover_every_event_once(engine, files, client):
    ids = range(121, 126)
    insert(engine, *files([source(n, eventId=f"e{n}") for n in ids], [make_tcircular(n) for n in ids]))

    pages, params = [], {"limit": 2}
    while page := client.get("/v1/events", params=params).json():
        pages.append(page)
        params["before"] = page[-1]["circularIds"][0]
    assert [len(page) for page in pages] == [2, 2, 1]
    assert [event["eventId"] for page in pages for event in page] == [f"e{n}" for n in reversed(ids)]


def test_events_use_newest_parsed_revision(engine, files, client):
    sources = [source(121, eventId="e1"), source(121, 2, eventId="e2"), source(122, eventId="e3")]
    insert(engine, *files(sources, [make_tcircular(121), make_tcircular(121, 2), make_tcircular(122)]))
    ingest(engine, Record("gcn.circulars", 0, 0, json.dumps(source(122, 2, eventId="e3")).encode()))

    assert client.get("/v1/events").json() == [{"eventId": "e2", "circularIds": [121]}]
