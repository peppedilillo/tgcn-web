"""Check live result delivery, reconnection, and publication order.

These tests complete real database jobs, then read the API's open stream.
Concurrency tests pause transactions with threading events so they can
inspect what a second worker or HTTP reader sees before a commit.
"""

from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event

from conftest import model
from conftest import rows
from conftest import source
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine
from sqlalchemy import event
from sqlalchemy import exc
from sqlalchemy import text
from test_consumer import eventually

from tgcn_web import api
from tgcn_web import backfill
from tgcn_web.consumer import ingest
from tgcn_web.consumer import Record
from tgcn_web.db import migrate
from tgcn_web.records import store_parse
from tgcn_web.worker import claim
from tgcn_web.worker import complete
from tgcn_web.worker import QueueSettings


@pytest.fixture
def client(engine):
    """Run the API with this test's database pool and application lifetime."""
    with TestClient(api.create_app(engine)) as client:
        yield client


def enqueue(engine, circular_id=121, version=1):
    """Deliver a revision and claim its live job."""
    payload = json.dumps(source(circular_id, version)).encode()
    ingest(engine, Record("gcn.circulars", 0, circular_id * 100 + version, payload))
    job = claim(engine, QueueSettings())
    assert job is not None
    return job


def finish(engine, circular_id=121, version=1):
    """Complete a real live job and return its typed circular as JSON."""
    tcircular = model(circular_id, version)
    assert complete(engine, enqueue(engine, circular_id, version), tcircular)
    return json.loads(tcircular.to_json())


def blocks(response):
    """Read SSE blocks as they arrive, preserving Unicode within JSON."""
    pending = b""
    for chunk in response.iter_bytes():
        pending += chunk
        while b"\n\n" in pending:
            block, pending = pending.split(b"\n\n", 1)
            yield block.decode("utf-8").split("\n")


def parsed_event(block):
    """Decode the position and complete JSON object from a data event."""
    position, *data = block
    assert position.startswith("id: ")
    assert data and all(line.startswith("data: ") for line in data)
    return int(position[4:]), json.loads("\n".join(line[6:] for line in data))


def test_new_stream_starts_at_current_position_then_sends_revision(engine, client):
    finish(engine)
    with client.stream("GET", "/v1/stream") as response:
        assert response.status_code == 200
        assert response.headers["content-type"] == "text/event-stream; charset=utf-8"
        assert response.headers["cache-control"] == "no-cache"
        assert response.headers["x-accel-buffering"] == "no"
        events = blocks(response)
        assert next(events) == ["id: 1"]
        expected = finish(engine, version=2)
        assert parsed_event(next(events)) == (2, expected)
        assert expected == rows(engine, "parsed")[-1]["output"]
        assert not response.is_closed


def test_empty_stream_position_can_resume_after_disconnect(engine, client):
    with client.stream("GET", "/v1/stream") as response:
        (initial,) = next(blocks(response))
        assert initial == "id: 0"
    expected = finish(engine)
    with client.stream("GET", "/v1/stream", headers={"Last-Event-ID": initial[4:]}) as response:
        assert parsed_event(next(blocks(response))) == (1, expected)


def test_resume_replays_missed_entries_after_api_restart_then_stays_live(engine):
    first = finish(engine)
    with TestClient(api.create_app(engine)) as client:
        with client.stream("GET", "/v1/stream", headers={"Last-Event-ID": "0"}) as response:
            saved, actual = parsed_event(next(blocks(response)))
            assert actual == first
    missed = [finish(engine, version=version) for version in (2, 3)]
    with TestClient(api.create_app(engine)) as restarted:
        with restarted.stream("GET", "/v1/stream", headers={"Last-Event-ID": str(saved)}) as response:
            events = blocks(response)
            assert [parsed_event(next(events)) for _ in missed] == [(2, missed[0]), (3, missed[1])]
            latest = finish(engine, version=4)
            assert parsed_event(next(events)) == (4, latest)


def test_completion_lock_orders_commits_without_blocking_readers(engine, client):
    earlier = finish(engine)
    first_job = enqueue(engine, 122)
    second_job = enqueue(engine, 123)
    inserted, release = Event(), Event()

    # Hold the first event before commit. The next completion must wait,
    # while HTTP readers must still be able to read earlier committed events.
    def hold_first(connection, cursor, statement, parameters, context, executemany):
        if "INSERT INTO stream_events" in statement and parameters["parse_id"] == 2:
            inserted.set()
            assert release.wait(10)

    event.listen(engine, "after_cursor_execute", hold_first)
    try:
        with ThreadPoolExecutor(2) as executor:
            first = executor.submit(complete, engine, first_job, model(122))
            try:
                assert inserted.wait(5)
                second = executor.submit(complete, engine, second_job, model(123))

                def second_is_waiting():
                    with engine.connect() as connection:
                        return connection.execute(text("""
                            SELECT EXISTS (
                                SELECT 1 FROM pg_locks
                                WHERE relation = 'stream_events'::regclass
                                  AND mode = 'ShareRowExclusiveLock' AND NOT granted
                            )
                        """)).scalar_one()

                eventually(second_is_waiting, timeout=5)
                assert not second.done()
                with client.stream("GET", "/v1/stream", headers={"Last-Event-ID": "0"}) as response:
                    assert parsed_event(next(blocks(response))) == (1, earlier)
                assert [row["id"] for row in rows(engine, "stream_events")] == [1]
            finally:
                release.set()
            assert first.result(5)
            assert second.result(5)
    finally:
        event.remove(engine, "after_cursor_execute", hold_first)
    assert [row["id"] for row in rows(engine, "stream_events")] == [1, 2, 3]
    with client.stream("GET", "/v1/stream", headers={"Last-Event-ID": "2"}) as response:
        assert parsed_event(next(blocks(response))) == (3, rows(engine, "parsed")[-1]["output"])


def test_completion_rollback_removes_parse_event_and_job_change(engine):
    job = enqueue(engine)
    before = rows(engine, "jobs")

    # Fail after the event insert but before commit to check all-or-nothing save.
    def interrupt(connection, cursor, statement, parameters, context, executemany):
        if "UPDATE jobs SET status = 'done'" in statement:
            assert connection.execute(text("SELECT COUNT(*) FROM stream_events")).scalar_one() == 1
            raise RuntimeError("completion interrupted")

    event.listen(engine, "after_cursor_execute", interrupt)
    try:
        with pytest.raises(RuntimeError, match="completion interrupted"):
            complete(engine, job, model())
    finally:
        event.remove(engine, "after_cursor_execute", interrupt)
    assert not rows(engine, "parsed")
    assert not rows(engine, "stream_events")
    assert rows(engine, "jobs") == before
    assert complete(engine, job, model())
    assert [row["id"] for row in rows(engine, "stream_events")] == [1]


def test_claim_expiring_while_completion_waits_cannot_publish(engine):
    job = enqueue(engine)
    waiting = Event()

    def completing(connection, cursor, statement, parameters, context, executemany):
        if statement.startswith("LOCK TABLE stream_events"):
            waiting.set()

    # Expire the claim while publication is blocked, then release the lock.
    # The worker must check ownership again before writing any result.
    with ThreadPoolExecutor(1) as executor:
        try:
            with engine.begin() as connection:
                connection.execute(text("LOCK TABLE stream_events IN SHARE ROW EXCLUSIVE MODE"))
                event.listen(engine, "before_cursor_execute", completing)
                result = executor.submit(complete, engine, job, model())
                assert waiting.wait(5)
                connection.execute(text("UPDATE jobs SET claim_expires_at = clock_timestamp() - interval '1 second'"))
            assert not result.result(5)
        finally:
            event.remove(engine, "before_cursor_execute", completing)
    assert not rows(engine, "parsed")
    assert not rows(engine, "stream_events")


def test_live_completion_reuses_parse_imported_after_claim(engine, files):
    job = enqueue(engine, version=2)
    tcircular = model(version=2)
    backfill.insert(engine, *files([source(version=2)], [json.loads(tcircular.to_json())]))
    (imported,) = rows(engine, "parsed")
    assert not rows(engine, "stream_events")
    assert complete(engine, job, tcircular)
    assert rows(engine, "jobs")[0]["status"] == "done"
    assert rows(engine, "parsed") == [imported]
    assert rows(engine, "stream_events") == [{"id": 1, "parse_id": imported["id"]}]


def test_writer_completion_is_streamed_by_reader_role(engine, monkeypatch):
    monkeypatch.setenv("API_DB_PASSWORD", "test-reader")
    monkeypatch.setenv("WRITER_DB_PASSWORD", "test-writer")
    migrate(engine, configure_roles=True)
    with engine.begin() as connection:
        schema = connection.execute(text("SELECT current_schema()")).scalar_one()
        connection.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO tgcn_reader, tgcn_writer'))
    writer = create_engine(
        engine.url.set(username="tgcn_writer", password="test-writer"),
        connect_args={"options": f"-c search_path={schema}"},
    )
    reader = create_engine(
        engine.url.set(username="tgcn_reader", password="test-reader"),
        connect_args={"options": f"-c search_path={schema}"},
    )
    try:
        expected = finish(writer)
        with TestClient(api.create_app(reader)) as client:
            with client.stream("GET", "/v1/stream", headers={"Last-Event-ID": "0"}) as response:
                assert parsed_event(next(blocks(response))) == (1, expected)
    finally:
        reader.dispose()
        writer.dispose()


def test_after_parameter_resumes_without_bookmark(engine, client):
    finish(engine)
    expected = finish(engine, version=2)
    with client.stream("GET", "/v1/stream", params={"after": "1"}) as response:
        assert parsed_event(next(blocks(response))) == (2, expected)


def test_last_event_id_header_overrides_after_parameter(engine, client):
    finish(engine)
    expected = finish(engine, version=2)
    with client.stream("GET", "/v1/stream", params={"after": "0"}, headers={"Last-Event-ID": "1"}) as response:
        assert parsed_event(next(blocks(response))) == (2, expected)


def position_request(where, position):
    """Send a position through the header or the `after` query parameter."""
    if where == "header":
        return {"headers": {"Last-Event-ID": position.encode("latin-1")}}
    return {"params": {"after": position}}


@pytest.mark.parametrize("where", ["header", "query"])
@pytest.mark.parametrize("position", ["", "-1", "+1", "1.0", " 0", "0 ", "x", "1\n", "\xb2", "9" * 5000])
def test_malformed_positions_return_400_before_streaming(client, where, position):
    response = client.get("/v1/stream", **position_request(where, position))
    assert response.status_code == 400
    assert response.headers["content-type"] == "application/json"


@pytest.mark.parametrize("where", ["header", "query"])
@pytest.mark.parametrize("populated", [False, True])
def test_positions_beyond_end_return_400(engine, client, where, populated):
    if populated:
        finish(engine)
    assert client.get("/v1/stream", **position_request(where, "2")).status_code == 400


def test_leading_zeros_are_valid_including_long_positions(engine, client):
    expected = finish(engine)
    with client.stream("GET", "/v1/stream", headers={"Last-Event-ID": "0" * 5000}) as response:
        assert parsed_event(next(blocks(response))) == (1, expected)


def test_multiline_stored_json_and_unicode_are_preserved(engine, client):
    job = enqueue(engine)
    tcircular = model()
    info = tcircular.info.model_copy(update={"version_parser": "caf\u00e9 \u2028 observatory"})
    tcircular = tcircular.model_copy(update={"info": info})
    payload = json.loads(tcircular.to_json())
    raw = json.dumps(payload, ensure_ascii=False, indent=2).replace("\n", "\r\n")
    with engine.begin() as connection:
        store_parse(connection, job.circular_id, tcircular, raw)
    assert complete(engine, job, tcircular)
    with client.stream("GET", "/v1/stream", headers={"Last-Event-ID": "0"}) as response:
        block = next(blocks(response))
        assert len(block) > 2
        assert parsed_event(block) == (1, payload)
        assert "\u2028" in "\n".join(block)


def test_replay_reads_bounded_batches_without_holding_connections(engine, client, monkeypatch):
    monkeypatch.setattr(api, "_STREAM_BATCH_SIZE", 2)
    expected = [finish(engine, circular_id=n) for n in range(121, 126)]
    read = api._stream_batch
    batches = []

    def checked_read(engine, position):
        batch = read(engine, position)
        assert engine.pool.checkedout() == 0
        batches.append(len(batch))
        return batch

    monkeypatch.setattr(api, "_stream_batch", checked_read)
    with client.stream("GET", "/v1/stream", headers={"Last-Event-ID": "0"}) as response:
        events = blocks(response)
        for position, payload in enumerate(expected, start=1):
            assert parsed_event(next(events)) == (position, payload)
    assert batches[:3] == [2, 2, 1]
    assert all(size <= 2 for size in batches)


def test_heartbeat_repeats_while_idle_then_data_resets_deadline(engine, client, monkeypatch):
    clock = [0]
    monkeypatch.setattr(api, "monotonic", lambda: clock[0])
    with client.stream("GET", "/v1/stream") as response:
        events = blocks(response)
        assert next(events) == ["id: 0"]
        clock[0] = 20
        assert next(events) == [": heartbeat"]
        clock[0] = 40
        assert next(events) == [": heartbeat"]
        expected = finish(engine)
        assert parsed_event(next(events)) == (1, expected)
        clock[0] = 60
        assert next(events) == [": heartbeat"]


def test_stream_survives_database_outage(engine, client, monkeypatch):
    clock = [0]
    monkeypatch.setattr(api, "monotonic", lambda: clock[0])
    read = api._stream_batch
    failed = []

    def unavailable(engine, position):
        failed.append(position)
        raise exc.OperationalError("SELECT", {}, Exception("database is down"))

    monkeypatch.setattr(api, "_stream_batch", unavailable)
    with client.stream("GET", "/v1/stream") as response:
        events = blocks(response)
        assert next(events) == ["id: 0"]
        clock[0] = 20
        assert next(events) == [": heartbeat"]
        assert failed
        monkeypatch.setattr(api, "_stream_batch", read)
        expected = finish(engine)
        assert parsed_event(next(events)) == (1, expected)


def test_disconnect_stops_polling_and_returns_connection(engine, client, monkeypatch):
    read = api._stream_batch
    calls = []
    polled = Event()

    def record_read(engine, position):
        batch = read(engine, position)
        calls.append(position)
        polled.set()
        return batch

    monkeypatch.setattr(api, "_stream_batch", record_read)
    with client.stream("GET", "/v1/stream") as response:
        assert next(blocks(response)) == ["id: 0"]
        assert polled.wait(5)
        assert engine.pool.checkedout() == 0
    before = list(calls)
    assert not Event().wait(1.2)
    assert calls == before
    assert engine.pool.checkedout() == 0
