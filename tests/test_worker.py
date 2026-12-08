"""Exercise claims, retries, and shutdown through the real worker loop.

Parser functions are test doubles; queue operations use real PostgreSQL.
Threading events hold parsing at a known point while a test checks renewals,
changes a claim, or requests shutdown. Always release them during cleanup.
"""

from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event

from conftest import model
from conftest import rows
from conftest import source
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import text
from test_consumer import eventually
from tgcn.llm import ModelOutputError

from tgcn_web.api import create_app
from tgcn_web.consumer import ingest
from tgcn_web.consumer import Record
from tgcn_web.worker import claim
from tgcn_web.worker import complete
from tgcn_web.worker import fail
from tgcn_web.worker import QueueSettings
from tgcn_web.worker import recover_expired
from tgcn_web.worker import renew
from tgcn_web.worker import run_worker


def deliver(engine, offset=0, **fields):
    """Deliver one circular revision to the real ingestion transaction."""
    ingest(engine, Record("gcn.circulars", 0, offset, json.dumps(source(124, **fields)).encode()))


def test_worker_uses_each_revision_and_renews_during_parse(engine):
    deliver(engine)
    entered, finish_v1, second, finish_v2, stop = (Event() for _ in range(5))
    seen = []

    def parse(circular):
        version = circular.extras["version"]
        seen.append((version, circular.eventId))
        if version == 1:
            entered.set()
            assert finish_v1.wait(15)
        else:
            second.set()
            assert finish_v2.wait(15)
        return model(circular.circularId, version)

    settings = QueueSettings(lease_seconds=3, heartbeat_seconds=0.1, poll_seconds=0.02)
    with ThreadPoolExecutor(1) as executor, TestClient(create_app(engine)) as client:
        future = executor.submit(run_worker, engine, parse, stop, settings)
        try:
            assert entered.wait(10)
            lease = rows(engine, "jobs")[0]["claim_expires_at"]
            eventually(lambda: rows(engine, "jobs")[0]["claim_expires_at"] > lease)
            deliver(engine, offset=1, version=2, eventId="e2")
            finish_v1.set()
            assert second.wait(10)
            assert client.get("/v1/circulars/124").status_code == 404
            finish_v2.set()
            eventually(lambda: [job["status"] for job in rows(engine, "jobs")] == ["done", "done"])
            assert client.get("/v1/circulars/124").json()["info"]["circular_version"] == 2
        finally:
            stop.set()
            finish_v1.set()
            finish_v2.set()
            future.result(15)
    assert seen == [(1, "e1"), (2, "e2")]


@pytest.mark.parametrize("exhausted", [False, True])
def test_retry_success_or_exhaustion(engine, exhausted):
    deliver(engine)
    stop = Event()
    calls = []

    def parse(circular):
        calls.append(circular)
        if len(calls) == 1 or exhausted:
            raise ModelOutputError("invalid parser response")
        return model(circular.circularId)

    settings = QueueSettings(max_attempts=2, retry_seconds=0.05, poll_seconds=0.02)
    expected = "failed" if exhausted else "done"
    with ThreadPoolExecutor(1) as executor:
        future = executor.submit(run_worker, engine, parse, stop, settings)
        try:
            eventually(lambda: rows(engine, "jobs")[0]["status"] == expected)
        finally:
            stop.set()
            future.result(15)
    (job,) = rows(engine, "jobs")
    assert job["attempts"] == 2
    assert "invalid parser response" in job["last_error"]
    assert len(rows(engine, "parsed")) == int(not exhausted)
    assert len(rows(engine, "stream_events")) == int(not exhausted)


def test_late_worker_cannot_renew_or_record_outcome(engine):
    deliver(engine)
    settings = QueueSettings(retry_seconds=0)
    first = claim(engine, settings)
    assert first is not None
    with engine.begin() as connection:
        connection.execute(text("UPDATE jobs SET claim_expires_at = clock_timestamp() - interval '1 second'"))
    assert not renew(engine, first, settings)
    assert recover_expired(engine, settings)
    second = claim(engine, settings)
    assert second is not None
    assert (second.id, second.attempts) == (first.id, 2)
    assert not complete(engine, first, model(124))
    assert not fail(engine, first, ValueError("late"), settings)
    assert not rows(engine, "parsed")
    assert not rows(engine, "stream_events")
    assert complete(engine, second, model(124))
    assert "claim expired" in rows(engine, "jobs")[0]["last_error"]


def test_unrepresentable_date_fails_before_parse(engine):
    from unittest.mock import Mock

    parse = Mock()
    deliver(engine, createdOn=2**63 - 1)
    stop = Event()
    with ThreadPoolExecutor(1) as executor:
        future = executor.submit(run_worker, engine, parse, stop, QueueSettings(poll_seconds=0.01))
        try:
            eventually(lambda: rows(engine, "jobs")[0]["status"] == "failed")
        finally:
            stop.set()
            future.result(5)
    parse.assert_not_called()
    assert "OverflowError" in rows(engine, "jobs")[0]["last_error"]


@pytest.mark.parametrize("after_failure", ["retry", "stop", "claim lost"])
def test_worker_handles_save_interruption(engine, monkeypatch, after_failure):
    from unittest.mock import Mock

    from psycopg import OperationalError
    from sqlalchemy.exc import DBAPIError

    from tgcn_web import worker

    deliver(engine)
    stop = Event()
    parse = Mock(return_value=model(124))
    attempts = []

    # Interrupt only the first save. The parser result must be reused if
    # saving retries, or discarded if shutdown or a lost claim prevents it.
    def save(engine, job, tcircular):
        attempts.append(job.attempts)
        if len(attempts) == 1:
            if after_failure == "stop":
                stop.set()
            if after_failure == "claim lost":
                with engine.begin() as connection:
                    connection.execute(text("UPDATE jobs SET claim_expires_at = clock_timestamp()"))
            raise DBAPIError(None, None, OperationalError())
        return complete(engine, job, tcircular)

    monkeypatch.setattr(worker, "complete", save)
    settings = QueueSettings(poll_seconds=0.01)
    with ThreadPoolExecutor(1) as executor:
        future = executor.submit(run_worker, engine, parse, stop, settings)
        try:
            if after_failure != "stop":
                expected = "done" if after_failure == "retry" else "pending"
                eventually(lambda: attempts and rows(engine, "jobs")[0]["status"] == expected)
        finally:
            if after_failure != "stop":
                stop.set()
            future.result(5)
    parse.assert_called_once()
    assert len(rows(engine, "parsed")) == int(after_failure == "retry")
    expected = {"retry": "done", "stop": "running", "claim lost": "pending"}
    assert rows(engine, "jobs")[0]["status"] == expected[after_failure]


def test_stop_does_not_wait_for_parser(engine):
    deliver(engine)
    entered, finish, stop = Event(), Event(), Event()

    def parse(circular):
        entered.set()
        finish.wait()
        return model(circular.circularId)

    with ThreadPoolExecutor(1) as executor:
        future = executor.submit(run_worker, engine, parse, stop, QueueSettings(poll_seconds=0.01))
        try:
            assert entered.wait(5)
            stop.set()
            future.result(2)
            assert rows(engine, "jobs")[0]["status"] == "running"
            assert not rows(engine, "parsed")
        finally:
            finish.set()


def test_blocked_completion_times_out_without_publishing(engine):
    from sqlalchemy.exc import DBAPIError

    deliver(engine)
    job = claim(engine, QueueSettings())
    with engine.begin() as blocker:
        blocker.execute(text("LOCK TABLE stream_events IN SHARE ROW EXCLUSIVE MODE"))
        with pytest.raises(DBAPIError) as caught:
            complete(engine, job, model(124))
        assert caught.value.orig.sqlstate == "55P03"
    assert renew(engine, job, QueueSettings())
    assert complete(engine, job, model(124))
    assert len(rows(engine, "stream_events")) == 1


def test_lost_claim_stops_worker_without_waiting_for_parser(engine):
    deliver(engine)
    entered, finish, stop = Event(), Event(), Event()

    def parse(circular):
        entered.set()
        finish.wait()
        return model(circular.circularId)

    settings = QueueSettings(heartbeat_seconds=0.05, poll_seconds=0.01)
    with ThreadPoolExecutor(1) as executor:
        future = executor.submit(run_worker, engine, parse, stop, settings)
        try:
            assert entered.wait(5)
            with engine.begin() as connection:
                connection.execute(text("UPDATE jobs SET claim_expires_at = clock_timestamp()"))
            future.result(2)
            assert not rows(engine, "parsed")
        finally:
            stop.set()
            finish.set()
