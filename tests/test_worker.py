"""Queue leases, retries, and parser input through the worker loop."""

from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import text
from tgcn.llm import ModelOutputError

from conftest import model, rows, source
from test_consumer import eventually
from tgcn_web.api import create_app
from tgcn_web.consumer import Record, ingest
from tgcn_web.worker import QueueSettings, claim, complete, fail, recover_expired, renew, run_worker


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
            assert client.get("/circulars/124").status_code == 404
            finish_v2.set()
            eventually(lambda: [job["status"] for job in rows(engine, "jobs")] == ["done", "done"])
            assert client.get("/circulars/124").json()["info"]["circular_version"] == 2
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
    job, = rows(engine, "jobs")
    assert job["attempts"] == 2
    assert "invalid parser response" in job["last_error"]
    assert len(rows(engine, "parsed")) == int(not exhausted)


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
    assert complete(engine, second, model(124))
    assert "claim expired" in rows(engine, "jobs")[0]["last_error"]
