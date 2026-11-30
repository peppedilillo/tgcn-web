"""Kafka offset and replay behavior with real Kafka and PostgreSQL."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import logging
import os
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
import pytest
from sqlalchemy import text

from conftest import output, rows, source
from tgcn_web import backfill, consumer


def eventually(check, timeout=15):
    """Wait for an observable result from the live consumer."""
    deadline = monotonic() + timeout
    while not check():
        if monotonic() >= deadline:
            pytest.fail("timed out waiting for consumer")
        sleep(0.05)


@pytest.fixture
def kafka():
    broker = os.environ.get("TEST_KAFKA_BOOTSTRAP")
    if not broker:
        pytest.fail("Set TEST_KAFKA_BOOTSTRAP or run pytest with compose.test.yaml")
    topic = f"test-circulars-{uuid4().hex}"
    config = {
        "bootstrap.servers": broker,
        "group.id": f"group-{topic}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "error",
        "group.protocol": "classic",
    }
    admin = AdminClient({"bootstrap.servers": broker})
    admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])[topic].result(15)

    def topic_ready():
        metadata = admin.list_topics(timeout=5).topics.get(topic)
        return metadata and not metadata.error and all(part.leader >= 0 for part in metadata.partitions.values())

    eventually(topic_ready)
    yield config, topic
    admin.delete_topics([topic])[topic].result(15)


def publish(kafka, *payloads):
    """Publish to the same partition so processing order is observable."""
    config, topic = kafka
    producer = Producer({"bootstrap.servers": config["bootstrap.servers"]})
    errors = []

    def delivered(error, message):
        if error is not None:
            errors.append(error)

    for payload in payloads:
        if isinstance(payload, dict):
            payload = json.dumps(payload).encode()
        producer.produce(topic, payload, partition=0, on_delivery=delivered)
    assert producer.flush(10) == 0
    assert not errors


def offsets(kafka):
    """Read the actual committed position of each partition."""
    config, topic = kafka
    client = Consumer(config)
    try:
        parts = [TopicPartition(topic, n) for n in range(2)]
        return [part.offset for part in client.committed(parts, timeout=5)]
    finally:
        client.close()


def initialize(kafka):
    """Run the same explicit initialization used in deployment."""
    config, topic = kafka
    client = Consumer(config)
    try:
        consumer.initialize_offsets(client, topic)
    finally:
        client.close()


@contextmanager
def listening(engine, kafka, caplog):
    """Run the consumer on another thread and wait for assignment."""
    config, topic = kafka
    stop = Event()
    caplog.set_level(logging.INFO, logger="tgcn_web.consumer")
    caplog.clear()

    def run():
        client = Consumer(config)
        try:
            consumer.consume(client, engine, stop, topic)
        finally:
            client.close()

    with ThreadPoolExecutor(1) as executor:
        future = executor.submit(run)

        def ready():
            if future.done():
                future.result()
            return f"listening topic={topic}" in caplog.text

        try:
            eventually(ready)
            yield future
        finally:
            stop.set()
            future.result(15)


def block_insert(engine, table):
    """Make PostgreSQL reject inserts with a retryable database error."""
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE FUNCTION retry_write() RETURNS trigger LANGUAGE plpgsql AS
            $$ BEGIN RAISE EXCEPTION 'injected database error' USING ERRCODE = '55P03'; END; $$
        """))
        connection.execute(text(f"""
            CREATE TRIGGER retry_write BEFORE INSERT ON {table}
            FOR EACH ROW EXECUTE FUNCTION retry_write()
        """))


def unblock_insert(engine, table):
    """Restore the database before the next retry."""
    with engine.begin() as connection:
        connection.execute(text(f"DROP TRIGGER retry_write ON {table}"))


def test_fresh_group_starts_at_end_and_restart_resumes(engine, kafka, caplog):
    publish(kafka, source(1))
    initialize(kafka)
    assert offsets(kafka) == [1, 0]
    with pytest.raises(consumer.OffsetError, match="already has committed"):
        initialize(kafka)
    with listening(engine, kafka, caplog):
        publish(kafka, source(2))
        eventually(lambda: offsets(kafka) == [2, 0])
    publish(kafka, source(3))
    with listening(engine, kafka, caplog):
        eventually(lambda: offsets(kafka) == [3, 0])
    assert [row["external_id"] for row in rows(engine, "circulars")] == [2, 3]


@pytest.mark.parametrize("invalid", [False, True])
def test_normal_start_refuses_missing_or_invalid_offsets(engine, kafka, invalid):
    config, topic = kafka
    client = Consumer(config)
    try:
        if invalid:
            parts = [TopicPartition(topic, 0, 100), TopicPartition(topic, 1, 0)]
            client.assign(parts)
            client.commit(offsets=parts, asynchronous=False)
        with pytest.raises(consumer.OffsetError, match="missing or invalid offset"):
            consumer.consume(client, engine, Event(), topic)
    finally:
        client.close()


def test_database_failure_holds_offset_and_retries_valid_record(engine, kafka, caplog):
    initialize(kafka)
    block_insert(engine, "jobs")
    with listening(engine, kafka, caplog):
        publish(kafka, source())
        eventually(lambda: "injected database error" in caplog.text)
        assert offsets(kafka) == [0, 0]
        assert not rows(engine, "circulars")
        assert not rows(engine, "jobs")
        unblock_insert(engine, "jobs")
        eventually(lambda: offsets(kafka) == [1, 0])
    assert len(rows(engine, "circulars")) == len(rows(engine, "jobs")) == 1


def test_malformed_record_is_saved_before_following_record(engine, kafka, caplog):
    initialize(kafka)
    raw = b"invalid JSON"
    with listening(engine, kafka, caplog):
        publish(kafka, raw, source())
        eventually(lambda: offsets(kafka) == [2, 0])
    rejection, = rows(engine, "rejected_records")
    assert (rejection["topic"], rejection["partition"], rejection["offset"], rejection["payload"]) == (
        kafka[1], 0, 0, raw,
    )
    assert "JSON" in rejection["reason"]
    assert len(rows(engine, "circulars")) == len(rows(engine, "jobs")) == 1
    assert "partition=0 offset=0 reason=" in caplog.text


def test_conflicting_record_is_rejected_without_changing_revision_or_job(engine, kafka, caplog):
    initialize(kafka)
    with listening(engine, kafka, caplog):
        publish(kafka, source())
        eventually(lambda: offsets(kafka) == [1, 0])
        before = rows(engine, "circulars"), rows(engine, "jobs")
        publish(kafka, source(subject="changed"))
        eventually(lambda: offsets(kafka) == [2, 0])
    assert (rows(engine, "circulars"), rows(engine, "jobs")) == before
    assert "subject" in rows(engine, "rejected_records")[0]["reason"]


def test_rejection_write_retries_and_replays_after_commit_gap(engine, kafka, caplog, monkeypatch):
    initialize(kafka)
    block_insert(engine, "rejected_records")

    def crash(*args):
        raise RuntimeError("crash before Kafka commit")

    with monkeypatch.context() as patch:
        patch.setattr(consumer, "_commit", crash)
        with pytest.raises(RuntimeError, match="crash before Kafka commit"):
            with listening(engine, kafka, caplog) as future:
                publish(kafka, b"invalid")
                eventually(lambda: "injected database error" in caplog.text)
                assert offsets(kafka) == [0, 0]
                assert not rows(engine, "rejected_records")
                unblock_insert(engine, "rejected_records")
                future.result(15)

    before = rows(engine, "rejected_records")
    assert len(before) == 1
    assert offsets(kafka) == [0, 0]
    with listening(engine, kafka, caplog):
        eventually(lambda: offsets(kafka) == [1, 0])
    assert rows(engine, "rejected_records") == before
    assert not rows(engine, "jobs")


def test_repeat_delivery_and_backfilled_revision_do_not_enqueue(engine, kafka, caplog, files):
    backfill.insert(engine, *files([source(122)], [output(122)]))
    initialize(kafka)
    with listening(engine, kafka, caplog):
        publish(kafka, source(), source(), source(122))
        eventually(lambda: offsets(kafka) == [3, 0])
    assert len(rows(engine, "circulars")) == 2
    job, = rows(engine, "jobs")
    revision = next(row for row in rows(engine, "circulars") if row["external_id"] == 121)
    assert job["circular_id"] == revision["id"]
