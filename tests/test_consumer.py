"""Kafka offset and replay behavior with real Kafka and PostgreSQL."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import logging
import os
from threading import Event
from time import monotonic
from time import sleep
from uuid import uuid4

from confluent_kafka import Consumer
from confluent_kafka import Producer
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.admin import NewTopic
from conftest import make_tcircular
from conftest import rows
from conftest import source
import pytest
from sqlalchemy import text

from tgcn_web import backfill
from tgcn_web import consumer


def eventually(check, timeout=15):
    """Wait until the check passes, or fail the test when time runs out."""
    deadline = monotonic() + timeout
    while not check():
        if monotonic() >= deadline:
            pytest.fail("timed out waiting for consumer")
        sleep(0.05)


@pytest.fixture
def kafka():
    """Create a private topic and consumer group on the test Kafka server."""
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
    """Yield a running consumer after Kafka assigns it partitions.

    Waiting for the assignment log makes subsequent publishes predictable.
    Joining the thread on exit also surfaces errors raised by the consumer.
    """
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


@pytest.mark.parametrize(("saved", "gap"), [(2, "[2, 5)"), (consumer.OFFSET_INVALID, "unknown"), (20, "unknown")])
def test_unavailable_checkpoint_replays_retained_records(saved, gap, caplog):
    from unittest.mock import Mock

    client = Mock()
    parts = [TopicPartition("circulars", 0), TopicPartition("circulars", 1)]
    client.committed.return_value = [TopicPartition("circulars", 0, saved), TopicPartition("circulars", 1, 8)]
    client.get_watermark_offsets.return_value = (5, 10)

    positions = consumer._resume_offsets(client, parts)

    assert [part.offset for part in positions] == [5, 8]
    assert f"missing_offsets={gap} resuming_at=5" in caplog.text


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
    (rejection,) = rows(engine, "rejected_records")
    assert (rejection["topic"], rejection["partition"], rejection["offset"], rejection["payload"]) == (
        kafka[1],
        0,
        0,
        raw,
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
    backfill.insert(engine, *files([source(122)], [make_tcircular(122)]))
    initialize(kafka)
    with listening(engine, kafka, caplog):
        publish(kafka, source(), source(), source(122))
        eventually(lambda: offsets(kafka) == [3, 0])
    assert len(rows(engine, "circulars")) == 2
    (job,) = rows(engine, "jobs")
    revision = next(row for row in rows(engine, "circulars") if row["external_id"] == 121)
    assert job["circular_id"] == revision["id"]


def test_decoder_depth_error_is_rejected_before_next_record(engine, kafka, caplog, monkeypatch):
    initialize(kafka)
    original = json.loads

    def decode(payload, **kwargs):
        if payload == "depth-limit":
            raise RecursionError
        return original(payload, **kwargs)

    monkeypatch.setattr(json, "loads", decode)
    with listening(engine, kafka, caplog):
        publish(kafka, b"depth-limit", source())
        eventually(lambda: offsets(kafka) == [2, 0])
    (rejection,) = rows(engine, "rejected_records")
    assert rejection["offset"] == 0 and "nesting" in rejection["reason"]
    assert len(rows(engine, "jobs")) == 1


def test_temporary_subscription_failure_reopens_session():
    from unittest.mock import Mock

    from confluent_kafka import KafkaError
    from confluent_kafka import KafkaException

    first, second = Mock(), Mock()
    first.subscribe.side_effect = KafkaException(KafkaError(KafkaError._TRANSPORT))
    stop = Event()

    def finish(*args, **kwargs):
        stop.set()
        raise consumer.OffsetError("operator recovery required")

    second.subscribe.side_effect = finish
    with pytest.raises(consumer.OffsetError):
        consumer.run_consumer(iter([first, second]).__next__, None, stop)
    first.close.assert_called_once()
    second.close.assert_called_once()


def test_permanent_commit_error_stops_session(monkeypatch):
    from unittest.mock import Mock

    from confluent_kafka import KafkaError
    from confluent_kafka import KafkaException

    client = Mock()
    monkeypatch.setattr(consumer, "_partitions", lambda *args: [])
    monkeypatch.setattr(consumer, "_resume_offsets", lambda *args: [])
    monkeypatch.setattr(consumer, "ingest", Mock())
    client.poll.return_value.error.return_value = None
    client.poll.return_value.offset.return_value = 0
    client.poll.return_value.partition.return_value = 0
    client.poll.return_value.topic.return_value = "circulars"
    client.commit.side_effect = KafkaException(KafkaError(KafkaError.GROUP_AUTHORIZATION_FAILED))
    with pytest.raises(KafkaException):
        consumer.run_consumer(iter([client]).__next__, None, Event())
    client.commit.assert_called_once()


@pytest.mark.parametrize("partition_error", [False, True])
def test_waiting_coordinator_commit_reopens_session(monkeypatch, partition_error):
    from unittest.mock import Mock

    from confluent_kafka import KafkaError
    from confluent_kafka import KafkaException

    first, second = Mock(), Mock()
    stop = Event()
    monkeypatch.setattr(stop, "wait", Mock())
    monkeypatch.setattr(consumer, "_partitions", lambda *args: [])
    monkeypatch.setattr(consumer, "_resume_offsets", lambda *args: [])
    ingest = Mock()
    monkeypatch.setattr(consumer, "ingest", ingest)
    first.poll.return_value.error.return_value = None
    first.poll.return_value.offset.return_value = 0
    first.poll.return_value.partition.return_value = 0
    first.poll.return_value.topic.return_value = "circulars"
    error = KafkaError(KafkaError._WAIT_COORD)
    assert not error.retriable()
    if partition_error:
        first.commit.return_value = [Mock(error=error)]
    else:
        first.commit.side_effect = KafkaException(error)

    def finish(timeout):
        stop.set()

    second.poll.side_effect = finish
    factory = Mock(side_effect=[first, second])
    consumer.run_consumer(factory, None, stop)
    assert factory.call_count == 2
    ingest.assert_called_once()
    assert first.commit.call_args.kwargs["offsets"][0].offset == 1
    first.close.assert_called_once()
    second.close.assert_called_once()


@pytest.mark.parametrize(
    "jitter, expected",
    [
        (0, [0.5, 1, 2, 4, 8, 15, 15]),
        (1, [1, 2, 4, 8, 16, 30, 30]),
    ],
)
def test_repeated_failures_back_off_with_capped_jitter(monkeypatch, jitter, expected):
    from unittest.mock import Mock

    stop = Mock(spec=Event)
    stop.is_set.return_value = False
    delays = []

    def wait(delay):
        delays.append(delay)
        if len(delays) == len(expected):
            stop.is_set.return_value = True

    stop.wait.side_effect = wait
    monkeypatch.setattr(consumer, "consume", Mock(side_effect=consumer.Reconnect("unavailable")))
    monkeypatch.setattr(consumer, "monotonic", lambda: 0)
    monkeypatch.setattr(consumer, "uniform", lambda low, high: low + (high - low) * jitter)
    client = Mock()
    consumer.run_consumer(lambda: client, None, stop)
    assert delays == expected
    assert client.close.call_count == len(expected)


def test_reconnect_delay_resets_after_a_stable_session(monkeypatch):
    from unittest.mock import Mock

    stop = Mock(spec=Event)
    stop.is_set.return_value = False
    delays = []

    def wait(delay):
        delays.append(delay)
        if len(delays) == 3:
            stop.is_set.return_value = True

    stop.wait.side_effect = wait
    monkeypatch.setattr(consumer, "consume", Mock(side_effect=consumer.Reconnect("unavailable")))
    monkeypatch.setattr(consumer, "monotonic", Mock(side_effect=[0, 0, 1, 1, 2, 62]))
    monkeypatch.setattr(consumer, "uniform", lambda low, high: high)
    consumer.run_consumer(Mock(), None, stop)
    assert delays == [1, 2, 1]


def test_stop_during_reconnect_wait_prevents_another_session(monkeypatch):
    from unittest.mock import Mock

    stop = Event()
    monkeypatch.setattr(stop, "wait", Mock(side_effect=lambda timeout: stop.set()))
    monkeypatch.setattr(consumer, "consume", Mock(side_effect=consumer.Reconnect("unavailable")))
    client = Mock()
    factory = Mock(return_value=client)
    consumer.run_consumer(factory, None, stop)
    factory.assert_called_once()
    client.close.assert_called_once()
    stop.wait.assert_called_once()


def test_stop_during_ingestion_commits_before_closing(monkeypatch):
    from unittest.mock import Mock

    stop = Event()
    client = Mock()
    monkeypatch.setattr(consumer, "_partitions", lambda *args: [])
    monkeypatch.setattr(consumer, "_resume_offsets", lambda *args: [])
    monkeypatch.setattr(consumer, "ingest", Mock(side_effect=lambda *args: stop.set()))
    client.poll.return_value.error.return_value = None
    client.poll.return_value.offset.return_value = 5
    client.poll.return_value.partition.return_value = 0
    client.poll.return_value.topic.return_value = "circulars"
    client.commit.return_value = []
    consumer.run_consumer(lambda: client, None, stop)
    client.commit.assert_called_once()
    assert client.commit.call_args.kwargs["offsets"][0].offset == 6
    assert [call[0] for call in client.method_calls][-2:] == ["commit", "close"]
