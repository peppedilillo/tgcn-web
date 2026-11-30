"""Consume NASA GCN Circulars and queue newly seen revisions."""

from collections.abc import Callable
from dataclasses import dataclass
import logging
import os
from threading import Event
from time import monotonic, sleep

from confluent_kafka import OFFSET_INVALID, Consumer, KafkaError, KafkaException, TopicPartition
from pydantic import ValidationError
from sqlalchemy import Engine, text
from sqlalchemy.exc import DBAPIError

from .db import temporary_database_error
from .records import Revision, store_revision
from .worker import log_transition

logger = logging.getLogger(__name__)
TOPIC = "gcn.circulars"
POLL_RETRY_WINDOW = 60
COORDINATOR_ERRORS = {
    KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
    KafkaError.COORDINATOR_NOT_AVAILABLE,
    KafkaError.NOT_COORDINATOR,
}


class OffsetError(RuntimeError):
    """The consumer group needs operator intervention before ingestion."""


class Reconnect(RuntimeError):
    """The Kafka session should be rebuilt from broker offsets."""


@dataclass(frozen=True)
class Record:
    """One Kafka record and its original payload."""

    topic: str
    partition: int
    offset: int
    payload: bytes | None


def kafka_config() -> dict:
    """Build the Kafka client configuration from the consumer environment."""
    protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    config = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.gcn.nasa.gov:9092"),
        "group.id": _required("KAFKA_GROUP_ID"),
        "security.protocol": protocol,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "error",
        "allow.auto.create.topics": False,
        "group.protocol": "classic",
        "partition.assignment.strategy": "range",
        "socket.timeout.ms": 10000,
    }
    if protocol == "SASL_SSL":
        config.update({
            "sasl.mechanisms": "OAUTHBEARER",
            "sasl.oauthbearer.method": "oidc",
            "sasl.oauthbearer.token.endpoint.url": "https://auth.gcn.nasa.gov/oauth2/token",
            "sasl.oauthbearer.client.id": _required("GCN_CLIENT_ID"),
            "sasl.oauthbearer.client.secret": _required("GCN_CLIENT_SECRET"),
        })
    return config


def _required(name: str) -> str:
    """Read a required Kafka environment value."""
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"set {name} before starting the consumer")
    return value


def _partitions(client: Consumer, topic: str) -> list[TopicPartition]:
    """Get the full current partition list for a topic."""
    metadata = client.list_topics(topic, timeout=10).topics.get(topic)
    if metadata is None or metadata.error or not metadata.partitions:
        raise RuntimeError(f"cannot get Kafka partitions for {topic}: {metadata and metadata.error}")
    return [TopicPartition(topic, number) for number in sorted(metadata.partitions)]


def _committed(client: Consumer, partitions: list[TopicPartition]) -> list[TopicPartition]:
    """Fetch committed positions and check per-partition errors."""
    deadline = monotonic() + 15
    while True:
        try:
            offsets = client.committed(partitions, timeout=5)
            for position in offsets:
                if position.error:
                    raise KafkaException(position.error)
            return offsets
        except KafkaException as error:
            if error.args[0].code() not in COORDINATOR_ERRORS or monotonic() >= deadline:
                raise
            logger.info("waiting for Kafka group coordinator: %s", error)
            sleep(0.25)


def _commit(client: Consumer, offsets: list[TopicPartition]) -> None:
    """Write exact next offsets and raise on a per-partition failure."""
    committed = client.commit(offsets=offsets, asynchronous=False)
    for position in committed:
        if position.error:
            raise KafkaException(position.error)


def initialize_offsets(client: Consumer, topic: str = TOPIC) -> None:
    """Commit a fresh group's starting offsets at the end of each partition."""
    partitions = _partitions(client, topic)
    if any(position.offset != OFFSET_INVALID for position in _committed(client, partitions)):
        raise OffsetError(f"{topic}: the group already has committed offsets; use normal startup or recover offsets")
    end = [
        TopicPartition(topic, part.partition, client.get_watermark_offsets(part, timeout=10)[1])
        for part in partitions
    ]
    client.assign(end)
    _commit(client, end)
    expected = {position.partition: position.offset for position in end}
    actual = {position.partition: position.offset for position in _committed(client, _partitions(client, topic))}
    if expected != actual:
        raise OffsetError(f"{topic}: starting offsets could not be verified; inspect group offsets before resuming")
    logger.info("initialized topic=%s offsets=%s", topic, expected)


def _validate_offsets(client: Consumer, partitions: list[TopicPartition]) -> list[TopicPartition]:
    """Require every committed position to be in its partition's available range."""
    offsets = _committed(client, partitions)
    for position in offsets:
        low, high = client.get_watermark_offsets(position, timeout=10)
        if not low <= position.offset <= high:
            raise OffsetError(
                f"topic={position.topic} partition={position.partition} committed_offset={position.offset} "
                f"available_offsets=[{low}, {high}]: missing or invalid offset; recover the gap before resuming"
            )
    return offsets


def _validation_reason(error: Exception) -> str:
    """Describe malformed input without logging the payload in the reason."""
    if isinstance(error, ValidationError):
        return "; ".join(
            f"{'.'.join(map(str, issue['loc'])) or 'record'}: {issue['msg']}"
            for issue in error.errors(include_input=False, include_url=False)
        )
    return str(error)


def ingest(engine: Engine, record: Record) -> None:
    """Durably accept or reject a record in one database transaction."""
    coordinates = {"topic": record.topic, "partition": record.partition, "offset": record.offset}
    job_id = None
    with engine.begin() as connection:
        connection.execute(text("SET LOCAL statement_timeout = '10s'"))
        reason = connection.execute(text("""
            SELECT reason FROM rejected_records
            WHERE (topic, partition, "offset") = (:topic, :partition, :offset)
        """), coordinates).scalar_one_or_none()
        if reason is None:
            try:
                if record.payload is None:
                    raise ValueError("missing Kafka payload")
                revision = Revision.from_json(record.payload)
                revision_id, inserted = store_revision(connection, revision)
            except ValueError as error:
                reason = _validation_reason(error)
                connection.execute(text("""
                    INSERT INTO rejected_records (topic, partition, "offset", payload, reason)
                    VALUES (:topic, :partition, :offset, :payload, :reason)
                    ON CONFLICT (topic, partition, "offset") DO NOTHING
                """), coordinates | {"payload": record.payload, "reason": reason})
            else:
                if inserted:
                    job_id = connection.execute(text("""
                        INSERT INTO jobs (circular_id) VALUES (:id) RETURNING id
                    """), {"id": revision_id}).scalar_one()
    if reason is not None:
        logger.warning("rejected topic=%s partition=%s offset=%s reason=%s",
                       record.topic, record.partition, record.offset, reason)
    if job_id is not None:
        log_transition(job_id, revision.external_id, revision.version, 0, "pending")


def consume(client: Consumer, engine: Engine, stop: Event, topic: str = TOPIC) -> None:
    """Consume from validated committed offsets until stopped."""
    _validate_offsets(client, _partitions(client, topic))

    def assign(consumer: Consumer, partitions: list[TopicPartition]) -> None:
        offsets = _validate_offsets(consumer, partitions)
        consumer.assign(offsets)
        logger.info("listening topic=%s partitions=%s", topic, [offset.partition for offset in offsets])

    client.subscribe([topic], on_assign=assign)
    while not stop.is_set():
        message = client.poll(1)
        if message is None:
            continue
        if error := message.error():
            if error.code() in {KafkaError._AUTO_OFFSET_RESET, KafkaError.OFFSET_OUT_OF_RANGE}:
                raise OffsetError(
                    f"topic={topic} partition={message.partition()} offset={message.offset()}: "
                    f"{error}; recover the gap before resuming"
                )
            if error.code() == KafkaError._PARTITION_EOF:
                continue
            if error.retriable() or error.code() in {KafkaError._ALL_BROKERS_DOWN, KafkaError._TRANSPORT}:
                logger.warning("temporary Kafka poll error: %s", error)
                continue
            raise KafkaException(error)

        record = Record(message.topic(), message.partition(), message.offset(), message.value())
        deadline = monotonic() + POLL_RETRY_WINDOW
        while not stop.is_set():
            try:
                ingest(engine, record)
            except DBAPIError as error:
                if not temporary_database_error(error):
                    raise
                logger.warning("database error topic=%s partition=%s offset=%s: %s",
                               record.topic, record.partition, record.offset, error)
                if monotonic() >= deadline:
                    raise Reconnect("database retry window elapsed") from error
                stop.wait(1)
                continue
            try:
                _commit(client, [TopicPartition(record.topic, record.partition, record.offset + 1)])
            except KafkaException as error:
                raise Reconnect(
                    f"offset commit for {record.topic}/{record.partition}/{record.offset} failed"
                ) from error
            break


def run_consumer(factory: Callable[[], Consumer], engine: Engine, stop: Event) -> None:
    """Rebuild the client when a session needs to resume from broker offsets."""
    while not stop.is_set():
        client = factory()
        try:
            consume(client, engine, stop)
        except Reconnect as error:
            logger.warning("reconnecting Kafka consumer: %s", error, exc_info=True)
        finally:
            client.close()
        if not stop.is_set():
            stop.wait(1)
