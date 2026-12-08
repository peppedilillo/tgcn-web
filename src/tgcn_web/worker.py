"""Take queued revisions, parse them, and publish completed results.

A job moves from pending to running, then to done or failed. A temporary
parser failure can return it to pending with a delay before the next attempt.

A claim gives one worker a limited time to finish a job. Regular renewals
(heartbeats) extend that time while the parser runs in a separate thread.
If the worker disappears, another worker can recover the expired claim.
The attempt number prevents an old worker from saving a late result.

Each database operation uses a short transaction. The parser never holds a
database connection. Completion saves the result, adds a stream event, and
marks the job done in one transaction, so readers see all three together.
"""

from collections.abc import Callable
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass
import logging
from threading import Event
from threading import Thread
from time import monotonic

import openai
from sqlalchemy import Connection
from sqlalchemy import Engine
from sqlalchemy import text
from sqlalchemy.exc import DataError
from sqlalchemy.exc import DBAPIError
from tgcn import Circular
from tgcn import TypedCircular
from tgcn.llm import ModelOutputError

from .db import temporary_database_error
from .records import log_transition
from .records import Revision
from .records import store_parse

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class QueueSettings:
    """Timing and attempt limits for workers sharing a queue.

    Attributes:
        max_attempts: Total attempts allowed, including the first one.
        lease_seconds: Time a claim remains valid without renewal.
        heartbeat_seconds: Time between renewals; keep below lease_seconds.
        retry_seconds: Delay after the first failed attempt. Each later
            failure doubles this delay.
        poll_seconds: Wait between queue checks and database retries.
    """

    max_attempts: int = 3
    lease_seconds: float = 120
    heartbeat_seconds: float = 30
    retry_seconds: float = 30
    poll_seconds: float = 1


@dataclass(frozen=True)
class Job:
    """The revision to parse and the attempt that claimed it.

    Attributes:
        id: Database job ID.
        circular_id: Database revision ID, not NASA's circular ID.
        attempts: Attempt number assigned when the job was claimed.
        revision: Saved source data for this exact revision.
    """

    id: int
    circular_id: int
    attempts: int
    revision: Revision


@contextmanager
def _transaction(engine: Engine):
    """Bound database waits so the worker can renew its claim or stop."""
    with engine.begin() as connection:
        connection.execute(text("SET LOCAL lock_timeout = '2s'"))
        connection.execute(text("SET LOCAL statement_timeout = '10s'"))
        yield connection


def _log(job: Job, status: str, *, error=None, retry_at=None) -> None:
    """Log a transition for a loaded job."""
    log_transition(
        job.id, job.revision.external_id, job.revision.version, job.attempts, status, error=error, retry_at=retry_at
    )


def _load_job(connection: Connection, job_id: int, circular_id: int, attempts: int) -> Job:
    """Load the immutable revision associated with a job."""
    source = (
        connection.execute(
            text("""
        SELECT external_id AS "circularId", version, event_id AS "eventId",
               subject, body, submitter, created_on AS "createdOn"
        FROM circulars WHERE id = :id
    """),
            {"id": circular_id},
        )
        .mappings()
        .one()
    )
    return Job(job_id, circular_id, attempts, Revision.model_validate(source))


def _fail_locked(connection: Connection, job: Job, error: str, retry: bool, settings: QueueSettings):
    """Update an already locked job to failed or schedule its next attempt."""
    retry = retry and job.attempts < settings.max_attempts
    return connection.execute(
        text("""
        UPDATE jobs
        SET status = :status, last_error = :error, claim_expires_at = NULL,
            next_attempt_at = CASE WHEN :retry THEN clock_timestamp() + :delay * interval '1 second' END
        WHERE id = :id
        RETURNING status, next_attempt_at
    """),
        {
            "id": job.id,
            "status": "pending" if retry else "failed",
            "error": error,
            "retry": retry,
            "delay": settings.retry_seconds * 2 ** (job.attempts - 1),
        },
    ).one()


def recover_expired(engine: Engine, settings: QueueSettings) -> bool:
    """Count one expired claim as a failed attempt.

    Schedule a retry if attempts remain; otherwise mark the job failed.
    The attempt was already counted when claimed, so do not increment it.

    Args:
        engine: Shared database connection pool.
        settings: Attempt limit and retry delay.

    Returns:
        True if a claim was recovered.
    """
    error = "claim expired before the worker recorded an outcome"
    with _transaction(engine) as connection:
        row = connection.execute(text("""
            SELECT id, circular_id, attempts FROM jobs
            WHERE status = 'running' AND claim_expires_at <= clock_timestamp()
            ORDER BY claim_expires_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
        """)).one_or_none()
        if row is None:
            return False
        job = _load_job(connection, *row)
        status, retry_at = _fail_locked(connection, job, error, True, settings)
    _log(job, status, error=error, retry_at=retry_at)
    return True


def claim(engine: Engine, settings: QueueSettings) -> Job | None:
    """Claim a job before starting the parser.

    Args:
        engine: Shared database connection pool.
        settings: Duration of the new claim.

    Returns:
        The claimed job, or None if no job is ready to claim.
    """
    with _transaction(engine) as connection:
        # Skip jobs another worker has locked instead of waiting for them.
        row = connection.execute(
            text("""
            WITH due AS (
                SELECT id FROM jobs
                WHERE status = 'pending' AND next_attempt_at <= clock_timestamp()
                ORDER BY next_attempt_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE jobs SET status = 'running', attempts = attempts + 1,
                claim_expires_at = clock_timestamp() + :lease * interval '1 second',
                next_attempt_at = NULL
            FROM due WHERE jobs.id = due.id
            RETURNING jobs.id, circular_id, attempts
        """),
            {"lease": settings.lease_seconds},
        ).one_or_none()
        if row is None:
            return None
        job = _load_job(connection, *row)
    _log(job, "running")
    return job


def _lock_current(connection: Connection, job: Job) -> bool:
    """Check that this attempt still owns the job."""
    # The same job can be running again under a newer attempt number.
    params = {"id": job.id, "attempts": job.attempts}
    locked = connection.execute(
        text("""
        SELECT id FROM jobs
        WHERE id = :id AND status = 'running' AND attempts = :attempts
        FOR UPDATE
    """),
        params,
    ).scalar_one_or_none()
    if locked is None:
        return False
    # The claim may have expired while we waited for the lock.
    return connection.execute(
        text("""
        SELECT claim_expires_at > clock_timestamp() FROM jobs WHERE id = :id
    """),
        params,
    ).scalar_one()


def renew(engine: Engine, job: Job, settings: QueueSettings) -> bool:
    """Give this attempt more time to finish.

    Args:
        engine: Shared database connection pool.
        job: The attempt whose claim should be extended.
        settings: Duration of the renewed claim.

    Returns:
        True if the claim was extended. False if this attempt lost it.
    """
    with _transaction(engine) as connection:
        if not _lock_current(connection, job):
            return False
        connection.execute(
            text("""
            UPDATE jobs SET claim_expires_at = clock_timestamp() + :lease * interval '1 second'
            WHERE id = :id
        """),
            {"id": job.id, "lease": settings.lease_seconds},
        )
    return True


def complete(engine: Engine, job: Job, tcircular: TypedCircular) -> bool:
    """Save the typed circular, publish its position, and mark the job done together.

    Args:
        engine: Shared database connection pool.
        job: The attempt that produced the typed circular.
        tcircular: Typed circular for this job's circular and revision.

    Returns:
        False if this attempt lost its claim. Otherwise, True.

    Raises:
        ValueError: The typed circular names a different circular or revision,
            or its parse ID conflicts with an existing result.
    """
    if (tcircular.info.circularId, tcircular.info.circular_version) != (job.revision.external_id, job.revision.version):
        raise ValueError("typed circular does not match the claimed revision's circular ID or version")
    payload = tcircular.to_json()
    with _transaction(engine) as connection:
        # Assign stream IDs in commit order. A sequence alone could let a
        # later ID commit first, causing clients to skip the earlier event.
        connection.execute(text("LOCK TABLE stream_events IN SHARE ROW EXCLUSIVE MODE"))
        # The claim can expire while waiting for the publication lock.
        if not _lock_current(connection, job):
            return False
        parsed_row_id = store_parse(connection, job.circular_id, tcircular, payload)
        connection.execute(
            text("""
            INSERT INTO stream_events (id, parse_id)
            SELECT COALESCE(MAX(id), 0) + 1, :parse_id FROM stream_events
        """),
            {"parse_id": parsed_row_id},
        )
        connection.execute(
            text("""
            UPDATE jobs SET status = 'done', claim_expires_at = NULL WHERE id = :id
        """),
            {"id": job.id},
        )
    _log(job, "done")
    return True


def fail(engine: Engine, job: Job, error: Exception, settings: QueueSettings) -> bool:
    """Save the error and schedule another attempt if the job can retry.

    Connection failures, invalid model output, and selected HTTP errors can
    retry within the attempt limit. Other parser errors mark the job failed.

    Args:
        engine: Shared database connection pool.
        job: The attempt that failed.
        error: Parser or result-validation error to record.
        settings: Attempt limit and retry delay.

    Returns:
        True if the error was saved. False if this attempt lost its claim.
    """
    # Error messages can contain characters PostgreSQL text cannot store.
    message = f"{type(error).__name__}: {error}".replace("\x00", "\\x00")
    message = message.encode("utf-8", errors="backslashreplace").decode("utf-8")
    retry = isinstance(error, (openai.APIConnectionError, ModelOutputError)) or (
        isinstance(error, openai.APIStatusError) and (error.status_code in {408, 409, 429} or error.status_code >= 500)
    )
    with _transaction(engine) as connection:
        if not _lock_current(connection, job):
            return False
        status, retry_at = _fail_locked(connection, job, message, retry, settings)
    _log(job, status, error=message, retry_at=retry_at)
    return True


def _keep_claim(engine: Engine, job: Job, settings: QueueSettings, stop: Event) -> bool:
    """Retry renewal after a temporary database error unless asked to stop."""
    while True:
        try:
            return renew(engine, job, settings)
        except DBAPIError as error:
            if not temporary_database_error(error):
                raise
            logger.warning("database error renewing job_id=%s attempt=%s: %s", job.id, job.attempts, error)
            if stop.wait(settings.poll_seconds):
                return False


def _save_outcome(
    engine: Engine, job: Job, result: Future[TypedCircular], settings: QueueSettings, stop: Event
) -> None:
    """Retry the database write without running the parser again."""
    try:
        tcircular = result.result()
        parse_error = None
    except Exception as error:
        tcircular = None
        parse_error = error
    while True:
        try:
            if parse_error is not None:
                saved = fail(engine, job, parse_error, settings)
            else:
                try:
                    saved = complete(engine, job, tcircular)
                except (ValueError, DataError) as error:
                    # A result we cannot store is a job failure, not a reason
                    # to keep retrying the same database write.
                    parse_error = error
                    continue
            if not saved:
                logger.warning("claim lost for job_id=%s attempt=%s", job.id, job.attempts)
            return
        except DBAPIError as database_error:
            if not temporary_database_error(database_error):
                raise
            logger.warning("database error saving job_id=%s attempt=%s: %s", job.id, job.attempts, database_error)
            if stop.wait(settings.poll_seconds):
                return
            if not _keep_claim(engine, job, settings, stop):
                logger.warning("claim lost for job_id=%s attempt=%s", job.id, job.attempts)
                return


def _parse_revision(parse: Callable[[Circular], TypedCircular], revision: Revision) -> TypedCircular:
    """Check that the publication date is usable before calling the parser."""
    circular = revision.to_circular()
    _ = circular.date  # The parser needs the publication year to resolve dates.
    return parse(circular)


def run_worker(
    engine: Engine, parse: Callable[[Circular], TypedCircular], stop: Event, settings: QueueSettings = QueueSettings()
) -> None:
    """Process jobs one at a time while renewing their claims.

    Stopping during parsing leaves the claim to expire for later recovery.
    Losing a claim during parsing ends the loop and discards any late result.
    Temporary database failures retry, while other database errors propagate.

    Args:
        engine: Connection pool owned and closed by the caller.
        parse: Function that turns a circular into a typed circular.
        stop: Set this event to request shutdown without waiting for parsing.
        settings: Claim timing, retry delays, and attempt limit.
    """
    while not stop.is_set():
        try:
            recover_expired(engine, settings)
            job = claim(engine, settings)
        except DBAPIError as error:
            if not temporary_database_error(error):
                raise
            logger.warning("database error polling jobs: %s", error)
            stop.wait(settings.poll_seconds)
            continue
        if job is None:
            stop.wait(settings.poll_seconds)
            continue

        result: Future[TypedCircular] = Future()
        # Parsing has no database access. A stuck call must not prevent exit.
        Thread(target=_run_parse, args=(parse, job.revision, result), daemon=True, name="parser").start()
        heartbeat_at = monotonic() + settings.heartbeat_seconds
        while not result.done():
            if stop.wait(min(settings.poll_seconds, max(0, heartbeat_at - monotonic()))):
                return
            if monotonic() >= heartbeat_at:
                if not _keep_claim(engine, job, settings, stop):
                    logger.warning("claim lost for job_id=%s attempt=%s", job.id, job.attempts)
                    return
                heartbeat_at = monotonic() + settings.heartbeat_seconds
        _save_outcome(engine, job, result, settings, stop)


def _run_parse(parse: Callable[[Circular], TypedCircular], revision: Revision, result: Future[TypedCircular]) -> None:
    """Deliver a parser outcome without letting its thread own database state."""
    try:
        result.set_result(_parse_revision(parse, revision))
    except BaseException as error:
        result.set_exception(error)
