"""Claim and parse circular revisions from the PostgreSQL queue."""

from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import wait
from dataclasses import dataclass
import logging
from threading import Event

import openai
from sqlalchemy import Connection
from sqlalchemy import Engine
from sqlalchemy import text
from sqlalchemy.exc import DataError
from sqlalchemy.exc import DBAPIError
from tgcn import Circular
from tgcn import Output
from tgcn.llm import ModelOutputError

from .db import temporary_database_error
from .records import log_transition
from .records import Revision
from .records import store_parse

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class QueueSettings:
    """Timing and attempt limits for workers sharing a queue."""

    max_attempts: int = 3
    lease_seconds: float = 120
    heartbeat_seconds: float = 30
    retry_seconds: float = 30
    poll_seconds: float = 1


@dataclass(frozen=True)
class Job:
    """The revision to parse and the attempt that claimed it."""

    id: int
    circular_id: int
    attempts: int
    revision: Revision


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

    Returns:
        True if a claim was recovered.
    """
    error = "claim expired before the worker recorded an outcome"
    with engine.begin() as connection:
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

    Returns:
        The claimed job, or None if no job is ready to claim.
    """
    with engine.begin() as connection:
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

    Returns:
        True if the claim was extended. False if this attempt lost it.
    """
    with engine.begin() as connection:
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


def complete(engine: Engine, job: Job, output: Output) -> bool:
    """Save the output and mark the job done in the same transaction.

    Returns:
        False if this attempt lost its claim. Otherwise, True.

    Raises:
        ValueError: The output names a different circular or revision, or its
            parse ID conflicts with an existing result.
    """
    if (output.info.circularId, output.info.circular_version) != (job.revision.external_id, job.revision.version):
        raise ValueError("parser output circular ID or version does not match the claimed revision")
    payload = output.to_json()
    with engine.begin() as connection:
        if not _lock_current(connection, job):
            return False
        store_parse(connection, job.circular_id, output, payload)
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

    Returns:
        True if the error was saved. False if this attempt lost its claim.
    """
    message = f"{type(error).__name__}: {error}".replace("\x00", "\\x00")
    message = message.encode("utf-8", errors="backslashreplace").decode("utf-8")
    retry = isinstance(error, (openai.APIConnectionError, ModelOutputError)) or (
        isinstance(error, openai.APIStatusError) and (error.status_code in {408, 409, 429} or error.status_code >= 500)
    )
    with engine.begin() as connection:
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


def _persist(engine: Engine, job: Job, result: Future[Output], settings: QueueSettings) -> bool:
    """Record a finished parser call under its original claim."""
    try:
        output = result.result()
    except Exception as error:
        return fail(engine, job, error, settings)
    try:
        return complete(engine, job, output)
    except (ValueError, DataError) as error:
        return fail(engine, job, error, settings)


def _save_outcome(engine: Engine, job: Job, result: Future[Output], settings: QueueSettings, stop: Event) -> None:
    """Retry the database write without running the parser again."""
    while True:
        try:
            saved = _persist(engine, job, result, settings)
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


def _parse_revision(parse: Callable[[Circular], Output], revision: Revision) -> Output:
    """Check that the publication date is usable before calling the parser."""
    circular = revision.to_circular()
    _ = circular.date  # Normalization needs the publication year.
    return parse(circular)


def run_worker(
    engine: Engine, parse: Callable[[Circular], Output], stop: Event, settings: QueueSettings = QueueSettings()
) -> None:
    """Run a worker until asked to stop, renewing claims during parser calls."""
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="parser") as executor:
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

            result = executor.submit(_parse_revision, parse, job.revision)
            while not wait([result], timeout=settings.heartbeat_seconds, return_when=FIRST_COMPLETED).done:
                if not _keep_claim(engine, job, settings, stop):
                    logger.warning("claim lost for job_id=%s attempt=%s", job.id, job.attempts)
                    wait([result])
                    break
            else:
                _save_outcome(engine, job, result, settings, stop)
