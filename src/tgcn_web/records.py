"""Shared validation and storage rules for live ingestion and file imports.

A NASA ID plus revision number identifies source data that must not change.
A parser UUID identifies one result. Reusing either identifier is allowed
only when the stored values match; conflicts never overwrite earlier data.

Storage functions use the caller's transaction and do not commit it. This
lets the consumer save a revision with its job, and the worker save a result
with its stream event. Backfill uses the same rules for its whole import.
"""

from dataclasses import dataclass
from decimal import Decimal
import json
import logging
from typing import Annotated

from pydantic import AfterValidator
from pydantic import BaseModel
from pydantic import Field
from sqlalchemy import Connection
from sqlalchemy import text
from tgcn import Circular
from tgcn import TypedCircular

logger = logging.getLogger(__name__)

BIGINT_MAX = 2**63 - 1
type Natural = Annotated[int, Field(strict=True, ge=0, le=BIGINT_MAX)]


def _postgres_text(value: str) -> str:
    """Check that PostgreSQL can store the string."""
    if "\x00" in value:
        raise ValueError("a string may not contain NUL")
    value.encode("utf-8")
    return value


type SourceText = Annotated[str, Field(strict=True), AfterValidator(_postgres_text)]


def _reject_json_constant(value: str) -> None:
    """Reject nonstandard JSON numeric constants."""
    raise ValueError(f"{value} is not valid JSON")


class Revision(BaseModel):
    """The fields we keep from one NASA circular revision.

    Other source fields are ignored. Aliases accept NASA's JSON names while
    Python field names match the database columns.
    """

    external_id: Natural = Field(alias="circularId")
    """NASA circular ID, shared by all revisions of the same circular."""

    version: Natural = 1
    """NASA revision number; omitted source versions are treated as version 1."""

    event_id: SourceText | None = Field(default=None, alias="eventId")
    """NASA event ID used to group related circulars; may be absent."""

    subject: SourceText
    """Circular subject."""

    body: SourceText
    """Circular text."""

    submitter: SourceText
    """Circular submitter."""

    created_on: Annotated[int, Field(strict=True, ge=-(2**63), le=BIGINT_MAX, alias="createdOn")]
    """Publication time in milliseconds since the Unix epoch."""

    @classmethod
    def from_json(cls, payload: bytes) -> "Revision":
        """Validate the stored fields of a UTF-8 NASA circular.

        Args:
            payload: Original NASA circular JSON.

        Returns:
            The fields to store for the revision.

        Raises:
            ValueError: The bytes, JSON, or stored fields are invalid.
        """
        try:
            value = json.loads(payload.decode("utf-8"), parse_constant=_reject_json_constant)
        except RecursionError as error:
            raise ValueError("JSON exceeds the supported nesting depth") from error
        except json.JSONDecodeError as error:
            raise ValueError(f"invalid JSON: {error}") from error
        return cls.model_validate(value)

    def to_circular(self) -> Circular:
        """Create parser input using NASA's original field names.

        Returns:
            A tgcn Circular, including the saved revision number.
        """
        return Circular.model_validate(self.model_dump(by_alias=True))


class RevisionConflict(ValueError):
    """A stored revision has different source data."""


class ParseConflict(ValueError):
    """A parse UUID is already in use for a different revision or typed circular."""


@dataclass(frozen=True)
class _JsonNumber:
    """Wrap numbers so JSON true and 1 compare as different values."""

    value: Decimal

    @classmethod
    def parse(cls, raw: str) -> "_JsonNumber":
        """Read a JSON integer or decimal without losing precision."""
        return cls(Decimal(raw))


def _json_value(raw: str) -> object:
    """Read JSON for value comparison without rounding numbers."""
    return json.loads(raw, parse_int=_JsonNumber.parse, parse_float=_JsonNumber.parse)


def store_revision(connection: Connection, revision: Revision) -> tuple[int, bool]:
    """Insert a revision or check its stored fields.

    Args:
        connection: Active transaction using read committed isolation.
        revision: Validated NASA circular revision.

    Returns:
        The revision's database ID and whether this transaction inserted it.

    Raises:
        RevisionConflict: The same ID and version have different source data.
    """
    values = revision.model_dump()
    revision_id = connection.execute(
        text("""
        INSERT INTO circulars (external_id, version, event_id, subject, body, submitter, created_on)
        VALUES (:external_id, :version, :event_id, :subject, :body, :submitter, :created_on)
        ON CONFLICT (external_id, version) DO NOTHING
        RETURNING id
    """),
        values,
    ).scalar_one_or_none()
    if revision_id is not None:
        return revision_id, True

    # A new statement can see the row inserted by a concurrent transaction.
    stored = (
        connection.execute(
            text("""
        SELECT * FROM circulars WHERE external_id = :external_id AND version = :version
    """),
            values,
        )
        .mappings()
        .one()
    )
    for field, value in values.items():
        if stored[field] != value:
            raise RevisionConflict(f"circular {revision.external_id} version {revision.version}: {field} differs")
    return stored["id"], False


def store_parse(connection: Connection, revision_id: int, tcircular: TypedCircular, raw: str) -> int:
    """Store the original JSON or verify that an existing parse matches.

    Args:
        connection: Active transaction using read committed isolation.
        revision_id: Database ID of the corresponding circular revision.
        tcircular: Validated typed circular containing its UUID and completion
            time.
        raw: Original JSON text to save.

    Returns:
        The database ID of the inserted or matching existing parse.

    Raises:
        ParseConflict: This parse ID has a different revision or JSON value.
    """
    values = {
        "circular_id": revision_id,
        "parse_id": tcircular.info.id,
        "completed_at": tcircular.info.completed_at,
        "output": raw,
    }
    inserted = connection.execute(
        text("""
        INSERT INTO parsed (circular_id, parse_id, completed_at, output)
        VALUES (:circular_id, :parse_id, :completed_at, CAST(:output AS json))
        ON CONFLICT (parse_id) DO NOTHING
        RETURNING id
    """),
        values,
    ).scalar_one_or_none()
    if inserted is not None:
        return inserted
    stored = (
        connection.execute(
            text("""
        SELECT id, circular_id, CAST(output AS text) AS output FROM parsed WHERE parse_id = :parse_id
    """),
            values,
        )
        .mappings()
        .one()
    )
    # Formatting can differ, but JSON values must match. Decimal comparison
    # avoids rounding; wrapped numbers keep true distinct from the number 1.
    if stored["circular_id"] != revision_id or _json_value(stored["output"]) != _json_value(raw):
        raise ParseConflict(f"parse_id {tcircular.info.id} already exists with a different revision or typed circular")
    return stored["id"]


def log_transition(
    job_id: int, external_id: int, version: int, attempt: int, status: str, *, error=None, retry_at=None
) -> None:
    """Report a saved job status; callers must commit before calling this.

    Args:
        job_id: Database job ID.
        external_id: NASA circular ID, shown as circular_id in the log.
        version: NASA revision number.
        attempt: Attempt count; zero when first queued.
        status: Saved job status.
        error: Failure description, if any.
        retry_at: Scheduled retry time, if any.
    """
    logger.log(
        logging.WARNING if error else logging.INFO,
        "job_id=%s circular_id=%s version=%s attempt=%s status=%s error=%s retry_at=%s",
        job_id,
        external_id,
        version,
        attempt,
        status,
        error,
        retry_at,
    )
