"""Isolated PostgreSQL schemas and test data for the web services."""

from datetime import datetime
from datetime import UTC
import json
import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy import text
from tgcn import Output

from tgcn_web.db import migrate


@pytest.fixture
def engine():
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.fail("Set TEST_DATABASE_URL or run pytest with compose.test.yaml")
    schema = f"test_{uuid4().hex}"
    admin = create_engine(url)
    with admin.begin() as connection:
        connection.execute(text(f"CREATE SCHEMA {schema}"))
    engine = create_engine(url, connect_args={"options": f"-c search_path={schema}"})
    try:
        migrate(engine)
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f"DROP SCHEMA {schema} CASCADE"))
        admin.dispose()


@pytest.fixture
def files(tmp_path):
    def write(sources, outputs):
        circulars, parsed = tmp_path / "circulars.jsonl", tmp_path / "parsed.jsonl"
        circulars.write_text("".join(json.dumps(source) + "\n" for source in sources))
        parsed.write_text("".join(json.dumps(output) + "\n" for output in outputs))
        return circulars, parsed

    return write


def source(circular_id=121, version=1, **fields):
    """Make a realistic source circular with overridable stored fields."""
    return {
        "circularId": circular_id,
        "version": version,
        "eventId": "e1",
        "subject": "Original",
        "body": "Body",
        "submitter": "Author",
        "createdOn": 1738368000000,
    } | fields


def output(circular_id=121, version=1, *, completed=None):
    """Make a valid output with zero claims and a fresh parse UUID."""
    return {
        "info": {
            "id": str(uuid4()),
            "circularId": circular_id,
            "circular_version": version,
            "completed_at": (completed or datetime(2026, 1, 1, tzinfo=UTC)).isoformat(),
            "version": "0.0.1",
            "version_parser": "test",
            "calls": [],
        },
        "claims": [],
    }


def model(*args, **kwargs):
    """Create the validated model returned by the parser."""
    return Output.model_validate(output(*args, **kwargs))


def rows(engine, table):
    """Read table contents in primary key order for assertions."""
    with engine.connect() as connection:
        order = 'topic, partition, "offset"' if table == "rejected_records" else "id"
        return connection.execute(text(f"SELECT * FROM {table} ORDER BY {order}")).mappings().all()
