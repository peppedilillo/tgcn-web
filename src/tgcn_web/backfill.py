"""Import circulars and their typed circulars from two files, paired by line number.

Each JSONL file contains one JSON object per line: source revisions in one,
typed circulars in the other. The entire import succeeds or rolls back.
Matching stored data is reused; conflicting data is never overwritten.

Imports create no jobs or stream events and leave existing jobs alone.
Results are immediately available to HTTP lookups after commit, subject to
the API's newest-revision rule. An existing job can still complete later.
"""

from itertools import zip_longest
from pathlib import Path

import click
from sqlalchemy.engine import Engine
from tgcn import TypedCircular

from .db import database
from .records import Revision
from .records import store_parse
from .records import store_revision


class ImportFailure(ValueError):
    """A paired import failed and was rolled back."""


def insert(engine: Engine, circulars: Path, parsed: Path) -> int:
    """Import circulars and their parses in a single transaction.

    One bad pair rolls back the whole import. Files must have the same number
    of lines, with matching circular IDs and versions on each paired line.

    Args:
        engine: Connection pool for the application database.
        circulars: NASA circular revisions in JSONL format.
        parsed: Typed circulars in the same order as the revisions.

    Returns:
        The number of imported or reused pairs.

    Raises:
        ImportFailure: The files or an imported pair could not be processed.
    """
    line = 0
    try:
        with circulars.open("rb") as sources, parsed.open("rb") as tcirculars, engine.begin() as connection:
            for line, (source, raw) in enumerate(zip_longest(sources, tcirculars), start=1):
                if source is None or raw is None:
                    shorter = circulars if source is None else parsed
                    raise ValueError(f"{shorter} ended before its paired file")
                revision = Revision.from_json(source)
                payload = raw.removesuffix(b"\n").removesuffix(b"\r").decode("utf-8")
                tcircular = TypedCircular.from_json(payload)
                if tcircular.info.circularId != revision.external_id:
                    raise ValueError("info.circularId does not match the source circular ID")
                # Older typed circulars can omit the version. Match them to
                # version 1 and keep the original JSON as supplied.
                version = tcircular.info.circular_version
                if (1 if version is None else version) != revision.version:
                    raise ValueError("info.circular_version does not match the source revision version")
                revision_id, _ = store_revision(connection, revision)
                store_parse(connection, revision_id, tcircular, payload)
    except Exception as error:
        raise ImportFailure(f"line {max(1, line)}: {error}") from error
    return line


@click.command(name="backfill", context_settings={"help_option_names": ["-h", "--help"]})
@click.argument("circulars", type=click.Path(path_type=Path))
@click.argument("parsed", type=click.Path(path_type=Path))
def main(circulars: Path, parsed: Path) -> None:
    """Import paired circular and typed circular files in JSONL format.

    Args:
        circulars: File containing one source revision per line.
        parsed: File containing the corresponding typed circular on each line.
    """
    engine = database()
    try:
        count = insert(engine, circulars, parsed)
    except ImportFailure as error:
        raise click.ClickException(str(error)) from error
    finally:
        engine.dispose()
    click.echo(f"Imported {count} pairs")
