"""Import paired NASA circulars and tgcn outputs."""

from itertools import zip_longest
from pathlib import Path

import click
from sqlalchemy.engine import Engine
from tgcn import Output

from .db import database
from .records import Revision
from .records import store_parse
from .records import store_revision


class ImportFailure(ValueError):
    """A paired import failed and was rolled back."""


def insert(engine: Engine, circulars: Path, parsed: Path) -> int:
    """Import circulars and their parses together. One bad pair rolls back
    the whole import.

    Args:
        engine: Connection pool for the application database.
        circulars: NASA circular revisions in JSONL format.
        parsed: Parser outputs in the same order as the revisions.

    Returns:
        The number of imported or reused pairs.

    Raises:
        ImportFailure: The files or an imported pair could not be processed.
    """
    line = 0
    try:
        with circulars.open("rb") as sources, parsed.open("rb") as outputs, engine.begin() as connection:
            for line, (source, raw) in enumerate(zip_longest(sources, outputs), start=1):
                if source is None or raw is None:
                    shorter = circulars if source is None else parsed
                    raise ValueError(f"{shorter} ended before its paired file")
                revision = Revision.from_json(source)
                payload = raw.removesuffix(b"\n").removesuffix(b"\r").decode("utf-8")
                output = Output.from_json(payload)
                if output.info.circularId != revision.external_id:
                    raise ValueError("circularId does not match the paired output")
                # Older outputs can omit the version. Match them to version 1
                # and keep the original JSON as supplied.
                version = output.info.circular_version
                if (1 if version is None else version) != revision.version:
                    raise ValueError("version does not match the paired output's circular_version")
                revision_id, _ = store_revision(connection, revision)
                store_parse(connection, revision_id, output, payload)
    except Exception as error:
        raise ImportFailure(f"line {max(1, line)}: {error}") from error
    return line


@click.command(name="backfill", context_settings={"help_option_names": ["-h", "--help"]})
@click.argument("circulars", type=click.Path(path_type=Path))
@click.argument("parsed", type=click.Path(path_type=Path))
def main(circulars: Path, parsed: Path) -> None:
    """Import paired circular and output files in JSONL format."""
    engine = database()
    try:
        count = insert(engine, circulars, parsed)
    except ImportFailure as error:
        raise click.ClickException(str(error)) from error
    finally:
        engine.dispose()
    click.echo(f"Imported {count} pairs")
