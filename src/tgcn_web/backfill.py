"""Import paired NASA circulars and tgcn outputs."""

import argparse
from itertools import zip_longest
from pathlib import Path

from sqlalchemy.engine import Engine
from tgcn import Output

from .db import database
from .records import Revision, store_parse, store_revision


class ImportFailure(ValueError):
    """A paired import failed and was rolled back."""


def insert(engine: Engine, circulars: Path, parsed: Path) -> int:
    """Import paired JSONL files atomically.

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
                version = output.info.circular_version
                if (1 if version is None else version) != revision.version:
                    raise ValueError("version does not match the paired output's circular_version")
                revision_id, _ = store_revision(connection, revision)
                store_parse(connection, revision_id, output, payload)
    except Exception as error:
        raise ImportFailure(f"line {max(1, line)}: {error}") from error
    return line


def main() -> None:
    """Import paired circular and output files from the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("circulars", type=Path)
    parser.add_argument("parsed", type=Path)
    args = parser.parse_args()
    engine = database()
    try:
        count = insert(engine, args.circulars, args.parsed)
    except ImportFailure as error:
        parser.exit(1, f"{error}\n")
    finally:
        engine.dispose()
    print(f"Imported {count} pairs")
