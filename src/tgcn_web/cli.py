"""Connect command-line options, service settings, and service lifetimes.

``tgcn-web`` selects one long-running service or runs database migration.
The separate ``backfill`` command lives in the backfill module. Imports
inside commands load each service's dependencies only when it is selected.
"""

from contextlib import closing
from contextlib import contextmanager
import logging
import os
import signal
from threading import Event

import click


@click.group(
    context_settings={"help_option_names": ["-h", "--help"]},
)
def cli() -> None:
    """Consume NASA GCN Circulars and serve typed circulars."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


@contextmanager
def _database():
    """Dispose of the command's connection pool when it finishes."""
    from .db import database

    engine = database()
    try:
        yield engine
    finally:
        engine.dispose()


def _stop_event() -> Event:
    """Ask service loops to stop on SIGTERM or Ctrl-C."""
    stop = Event()

    def request_stop(signum, frame):
        """Leave shutdown timing to the service loop."""
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    return stop


@cli.command()
@click.option(
    "--reload",
    is_flag=True,
    help="Reload when the source changes.",
)
def api(reload: bool) -> None:
    """Serve the HTTP API.

    Args:
        reload: Restart the development server when source files change.
    """
    import uvicorn

    uvicorn.run("tgcn_web.api:create_app", factory=True, host="0.0.0.0", port=8000, reload=reload)


@cli.command()
@click.option(
    "--initialize-offsets",
    is_flag=True,
    help="Start a fresh group at the end of each partition and exit.",
)
def consumer(initialize_offsets: bool) -> None:
    """Ingest NASA circulars from Kafka.

    Args:
        initialize_offsets: Save a fresh group's position after existing
            records and exit, instead of starting normal consumption.
    """
    from confluent_kafka import Consumer

    from .consumer import initialize_offsets as set_offsets
    from .consumer import kafka_config
    from .consumer import run_consumer

    config = kafka_config()
    if initialize_offsets:
        with closing(Consumer(config)) as client:
            set_offsets(client)
        return

    with _database() as engine:
        run_consumer(lambda: Consumer(config), engine, _stop_event())


@cli.command()
def worker() -> None:
    """Parse queued circulars using TGCN_CONFIG or tgcn-config.json.

    The tgcn library loads the parser settings and handles model calls.
    """
    from tgcn import Configuration
    from tgcn import Parser

    from .worker import run_worker

    with _database() as engine:
        stop = _stop_event()
        settings = Configuration.load(os.getenv("TGCN_CONFIG", "tgcn-config.json"))
        if not (settings.lines and settings.quantities and settings.claims):
            raise ValueError("tgcn configuration must define lines, quantities, and claims")
        run_worker(engine, Parser(configuration=settings).parse, stop)


@cli.command()
@click.option(
    "--configure-roles",
    is_flag=True,
    help="Set up the application logins and grants.",
)
def migrate(configure_roles: bool) -> None:
    """Upgrade the PostgreSQL schema.

    Args:
        configure_roles: Also create or update the application's database
            logins and their table permissions.
    """
    from .db import migrate as upgrade

    with _database() as engine:
        upgrade(engine, configure_roles=configure_roles)


def main() -> None:
    """Run the selected command and report service errors on stderr."""
    try:
        cli()
    except Exception as error:
        logging.getLogger(__name__).error("%s", error)
        raise SystemExit(1) from error
