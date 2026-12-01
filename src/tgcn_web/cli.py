"""Command-line entry point for the tgcn web services."""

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
    """Serve and ingest parsed NASA GCN Circulars."""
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
    """Let the service finish its work when it gets a stop signal."""
    stop = Event()

    def request_stop(signum, frame):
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
    """Serve the HTTP API."""
    import uvicorn

    uvicorn.run("tgcn_web.api:create_app", factory=True, host="0.0.0.0", port=8000, reload=reload)


@cli.command()
@click.option(
    "--initialize-offsets",
    is_flag=True,
    help="Start a fresh group at the end of each partition and exit.",
)
def consumer(initialize_offsets: bool) -> None:
    """Ingest NASA circulars from Kafka."""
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
    """Parse queued circulars."""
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
    """Upgrade the PostgreSQL schema."""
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
