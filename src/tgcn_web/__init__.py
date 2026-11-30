"""Command-line entry point for the tgcn web services."""

import argparse
import logging
import os
import signal
from threading import Event

import uvicorn
from confluent_kafka import Consumer
from tgcn import Configuration, Parser

from .consumer import initialize_offsets, kafka_config, run_consumer
from .db import database, migrate
from .worker import run_worker


def main() -> None:
    """Start an application service or run a deployment command."""
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="command", required=True)
    api = commands.add_parser("api", help="serve the HTTP API")
    api.add_argument("--reload", action="store_true")
    consumer = commands.add_parser("consumer", help="ingest NASA circulars")
    consumer.add_argument("--initialize-offsets", action="store_true", help="initialize a fresh Kafka group and exit")
    commands.add_parser("worker", help="parse queued circulars")
    commands.add_parser("migrate", help="upgrade the PostgreSQL schema")
    args = cli.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    if args.command == "api":
        uvicorn.run("tgcn_web.api:create_app", factory=True, host="0.0.0.0", port=8000, reload=args.reload)
        return

    engine = None
    try:
        if args.command == "consumer" and args.initialize_offsets:
            client = Consumer(kafka_config())
            try:
                initialize_offsets(client)
            finally:
                client.close()
            return

        engine = database()
        if args.command == "migrate":
            migrate(engine)
            return

        stop = Event()

        def request_stop(signum, frame):
            stop.set()

        signal.signal(signal.SIGTERM, request_stop)
        signal.signal(signal.SIGINT, request_stop)
        if args.command == "consumer":
            config = kafka_config()
            run_consumer(lambda: Consumer(config), engine, stop)
        else:
            config = Configuration.load(os.getenv("TGCN_CONFIG", "tgcn-config.json"))
            if not (config.lines and config.quantities and config.claims):
                raise ValueError("tgcn configuration must define lines, quantities, and claims")
            run_worker(engine, Parser(configuration=config).parse, stop)
    except Exception as error:
        logging.getLogger(__name__).error("%s failed: %s", args.command, error)
        raise SystemExit(1) from error
    finally:
        if engine is not None:
            engine.dispose()
