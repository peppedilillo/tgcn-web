"""PostgreSQL connections and schema migration."""

import os
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import URL, create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError


def database() -> Engine:
    """Create an engine using the PostgreSQL environment settings."""
    url = os.getenv("DATABASE_URL") or URL.create(
        "postgresql+psycopg",
        username=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        host=os.getenv("POSTGRES_HOST", "db"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=os.environ["POSTGRES_DB"],
    )
    if isinstance(url, str):
        from sqlalchemy.engine import make_url

        url = make_url(url).set(drivername="postgresql+psycopg")
    return create_engine(
        url,
        pool_pre_ping=True,
        pool_timeout=5,
        connect_args={"connect_timeout": 5},
        hide_parameters=True,
    )


def migrate(engine: Engine) -> None:
    """Apply all application migrations in a transaction."""
    config = Config()
    config.set_main_option("script_location", str(Path(__file__).with_name("migrations")))
    with engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")


def temporary_database_error(error: DBAPIError) -> bool:
    """Identify database errors for which retrying the transaction is safe."""
    code = getattr(error.orig, "sqlstate", None)
    if code is None:
        from psycopg import OperationalError

        return error.connection_invalidated or isinstance(error.orig, OperationalError)
    return code.startswith("08") or code in {
        "40001", "40P01", "53300", "55P03", "57014", "57P01", "57P02", "57P03",
    }
