"""Open PostgreSQL connections and apply the schema used by all services.

Each process owns its connection pool. Commands close theirs on exit; the
API closes its pool on shutdown. Migration can also create a read-only API
login and a writer login for the consumer, worker, and backfill command.
"""

import os
from pathlib import Path

from alembic import command
from alembic.config import Config
from psycopg import sql
from sqlalchemy import create_engine
from sqlalchemy import URL
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError


def database() -> Engine:
    """Create a connection pool from the PostgreSQL environment settings.

    DATABASE_URL takes precedence. Otherwise POSTGRES_USER,
    POSTGRES_PASSWORD, and POSTGRES_DB are required; POSTGRES_HOST defaults
    to db and POSTGRES_PORT to 5432. URLs always use the psycopg driver.

    Returns:
        A pool the caller must dispose of when finished. Connections are
        opened as needed, so this does not check database availability.
    """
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


def migrate(engine: Engine, *, configure_roles: bool = False) -> None:
    """Apply pending migrations in one transaction.

    Role setup uses API_DB_PASSWORD and WRITER_DB_PASSWORD and requires a
    database login allowed to create roles and grant table permissions.

    Args:
        engine: Connection pool for the database to upgrade.
        configure_roles: Also set up the reader and writer logins and grants.
    """
    config = Config()
    config.set_main_option("script_location", str(Path(__file__).with_name("migrations")))
    with engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")

        if configure_roles:
            with connection.connection.driver_connection.cursor() as cursor:
                _configure_roles(cursor)


def _configure_roles(cursor) -> None:
    """Create the two application logins and refresh their passwords and grants."""
    for role, variable in (("tgcn_reader", "API_DB_PASSWORD"), ("tgcn_writer", "WRITER_DB_PASSWORD")):
        password = os.environ.get(variable)
        if not password:
            raise ValueError(f"set {variable} before migrating")
        cursor.execute("SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = %s", (role,))
        # The role comment tells us which passwords this app can reset.
        existing = cursor.fetchone()
        name = sql.Identifier(role)
        if existing is None:
            cursor.execute(sql.SQL("CREATE ROLE {} LOGIN").format(name))
            cursor.execute(sql.SQL("COMMENT ON ROLE {} IS 'tgcn-web managed login'").format(name))
        elif existing[0] != "tgcn-web managed login":
            raise ValueError(f"role {role} already exists and is managed externally")
        verifier = cursor.connection.pgconn.encrypt_password(password.encode(), role.encode(), b"scram-sha-256")
        cursor.execute(sql.SQL("ALTER ROLE {} PASSWORD {}").format(name, sql.Literal(verifier.decode())))

    cursor.execute("GRANT USAGE ON SCHEMA public TO tgcn_reader, tgcn_writer")
    cursor.execute("GRANT SELECT ON circulars, current_revisions, parsed, stream_events TO tgcn_reader")
    cursor.execute("GRANT SELECT, INSERT ON circulars, parsed, rejected_records, jobs TO tgcn_writer")
    cursor.execute("GRANT SELECT, INSERT, MAINTAIN ON stream_events TO tgcn_writer")
    cursor.execute("GRANT UPDATE ON jobs TO tgcn_writer")
    cursor.execute("GRANT USAGE ON SEQUENCE circulars_id_seq, parsed_id_seq, jobs_id_seq TO tgcn_writer")


def temporary_database_error(error: DBAPIError) -> bool:
    """Identify database failures that may clear on another attempt.

    Callers retry the whole transaction. A lost connection can leave its
    outcome unknown, so their writes must also tolerate being repeated.

    Args:
        error: SQLAlchemy error wrapping the database driver's failure.

    Returns:
        Whether the service should retry rather than stop on this error.
    """
    code = getattr(error.orig, "sqlstate", None)
    if code is None:
        from psycopg import OperationalError

        return error.connection_invalidated or isinstance(error.orig, OperationalError)
    # SQLSTATE codes beginning with 08 describe connection failures.
    return code.startswith("08") or code in {
        "40001",  # Concurrent transactions could not be reconciled.
        "40P01",  # Transactions were waiting on each other's locks.
        "53300",  # Too many open connections.
        "55P03",  # A required lock was unavailable or timed out.
        "57014",  # Query cancelled, including statement timeout.
        "57P01",  # Server shut down by an administrator.
        "57P02",  # Server shut down after a crash.
        "57P03",  # Server is not ready to accept connections.
    }
