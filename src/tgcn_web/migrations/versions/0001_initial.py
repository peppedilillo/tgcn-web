"""Create the tables shared by ingestion, parsing, imports, and the API.

``circulars`` stores one row per NASA ID and revision number. Foreign keys
named circular_id refer to that row's database ID, not NASA's ID.
``current_revisions`` selects the highest version whether parsed or not.

``parsed`` holds results: its id is a database row ID, while parse_id is the
parser's UUID. ``stream_events.parse_id`` refers to parsed.id; each event's
own id is the position HTTP clients save for reconnecting.

``jobs`` tracks live parsing, with at most one job per revision.
``rejected_records`` keeps invalid Kafka messages by their feed location.
"""

from alembic import op

revision = "0001"
down_revision = None


def upgrade() -> None:
    """Create the initial application schema."""
    op.execute("""
        CREATE TABLE circulars (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            external_id bigint NOT NULL CHECK (external_id >= 0),
            version bigint NOT NULL DEFAULT 1 CHECK (version >= 0),
            event_id text,
            subject text NOT NULL,
            body text NOT NULL,
            submitter text NOT NULL,
            created_on bigint NOT NULL
        )
    """)
    op.execute("CREATE UNIQUE INDEX circular_revision ON circulars (external_id, version DESC)")
    op.execute("CREATE INDEX circular_event ON circulars (event_id)")
    op.execute("""
        CREATE VIEW current_revisions AS
        SELECT revision.id, revision.external_id, revision.event_id
        FROM circulars AS revision
        WHERE NOT EXISTS (
            SELECT 1
            FROM circulars AS newer
            WHERE newer.external_id = revision.external_id
              AND newer.version > revision.version
        )
    """)
    # PostgreSQL json preserves supplied text, including number formatting.
    op.execute("""
        CREATE TABLE parsed (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            circular_id bigint NOT NULL REFERENCES circulars (id),
            parse_id uuid NOT NULL UNIQUE,
            completed_at timestamptz NOT NULL,
            output json NOT NULL
        )
    """)
    op.execute("CREATE INDEX parsed_latest ON parsed (circular_id, completed_at DESC, id DESC)")
    # Workers assign event IDs under a table lock to preserve commit order.
    op.execute("""
        CREATE TABLE stream_events (
            id bigint PRIMARY KEY CHECK (id > 0),
            parse_id bigint NOT NULL UNIQUE REFERENCES parsed (id)
        )
    """)
    # A pending job has a due time; a running job has a claim expiry.
    # The checks below enforce both directions of these rules.
    op.execute("""
        CREATE TABLE jobs (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            circular_id bigint NOT NULL UNIQUE REFERENCES circulars (id),
            status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'done', 'failed')),
            attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
            next_attempt_at timestamptz DEFAULT clock_timestamp(),
            claim_expires_at timestamptz,
            last_error text,
            CHECK ((status = 'pending') = (next_attempt_at IS NOT NULL)),
            CHECK ((status = 'running') = (claim_expires_at IS NOT NULL))
        )
    """)
    op.execute("CREATE INDEX jobs_due ON jobs (next_attempt_at, id) WHERE status = 'pending'")
    op.execute("CREATE INDEX jobs_expired ON jobs (claim_expires_at, id) WHERE status = 'running'")
    op.execute("""
        CREATE TABLE rejected_records (
            topic text NOT NULL,
            partition integer NOT NULL,
            "offset" bigint NOT NULL,
            payload bytea,
            reason text NOT NULL,
            PRIMARY KEY (topic, partition, "offset")
        )
    """)


def downgrade() -> None:
    """Drop the application view and tables."""
    op.execute("DROP VIEW current_revisions")
    for name in ("rejected_records", "jobs", "stream_events", "parsed", "circulars"):
        op.drop_table(name)
