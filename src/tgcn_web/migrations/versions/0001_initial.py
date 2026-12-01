"""Create the application tables and the current revisions view."""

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
    for name in ("rejected_records", "jobs", "parsed", "circulars"):
        op.drop_table(name)
