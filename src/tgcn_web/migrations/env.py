"""Run schema migrations inside the transaction opened by db.migrate.

The caller supplies the connection through Alembic's configuration, so this
module does not read credentials or open a separate connection.
"""

from alembic import context

context.configure(connection=context.config.attributes["connection"])
with context.begin_transaction():
    context.run_migrations()
