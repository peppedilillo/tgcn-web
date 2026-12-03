"""Receive astronomy reports, extract their contents, and serve the results.

A GCN Circular is a short report distributed by NASA's General Coordinates
Network. Each circular has a NASA ID and may have several numbered revisions.
The external ``tgcn`` library turns a revision's text into structured data.

Start here when reading the code:

* ``cli`` starts each service and connects it to its database and settings.
* ``consumer`` reads NASA's Kafka feed, stores revisions, and queues jobs.
* ``worker`` takes queued jobs, calls the parser, and saves its results.
* ``api`` serves saved results and streams newly completed jobs over HTTP.
* ``backfill`` imports existing circulars and results from paired files.
  It does not call the parser, queue jobs, or publish stream events.
* ``records`` provides the validation and storage rules shared by writers.
* ``db`` opens database connections and runs the schema in ``migrations``.

The services run separately and share PostgreSQL tables. A revision is stored
once; several parser results can refer to it. HTTP lookups use the highest
revision number and its most recently completed parse. The stream instead
follows live job completions, including completions for older revisions.

Tests are grouped by service in ``tests/test_*.py``. Their shared fixtures in
``tests/conftest.py`` create an isolated database schema for each test.
"""


def main() -> None:
    """Start the command-line application."""
    from .cli import main as run

    run()
