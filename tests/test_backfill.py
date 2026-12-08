"""Atomic imports and idempotent writes across independent connections."""

from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event

from conftest import make_tcircular
from conftest import model
from conftest import rows
from conftest import source
import pytest
from sqlalchemy import text
from tgcn import TypedCircular

from tgcn_web import backfill
from tgcn_web import consumer
from tgcn_web.worker import claim
from tgcn_web.worker import complete
from tgcn_web.worker import QueueSettings


@pytest.mark.parametrize("mismatch", ["circularId", "circular_version", "short sources", "short tcirculars"])
def test_failed_second_line_rolls_back(engine, files, mismatch):
    sources = [source(120), source()]
    tcirculars = [make_tcircular(120), make_tcircular()]
    match = mismatch
    if mismatch in tcirculars[-1]["info"]:
        tcirculars[-1]["info"][mismatch] = 2
    elif mismatch == "short sources":
        sources.pop()
        match = "ended before"
    else:
        tcirculars.pop()
        match = "ended before"
    with pytest.raises(backfill.ImportFailure, match=f"line 2:.*{match}"):
        backfill.insert(engine, *files(sources, tcirculars))
    assert not rows(engine, "circulars")
    assert not rows(engine, "parsed")


def test_missing_source_version_reuses_explicit_version_one(engine, files):
    without_version = source()
    del without_version["version"]
    p1, p2 = make_tcircular(), make_tcircular()
    for _ in range(2):
        backfill.insert(engine, *files([without_version], [p1]))
        backfill.insert(engine, *files([source()], [p2]))
    (revision,) = rows(engine, "circulars")
    assert [row["circular_id"] for row in rows(engine, "parsed")] == [revision["id"]] * 2


@pytest.mark.parametrize("missing", [False, True])
def test_legacy_output_version_is_preserved(engine, files, missing):
    tcircular = make_tcircular(version=None)
    if missing:
        del tcircular["info"]["circular_version"]
    backfill.insert(engine, *files([source()], [tcircular]))
    assert rows(engine, "parsed")[0]["output"] == tcircular
    with pytest.raises(backfill.ImportFailure, match="line 1:.*circular_version"):
        backfill.insert(engine, *files([source(version=2)], [tcircular]))


def test_same_pair_reuses_original_rows_and_ignores_bibcode(engine, files):
    tcircular = make_tcircular()
    backfill.insert(engine, *files([source(bibcode="old")], [tcircular]))
    before = rows(engine, "circulars"), rows(engine, "parsed")
    for bibcode in ("old", "new"):
        circulars, tcirculars = files([source(bibcode=bibcode)], [tcircular])
        tcirculars.write_text(json.dumps(tcircular, sort_keys=True, separators=(",", ":")) + "\n")
        backfill.insert(engine, circulars, tcirculars)
    assert (rows(engine, "circulars"), rows(engine, "parsed")) == before


def test_changed_source_reports_field_and_rolls_back(engine, files):
    existing = make_tcircular()
    new, additional = make_tcircular(122), make_tcircular()
    backfill.insert(engine, *files([source()], [existing]))
    before = rows(engine, "circulars"), rows(engine, "parsed")
    with pytest.raises(backfill.ImportFailure, match="line 2:.*subject"):
        backfill.insert(engine, *files([source(122), source(subject="Changed")], [new, additional]))
    assert (rows(engine, "circulars"), rows(engine, "parsed")) == before
    for _ in range(2):
        backfill.insert(engine, *files([source(122), source()], [new, additional]))
    assert len(rows(engine, "circulars")) == 2
    assert len(rows(engine, "parsed")) == 3


@pytest.mark.parametrize("change", ["claims", "revision"])
def test_parse_id_collision_preserves_original(engine, files, change):
    original = make_tcircular()
    backfill.insert(engine, *files([source()], [original]))
    before = rows(engine, "circulars"), rows(engine, "parsed")
    tcircular = json.loads(json.dumps(original))
    revision = source()
    if change == "revision":
        revision["version"] = tcircular["info"]["circular_version"] = 2
    else:
        tcircular["claims"] = [
            {"subject": {"id": "source", "aliases": [], "citations": []}, "propositions": [], "quantities": []}
        ]
        TypedCircular.model_validate(tcircular)
    with pytest.raises(backfill.ImportFailure, match="line 1:.*parse_id"):
        backfill.insert(engine, *files([revision], [tcircular]))
    assert (rows(engine, "circulars"), rows(engine, "parsed")) == before


@pytest.mark.parametrize("consumer_first", [False, True])
def test_concurrent_matching_insertions(engine, files, monkeypatch, consumer_first):
    circular = source()
    tcircular = make_tcircular()
    paths = files([circular], [tcircular])
    record = consumer.Record("gcn.circulars", 0, 0, json.dumps(circular).encode())
    first_inserted, second_started, release = Event(), Event(), Event()
    store = backfill.store_revision

    def first(connection, revision):
        result = store(connection, revision)
        first_inserted.set()
        assert release.wait(5)
        return result

    def second(connection, revision):
        second_started.set()
        return store(connection, revision)

    # Force both writers to encounter the same revision before the first
    # commits. Only a consumer that inserts the revision should create a job.
    first_module, second_module = (consumer, backfill) if consumer_first else (backfill, consumer)
    monkeypatch.setattr(first_module, "store_revision", first)
    monkeypatch.setattr(second_module, "store_revision", second)

    with ThreadPoolExecutor(2) as executor:
        operations = [(consumer.ingest, (engine, record)), (backfill.insert, (engine, *paths))]
        if not consumer_first:
            operations.reverse()
        (fn1, args1), (fn2, args2) = operations
        future1 = executor.submit(fn1, *args1)
        try:
            assert first_inserted.wait(5)
            future2 = executor.submit(fn2, *args2)
            assert second_started.wait(5)
            # Verify that PostgreSQL is waiting on the other transaction.
            with engine.connect() as connection:
                for _ in range(100):
                    waiting = connection.execute(text("""
                        SELECT EXISTS (
                            SELECT 1 FROM pg_stat_activity
                            WHERE wait_event_type = 'Lock' AND query LIKE '%INSERT INTO circulars%'
                        )
                    """)).scalar_one()
                    if waiting:
                        break
                    connection.rollback()
                    release.wait(0.02)
                assert waiting
        finally:
            release.set()
        future1.result(5)
        future2.result(5)

    (revision,) = rows(engine, "circulars")
    assert rows(engine, "parsed")[0]["circular_id"] == revision["id"]
    assert [job["status"] for job in rows(engine, "jobs")] == (["pending"] if consumer_first else [])


@pytest.mark.parametrize("already_running", [False, True])
def test_backfill_leaves_existing_job_unchanged(engine, files, already_running):
    circular = source()
    consumer.ingest(engine, consumer.Record("gcn.circulars", 0, 0, json.dumps(circular).encode()))
    settings = QueueSettings()
    job = claim(engine, settings) if already_running else None
    before = rows(engine, "jobs")
    backfill.insert(engine, *files([circular], [make_tcircular()]))
    assert rows(engine, "jobs") == before

    assert complete(engine, job or claim(engine, settings), model())
    parses = rows(engine, "parsed")
    assert len(parses) == 2
    assert {row["circular_id"] for row in parses} == {before[0]["circular_id"]}
    assert rows(engine, "jobs")[0]["status"] == "done"
