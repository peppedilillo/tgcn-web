"""Read-only HTTP API for parsed NASA GCN Circulars."""

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, Response
from sqlalchemy import Engine, text
from tgcn import Output

from .db import database
from .records import BIGINT_MAX

_LATEST_REVISIONS = """
    SELECT DISTINCT ON (external_id) id, external_id, event_id
    FROM circulars ORDER BY external_id, version DESC
"""
_LOOKUP_PARSE = """
    JOIN LATERAL (
        SELECT output FROM parsed WHERE circular_id = revision.id
        ORDER BY completed_at DESC, id DESC LIMIT 1
    ) AS chosen ON true
"""


def create_app(engine: Engine | None = None) -> FastAPI:
    """Build the API.

    Args:
        engine: Optional database engine supplied by the caller.

    Returns:
        A FastAPI application with the circular download routes.
    """
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.engine = engine if engine is not None else database()
        try:
            yield
        finally:
            if engine is None:
                app.state.engine.dispose()

    app = FastAPI(title="Parsed GCN Circulars", lifespan=lifespan)

    @app.get("/circulars/available")
    def available() -> list[tuple[int, int]]:
        with app.state.engine.connect() as connection:
            ids = connection.execute(text(f"""
                SELECT external_id FROM ({_LATEST_REVISIONS}) AS revision
                WHERE EXISTS (SELECT 1 FROM parsed WHERE circular_id = revision.id)
                ORDER BY external_id
            """)).scalars()
            ranges: list[tuple[int, int]] = []
            for circular_id in ids:
                if ranges and ranges[-1][1] == circular_id:
                    ranges[-1] = ranges[-1][0], circular_id + 1
                else:
                    ranges.append((circular_id, circular_id + 1))
        return ranges

    @app.get("/circulars", response_model=list[Output])
    def by_event(event_id: str = Query(alias="eventId")) -> Response:
        if "\x00" in event_id:
            return Response("[]", media_type="application/json")
        with app.state.engine.connect() as connection:
            payload = connection.execute(text(f"""
                SELECT COALESCE(CAST(json_agg(chosen.output ORDER BY revision.external_id) AS text), '[]')
                FROM ({_LATEST_REVISIONS}) AS revision
                {_LOOKUP_PARSE}
                WHERE revision.event_id = :event_id
            """), {"event_id": event_id}).scalar_one()
        return Response(payload, media_type="application/json")

    @app.get("/circulars/{id}", response_model=Output)
    def by_id(id: int) -> Response:
        if not 0 <= id <= BIGINT_MAX:
            raise HTTPException(404, "Parsed circular not found")
        with app.state.engine.connect() as connection:
            payload = connection.execute(text(f"""
                SELECT CAST(chosen.output AS text)
                FROM (
                    SELECT id FROM circulars WHERE external_id = :id ORDER BY version DESC LIMIT 1
                ) AS revision
                {_LOOKUP_PARSE}
            """), {"id": id}).scalar_one_or_none()
        if payload is None:
            raise HTTPException(404, "Parsed circular not found")
        return Response(payload, media_type="application/json")

    return app
