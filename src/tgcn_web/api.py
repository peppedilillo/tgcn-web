"""Read-only HTTP API for parsed NASA GCN Circulars."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi import HTTPException
from fastapi import Query
from fastapi import Response
from sqlalchemy import Engine
from sqlalchemy import text
from tgcn import Output

from .db import database
from .records import BIGINT_MAX

_LOOKUP_PARSE = """
    JOIN LATERAL (
        SELECT output::text AS output
        FROM parsed
        WHERE circular_id = revision.id
        ORDER BY completed_at DESC, id DESC
        LIMIT 1
    ) AS latest_parse ON true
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

    app = FastAPI(title="tgcn circulars API", lifespan=lifespan)

    @app.get("/circulars/available")
    def available() -> list[tuple[int, int]]:
        with app.state.engine.connect() as connection:
            ids = connection.execute(text("""
                SELECT revision.external_id
                FROM current_revisions AS revision
                WHERE EXISTS (SELECT 1 FROM parsed WHERE circular_id = revision.id)
                ORDER BY revision.external_id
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
            outputs = connection.execute(
                text(f"""
                    SELECT latest_parse.output
                    FROM current_revisions AS revision
                    {_LOOKUP_PARSE}
                    WHERE revision.event_id = :event_id
                    ORDER BY revision.external_id
                """),
                {"event_id": event_id},
            ).scalars().all()
        return Response("[" + ", ".join(outputs) + "]", media_type="application/json")

    @app.get("/circulars/{id}", response_model=Output)
    def by_id(id: int) -> Response:
        if not 0 <= id <= BIGINT_MAX:
            raise HTTPException(404, "Parsed circular not found")
        with app.state.engine.connect() as connection:
            payload = connection.execute(
                text(f"""
                    SELECT latest_parse.output
                    FROM current_revisions AS revision
                    {_LOOKUP_PARSE}
                    WHERE revision.external_id = :id
                """),
                {"id": id},
            ).scalar_one_or_none()
        if payload is None:
            raise HTTPException(404, "Parsed circular not found")
        return Response(payload, media_type="application/json")

    return app
