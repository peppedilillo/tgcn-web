"""Read saved parser results through HTTP lookups and a live event stream.

Lookups select the newest revision first. If it has no result yet, an older
revision's result is not used. The stream reads the separate ``stream_events``
table populated by the worker, so archive imports do not appear in it.

Return stored JSON directly to preserve imported fields and number values.
The route response models describe the API without rewriting that JSON.
"""

from asyncio import sleep
from contextlib import asynccontextmanager
from time import monotonic

from fastapi import APIRouter
from fastapi import FastAPI
from fastapi import Header
from fastapi import HTTPException
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from sqlalchemy import Engine
from sqlalchemy import text
from starlette.concurrency import run_in_threadpool
from tgcn import Output

from .db import database
from .records import BIGINT_MAX

_STREAM_BATCH_SIZE = 100
_STREAM_POLL_SECONDS = 1
_STREAM_HEARTBEAT_SECONDS = 20

# LATERAL runs this selection for each revision in the outer query.
# The row ID breaks ties when two parses have the same completion time.
_LOOKUP_PARSE = """
    JOIN LATERAL (
        SELECT output::text AS output
        FROM parsed
        WHERE circular_id = revision.id
        ORDER BY completed_at DESC, id DESC
        LIMIT 1
    ) AS latest_parse ON true
"""


def _stream_position(requested: str | None, highest: int) -> int:
    """Validate the requested position before opening the response."""
    if requested is None:
        return highest
    if not requested.isascii() or not requested.isdigit():
        raise HTTPException(400, "Invalid stream position")
    position = requested.lstrip("0") or "0"
    maximum = str(highest)
    # Compare before converting so even very long values return HTTP 400.
    if (len(position), position) > (len(maximum), maximum):
        raise HTTPException(400, "Stream position is beyond the end of the stream")
    return int(position)


def _stream_batch(engine: Engine, position: int):
    """Read a bounded batch and release its connection before returning."""
    with engine.connect() as connection:
        return connection.execute(
            text("""
            SELECT event.id, parsed.output::text
            FROM stream_events AS event JOIN parsed ON parsed.id = event.parse_id
            WHERE event.id > :position
            ORDER BY event.id
            LIMIT :limit
        """),
            {"position": position, "limit": _STREAM_BATCH_SIZE},
        ).all()


def create_app(engine: Engine | None = None) -> FastAPI:
    """Build the API.

    Args:
        engine: Optional connection pool, which remains owned by the caller.
            If omitted, the app creates and closes its own pool.

    Returns:
        A FastAPI application with circular download and streaming routes.
    """

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        """Keep one connection pool for the application's lifetime."""
        app.state.engine = engine if engine is not None else database()
        try:
            yield
        finally:
            if engine is None:
                app.state.engine.dispose()

    app = FastAPI(
        title="tgcn-web REST/SSE API",
        description=(
            "Download and stream machine-readable NASA GCN Circulars. "
            "Results are parsed automatically by language models and may contain "
            "errors. The original GCN Circular is the authoritative source: check it "
            "at [gcn.nasa.gov/circulars](https://gcn.nasa.gov/circulars)."
        ),
        lifespan=lifespan,
    )
    # Public and read-only, so any website may call it from the browser.
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET"],
        allow_headers=["Last-Event-ID"],
    )

    @app.get("/health", include_in_schema=False)
    def health() -> dict[str, str]:
        """Report that the API is up and can reach the database."""
        with app.state.engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        return {"status": "ok"}

    # Public routes live under a version prefix so they can change without breaking clients.
    v1 = APIRouter(prefix="/v1")

    @v1.get("/circulars/available")
    def available() -> list[tuple[int, int]]:
        """List NASA GCN circular IDs with a parsed circular.

        If a circular has been edited, it is listed only when its newest version has
        a result.

        IDs are grouped into Python-like ranges. Each pair includes the first number
        and stops before the second: `[12, 15]` means circulars 12, 13, and 14.
        Returns `[]` if none are available.
        """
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

    @v1.get("/circulars", response_model=list[Output])
    def by_event(event_id: str = Query(alias="eventId")) -> Response:
        """Get results for circulars matching an event ID.

        For edited circulars, only the latest version's event ID is checked.
        Circulars whose newest version has no result yet are not returned. Returns
        `[]` if none match.
        """
        # PostgreSQL cannot store NUL, so this value cannot match an event.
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

    @v1.get("/circulars/{id}", response_model=Output)
    def by_id(id: int) -> Response:
        """Get a circular's result by its NASA circular ID.

        If the circular has been edited, returns a parsed circular for its latest
        version. Returns HTTP 404 if the circular is missing or its latest version
        has no result yet.
        """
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

    app.include_router(v1)

    # TODO: remember to replace localhost with actual hostname once we'll have one!
    @v1.get(
        "/stream",
        response_class=StreamingResponse,
        responses={
            200: {
                "description": "A stream of server-sent events.",
                "content": {
                    "text/event-stream": {
                        "schema": {"type": "string"},
                        "example": 'id: 1\ndata: {"info": {...}, "claims": [...]}\n\n',
                    }
                },
            },
            400: {"description": "Stream position is not a whole number from 0 to the latest ID."},
        },
    )
    def stream(
        request: Request,
        last_event_id: str | None = Header(
            None,
            alias="Last-Event-ID",
            description="Resume after this stream ID. Browsers send it automatically when they reconnect.",
        ),
        after: str | None = Query(
            None,
            description="Resume after this stream ID. Use `0` to replay the whole stream. "
            "Ignored if `Last-Event-ID` is set.",
        ),
    ) -> StreamingResponse:
        """Receive new parsed circulars in real time.

        Each event's `data` is a parsed circular. Its `id` is a position in the
        stream, not a circular ID. A circular can arrive more than once, for example
        after it is edited: keep the highest `info.circular_version` for each
        `info.circularId`. While idle, a heartbeat comment is sent about every 20
        seconds.

        New connections start at the end of the stream and receive an initial `id` to
        bookmark it. To resume, send your last `id` in `after` or the `Last-Event-ID`
        header. The stream only holds circulars parsed since the service went live.
        For older circulars, use the `/v1/circulars` routes.

        **Example:** print parsed circulars as they arrive, using `tgcn` and `httpx2`.

        ```python
        import httpx2
        from tgcn import parser

        with httpx2.Client(timeout=60) as client:
            with client.sse("https://HOST/v1/stream") as events:
                events.response.raise_for_status()
                for event in events:
                    if event.data:  # Skip the initial ID-only message.
                        print(parser.Output.from_json(event.data))
        ```
        """
        with app.state.engine.connect() as connection:
            highest = connection.execute(text("SELECT COALESCE(MAX(id), 0) FROM stream_events")).scalar_one()
        # Browsers resend the header on reconnect, so it beats the stale `after` in the URL.
        requested = last_event_id if last_event_id is not None else after
        position = _stream_position(requested, highest)

        async def events():
            """Poll in short batches without holding a database connection."""
            cursor = position
            heartbeat_at = monotonic() + _STREAM_HEARTBEAT_SECONDS
            if requested is None:
                # Save a reconnect position even if no result arrives yet.
                yield f"id: {cursor}\n\n"
            while not await request.is_disconnected():
                # Database calls are synchronous; keep them off the event loop.
                batch = await run_in_threadpool(_stream_batch, app.state.engine, cursor)
                for event_id, payload in batch:
                    if await request.is_disconnected():
                        return
                    # SSE requires a data prefix on every line of the JSON.
                    lines = payload.replace("\r\n", "\n").replace("\r", "\n").split("\n")
                    cursor = event_id
                    heartbeat_at = monotonic() + _STREAM_HEARTBEAT_SECONDS
                    yield f"id: {event_id}\n" + "".join(f"data: {line}\n" for line in lines) + "\n"
                if not batch:
                    if monotonic() >= heartbeat_at:
                        heartbeat_at = monotonic() + _STREAM_HEARTBEAT_SECONDS
                        yield ": heartbeat\n\n"
                    await sleep(_STREAM_POLL_SECONDS)

        return StreamingResponse(
            events(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )
    return app
