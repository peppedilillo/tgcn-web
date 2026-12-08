"""Read saved typed circulars through HTTP lookups and a live event stream.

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
from fastapi import Path
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.openapi.docs import get_redoc_html
from fastapi.responses import HTMLResponse
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from pydantic import ConfigDict
from sqlalchemy import Engine
from sqlalchemy import exc
from sqlalchemy import text
from starlette.concurrency import run_in_threadpool
from starlette.types import ASGIApp
from starlette.types import Receive
from starlette.types import Scope
from starlette.types import Send
from tgcn import TypedCircular

from . import samples
from .db import database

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


class Event(BaseModel):
    """An event with typed circulars."""

    model_config = ConfigDict(use_attribute_docstrings=True)

    eventId: str
    """GCN event ID, like `GRB 261122B`."""

    circularIds: list[int]
    """NASA IDs of the event's circulars, oldest first."""


class _HeadAsGet:
    """Answer HEAD with the headers GET would send, and no body."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http" or scope["method"] != "HEAD":
            return await self.app(scope, receive, send)

        async def headers_only(message):
            # End the response after the headers. The app then sees a
            # disconnect, so even the stream stops right away.
            if message["type"] == "http.response.start":
                await send(message)
                await send({"type": "http.response.body", "body": b"", "more_body": False})

        await self.app({**scope, "method": "GET"}, receive, headers_only)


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
        version="v1",
        # The license covers the typed circulars. The code is MIT, see the repository.
        license_info={"name": "CC BY 4.0", "url": "https://creativecommons.org/licenses/by/4.0/"},
        contact={"name": "Giuseppe Dilillo", "email": "giuseppe.dilillo@inaf.it", "url": "https://tgcn.eu/"},
        description=(
            "Download and stream machine-readable NASA GCN Circulars parsed "
            "with [tgcn](https://github.com/peppedilillo/tgcn). Results are "
            "extracted automatically by large language models and may contain "
            "errors. The original GCN Circular is the authoritative source: "
            "check it at "
            "[gcn.nasa.gov/circulars](https://gcn.nasa.gov/circulars).\n\n"
            "To keep this service fast for everyone, we limit how many "
            "requests each IP address can make. If you get an HTTP 429 "
            "response, please wait a few seconds and try again."
        ),
        # ReDoc shows these below each section heading.
        openapi_tags=[
            {
                "name": "Typed Circulars",
                "description": (
                    "A typed circular is a NASA GCN Circular turned into data "
                    "your code can read. Its `claims` block describes each "
                    "subject the circular discusses, like a gamma-ray burst or "
                    "its optical counterpart. A "
                    "[claim](https://peppedilillo.github.io/tgcn/claims/) says "
                    "what the subject is, how it relates to the others, and "
                    "what was "
                    "[measured](https://peppedilillo.github.io/tgcn/quantities/), "
                    "such as its position, brightness or redshift. Every "
                    "measurement points back to the exact text it came from, "
                    "so you can always check it against the original. The "
                    "`info` block holds the circular's NASA ID, version and "
                    "event, along with details on how we parsed it.\n\n"
                    "In Python, the tgcn package loads each one as a "
                    "`tgcn.TypedCircular` object that you can "
                    "[explore](https://peppedilillo.github.io/tgcn/typed-circulars/)."
                ),
            },
            {
                "name": "Events",
                "description": (
                    "An event is the transient a circular reports on, like "
                    "`GRB 261122B`. A typed circular has at most one event, "
                    "taken from the `eventId` field of the original and kept "
                    "in the `info.eventId` field."
                ),
            },
        ],
        lifespan=lifespan,
        redoc_url=None,
        # Swagger UI can't render ReDoc's x-codeSamples and dumps them as raw JSON.
        swagger_ui_parameters={"showExtensions": False},
    )
    # Public and read-only, so any website may call it from the browser.
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET"],
        allow_headers=["Last-Event-ID"],
    )
    # Pages of JSON shrink a lot when compressed. Starlette leaves the stream alone.
    # Level 6 compresses about as well as the default 9 for much less CPU.
    app.add_middleware(GZipMiddleware, minimum_size=1000, compresslevel=6)
    # Uptime monitors often check with HEAD.
    app.add_middleware(_HeadAsGet)

    @app.get("/health", include_in_schema=False)
    def health() -> dict[str, str]:
        """Report that the API is up and can reach the database."""
        with app.state.engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        return {"status": "ok"}

    @app.get("/redoc", include_in_schema=False)
    def redoc(request: Request) -> HTMLResponse:
        """Serve ReDoc, hiding labels like "(Eventid)" that Pydantic adds."""
        root_path = request.scope.get("root_path", "").rstrip("/")
        page = get_redoc_html(openapi_url=root_path + app.openapi_url, title=f"{app.title} - ReDoc")
        return HTMLResponse(page.body.decode().replace("<redoc ", "<redoc hide-schema-titles "))

    def openapi() -> dict:
        """Build the docs schema, minus the stream's 422.

        FastAPI lists a 422 for every route with parameters, but the stream
        checks its own and never returns one.
        """
        schema = FastAPI.openapi(app)
        schema["paths"]["/v1/stream"]["get"]["responses"].pop("422", None)
        return schema

    app.openapi = openapi

    # Public routes live under a version prefix so they can change without breaking clients.
    v1 = APIRouter(prefix="/v1")

    # Optional parameters skip `| None` here and below, which the docs would show as "or null".
    @v1.get(
        "/circulars",
        summary="List typed circulars",
        operation_id="listCirculars",
        tags=["Typed Circulars"],
        response_model=list[TypedCircular],
        responses={200: {"description": "A list of typed circulars."}},
        openapi_extra={"x-codeSamples": samples.CIRCULARS},
    )
    def circulars(
        before: int = Query(
            None,
            description="Return circulars with a NASA ID lower than this.",
        ),
        limit: int = Query(
            100,
            ge=1,
            le=1000,
            description="Return at most this many circulars.",
        ),
        event_id: str = Query(
            None,
            alias="eventId",
            description="Return only circulars with this event ID.",
            examples=["GRB 261122B"],
        ),
    ) -> Response:
        """List typed circulars, newest first, optionally filtering by an event ID.

        For edited circulars, returns their latest version. Returns `[]` when
        nothing matches. To read older circulars, pass the last item's
        `info.circularId` as `before`. A page shorter than `limit` is the last
        one.
        """
        # PostgreSQL cannot store NUL, so this value cannot match an event.
        if event_id is not None and "\x00" in event_id:
            return Response("[]", media_type="application/json")
        # Filter only on the parameters the client sent.
        before_filter = "AND revision.external_id < :before" if before is not None else ""
        event_filter = "AND revision.event_id = :event_id" if event_id is not None else ""
        with app.state.engine.connect() as connection:
            tcirculars = (
                connection.execute(
                    text(f"""
                    SELECT latest_parse.output
                    FROM current_revisions AS revision
                    {_LOOKUP_PARSE}
                    WHERE true {before_filter} {event_filter}
                    ORDER BY revision.external_id DESC
                    LIMIT :limit
                """),
                    {"before": before, "limit": limit, "event_id": event_id},
                )
                .scalars()
                .all()
            )
        return Response("[" + ", ".join(tcirculars) + "]", media_type="application/json")

    @v1.get(
        "/circulars/{id}",
        summary="Get a typed circular",
        operation_id="getCircular",
        tags=["Typed Circulars"],
        response_model=TypedCircular,
        responses={
            200: {"description": "The typed circular."},
            404: {"description": "No typed circular with this ID."},
        },
        openapi_extra={"x-codeSamples": samples.CIRCULAR},
    )
    def circular(id: int = Path(description="NASA circular ID.", examples=[46336])) -> Response:
        """Get a typed circular by its NASA ID.

        Returns the latest version if the circular has been edited, or HTTP 404
        if it doesn't exist or hasn't been parsed yet.
        """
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
            raise HTTPException(404, "Typed circular not found")
        return Response(payload, media_type="application/json")

    @v1.get(
        "/events",
        summary="List events",
        operation_id="listEvents",
        tags=["Events"],
        responses={200: {"description": "Events, newest first."}},
        openapi_extra={"x-codeSamples": samples.EVENTS},
    )
    def events(
        before: int = Query(
            None,
            description="Return events whose first circular has a NASA ID lower than this.",
        ),
        limit: int = Query(
            100,
            ge=1,
            le=1000,
            description="Return at most this many events.",
        ),
    ) -> list[Event]:
        """Events come newest first, ordered by their first circular.

        Only events with typed circulars are listed. To read older events, pass
        the last item's `circularIds[0]` as `before`. A page shorter than
        `limit` is the last one. Use `/v1/circulars?eventId=...` to download an
        event's typed circulars.
        """
        before_filter = "HAVING min(revision.external_id) < :before" if before is not None else ""
        with app.state.engine.connect() as connection:
            rows = connection.execute(
                text(f"""
                    SELECT revision.event_id, array_agg(revision.external_id ORDER BY revision.external_id)
                    FROM current_revisions AS revision
                    WHERE revision.event_id IS NOT NULL
                      AND EXISTS (SELECT 1 FROM parsed WHERE circular_id = revision.id)
                    GROUP BY revision.event_id
                    {before_filter}
                    ORDER BY min(revision.external_id) DESC
                    LIMIT :limit
                """),
                {"before": before, "limit": limit},
            ).all()
        return [Event(eventId=event_id, circularIds=circular_ids) for event_id, circular_ids in rows]

    app.include_router(v1)

    @v1.get(
        "/stream",
        summary="Stream typed circulars",
        operation_id="streamCirculars",
        tags=["Typed Circulars"],
        response_class=StreamingResponse,
        openapi_extra={"x-codeSamples": samples.STREAM},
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
            400: {"description": "Stream position is not a whole number from 0 to the latest stream event ID."},
        },
    )
    def stream(
        last_event_id: str = Header(
            None,
            alias="Last-Event-ID",
            description="Resume after this stream event ID. Browsers send it automatically when they reconnect.",
        ),
        after: str = Query(
            None,
            description=(
                "Resume after this stream event ID. Use `0` to replay the "
                "whole stream. Ignored if `Last-Event-ID` is set."
            ),
        ),
    ) -> StreamingResponse:
        """Receive new typed circulars in real time.

        Each stream event's `data` is a typed circular. Its `id` is a position
        in the stream, not a circular or event ID. A circular can arrive more
        than once, for example after it is edited. While idle, a heartbeat
        comment is sent about every 20 seconds.

        New connections start at the end of the stream and receive an initial
        `id` to bookmark it. To resume, send your last `id` in `after` or the
        `Last-Event-ID` header. The stream only holds circulars parsed since the
        service went live. For older circulars, use the `/v1/circulars`
        endpoint.

        For users keeping the stream open for long: we do our best to keep
        connections up, but they can drop, for example when we deploy. Monitor
        heartbeats, and reconnect with your last `id` to pick up where you left
        off.
        """
        with app.state.engine.connect() as connection:
            highest = connection.execute(text("SELECT COALESCE(MAX(id), 0) FROM stream_events")).scalar_one()
        # Browsers resend the header on reconnect, so it beats the stale `after` in the URL.
        requested = last_event_id if last_event_id is not None else after
        position = _stream_position(requested, highest)

        async def messages():
            """Poll in short batches without holding a database connection."""
            cursor = position
            heartbeat_at = monotonic() + _STREAM_HEARTBEAT_SECONDS
            if requested is None:
                # Save a reconnect position even if no result arrives yet.
                yield f"id: {cursor}\n\n"
            # StreamingResponse stops this generator when the client disconnects. Don't
            # check `request.is_disconnected()` here: it cancels a scope to return fast,
            # and that cancellation can arrive late and kill a healthy stream.
            while True:
                try:
                    # Database calls are synchronous; keep them off the event loop.
                    batch = await run_in_threadpool(_stream_batch, app.state.engine, cursor)
                except (exc.OperationalError, exc.TimeoutError):
                    # Keep clients connected while the database is down; heartbeats continue.
                    batch = []
                for event_id, payload in batch:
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
            messages(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return app
