"""
API Server
==========

Role: HTTP/SSE gateway between the frontend and the agent workers.

Flow:
  POST /agent/run             -> XADD to chat:jobs  (returns immediately)
  GET  /agent/stream/{thread} -> XREAD on chat:events:<thread>  (SSE)

The submit/stream split is deliberate: the browser can close the SSE stream at
any time and reconnect later with `Last-Event-ID` to resume exactly where it
left off. Workers keep running because the work lives in Redis, not in the
request lifecycle.
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import redis.asyncio as aioredis
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from redis.exceptions import ResponseError
from sse_starlette.sse import EventSourceResponse

from shared.config import settings

logger = logging.getLogger("api")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


# ---------------------------------------------------------------------------
# Lifespan / Redis
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    client = aioredis.from_url(settings.redis_url, decode_responses=True)
    app.state.redis = client

    # Ensure the job stream + consumer group exist. MKSTREAM creates the stream
    # if it does not exist yet, so the first worker does not race with the API.
    try:
        await client.xgroup_create(
            name=settings.job_stream,
            groupname=settings.job_group,
            id="$",
            mkstream=True,
        )
        logger.info("created consumer group %s on %s", settings.job_group, settings.job_stream)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

    try:
        yield
    finally:
        await client.aclose()


app = FastAPI(title="chat-api", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["*"],
)


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

class Message(BaseModel):
    role: str
    content: str


class RunAgentRequest(BaseModel):
    """
    AG-UI-flavoured run input. `thread_id` is the persistent conversation key;
    `run_id` is a single turn. If `run_id` is omitted the server mints one.
    """
    thread_id: str = Field(alias="threadId")
    run_id: str | None = Field(default=None, alias="runId")
    messages: list[Message]
    state: dict[str, Any] | None = None
    tools: list[Any] | None = None
    context: list[Any] | None = None
    forwarded_props: dict[str, Any] | None = Field(default=None, alias="forwardedProps")

    model_config = {"populate_by_name": True}


class RunAgentResponse(BaseModel):
    thread_id: str
    run_id: str


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health")
async def health() -> dict[str, Any]:
    try:
        pong = await app.state.redis.ping()
    except Exception as e:  # noqa: BLE001
        raise HTTPException(503, f"redis down: {e}") from e
    return {"ok": bool(pong)}


@app.post("/agent/run", response_model=RunAgentResponse)
async def run_agent(req: RunAgentRequest) -> RunAgentResponse:
    """
    Enqueue a run. Returns as soon as the job is durable in Redis; the browser
    is then free to disconnect and reconnect to /agent/stream/{thread_id} later.
    """
    run_id = req.run_id or str(uuid.uuid4())
    job = {
        "thread_id": req.thread_id,
        "run_id": run_id,
        "payload": req.model_dump_json(by_alias=True),
    }
    await app.state.redis.xadd(settings.job_stream, job)
    logger.info("enqueued run thread=%s run=%s", req.thread_id, run_id)
    return RunAgentResponse(thread_id=req.thread_id, run_id=run_id)


@app.get("/agent/stream/{thread_id}")
async def stream_events(
    thread_id: str,
    request: Request,
    last_event_id: str | None = None,
    x_last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
):
    """
    SSE endpoint. Honours both the EventSource `Last-Event-ID` header and a
    `?last_event_id=` query param (fetch-based clients). `0` replays the
    whole stream; a concrete XADD id resumes from the next entry.
    """
    cursor = last_event_id or x_last_event_id or "0"
    stream_key = f"{settings.event_stream_prefix}{thread_id}"
    client: aioredis.Redis = app.state.redis

    async def event_generator() -> AsyncIterator[dict[str, Any]]:
        nonlocal cursor
        idle_rounds = 0
        try:
            while True:
                if await request.is_disconnected():
                    return

                # block up to 15s; short enough to detect disconnect + send heartbeat
                resp = await client.xread({stream_key: cursor}, block=15_000, count=200)
                if not resp:
                    idle_rounds += 1
                    yield {"event": "ping", "data": str(idle_rounds)}
                    continue

                idle_rounds = 0
                for _stream, entries in resp:
                    for entry_id, fields in entries:
                        cursor = entry_id
                        event_type = fields.get("type", "message")
                        data = fields.get("data", "")
                        yield {"id": entry_id, "event": event_type, "data": data}

                        if event_type in ("RUN_FINISHED", "RUN_ERROR"):
                            # Graceful EOF so the client stops reconnecting for
                            # this run; a brand new run will create new entries.
                            return
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            logger.exception("stream error thread=%s: %s", thread_id, e)
            yield {"event": "RUN_ERROR", "data": json.dumps({"type": "RUN_ERROR", "message": str(e)})}

    return EventSourceResponse(event_generator(), ping=15)


@app.get("/agent/history/{thread_id}")
async def get_history(thread_id: str) -> dict[str, Any]:
    """Full replay of a thread's event stream. Useful for debugging / tests."""
    stream_key = f"{settings.event_stream_prefix}{thread_id}"
    entries = await app.state.redis.xrange(stream_key, min="-", max="+", count=1000)
    return {
        "thread_id": thread_id,
        "events": [
            {"id": eid, "type": fields.get("type"), "data": fields.get("data")}
            for eid, fields in entries
        ],
    }
