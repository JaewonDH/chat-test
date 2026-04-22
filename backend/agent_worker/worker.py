"""
Agent Worker
============

Consumes jobs from a Redis Streams consumer group, runs the LangGraph, and
publishes AG-UI events back to per-thread event streams. Horizontally scalable:
just launch more worker processes — each one grabs a unique consumer name and
Redis distributes jobs across the group.

Reliability features:
  * Consumer group with XACK / PEL            -> at-least-once delivery
  * XAUTOCLAIM on idle messages               -> recovers jobs from dead workers
  * Per-message delivery-count check          -> moves poisoned jobs to DLQ
  * MAXLEN + EXPIRE on event streams          -> bounded memory
  * Graceful SIGINT/SIGTERM shutdown          -> does not lose in-flight jobs
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import socket
from typing import Any

import redis.asyncio as aioredis
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from redis.exceptions import ResponseError

from agent_worker.graph import build_graph
from shared.config import settings
from shared.events import (
    BaseEvent,
    RunErrorEvent,
    RunFinishedEvent,
    RunStartedEvent,
)

logger = logging.getLogger("worker")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


# ---------------------------------------------------------------------------
# Event publishing
# ---------------------------------------------------------------------------

class EventPublisher:
    """
    Wraps XADD for per-thread event streams. Applies MAXLEN + EXPIRE so that
    a thread that is never read eventually garbage-collects itself.
    """

    def __init__(self, client: aioredis.Redis) -> None:
        self.client = client

    async def publish(self, thread_id: str, event: BaseEvent) -> None:
        stream = f"{settings.event_stream_prefix}{thread_id}"
        payload = event.model_dump_json(by_alias=True)
        pipe = self.client.pipeline(transaction=False)
        pipe.xadd(
            stream,
            {"type": event.type, "data": payload},
            maxlen=settings.event_stream_maxlen,
            approximate=True,
        )
        pipe.expire(stream, settings.event_stream_ttl_seconds)
        await pipe.execute()


# ---------------------------------------------------------------------------
# Job handling
# ---------------------------------------------------------------------------

def _to_lc_messages(messages: list[dict[str, Any]]) -> list[Any]:
    out: list[Any] = []
    for m in messages:
        role = m.get("role")
        content = m.get("content", "")
        if role == "user":
            out.append(HumanMessage(content=content))
        elif role == "assistant":
            out.append(AIMessage(content=content))
        elif role == "system":
            out.append(SystemMessage(content=content))
    return out


async def handle_job(graph: Any, publisher: EventPublisher, fields: dict[str, str]) -> None:
    thread_id = fields["thread_id"]
    run_id = fields["run_id"]
    payload = json.loads(fields["payload"])

    await publisher.publish(
        thread_id, RunStartedEvent(threadId=thread_id, runId=run_id)
    )

    try:
        await graph.ainvoke(
            {
                "messages": _to_lc_messages(payload.get("messages", [])),
                "thread_id": thread_id,
                "run_id": run_id,
            }
        )
    except Exception as e:  # noqa: BLE001
        logger.exception("graph failure thread=%s run=%s", thread_id, run_id)
        await publisher.publish(thread_id, RunErrorEvent(message=str(e)))
        raise

    await publisher.publish(
        thread_id, RunFinishedEvent(threadId=thread_id, runId=run_id)
    )


# ---------------------------------------------------------------------------
# Consumer loop
# ---------------------------------------------------------------------------

async def _ensure_group(client: aioredis.Redis) -> None:
    try:
        await client.xgroup_create(
            name=settings.job_stream,
            groupname=settings.job_group,
            id="$",
            mkstream=True,
        )
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


async def _route_to_dlq_or_ack(
    client: aioredis.Redis, entry_id: str, fields: dict[str, str], error: Exception
) -> None:
    """
    Look up delivery count in the PEL. If we have exceeded max retries, move
    the message to the DLQ and ACK so it does not loop forever. Otherwise
    leave it in the PEL — XAUTOCLAIM or the next XREADGROUP will retry it.
    """
    pending = await client.xpending_range(
        name=settings.job_stream,
        groupname=settings.job_group,
        min=entry_id,
        max=entry_id,
        count=1,
    )
    delivered = pending[0]["times_delivered"] if pending else 1

    if delivered >= settings.max_retries:
        logger.warning("sending %s to DLQ after %s deliveries: %s", entry_id, delivered, error)
        await client.xadd(
            settings.dlq_stream,
            {**fields, "error": str(error), "attempts": str(delivered)},
        )
        await client.xack(settings.job_stream, settings.job_group, entry_id)


async def _reclaim_stuck(client: aioredis.Redis, consumer: str):
    """
    XAUTOCLAIM anything idle longer than the threshold so that if a worker
    crashes mid-run, someone else picks the job up. Returns the claimed
    entries (or []).
    """
    try:
        next_id, claimed, _deleted = await client.xautoclaim(
            name=settings.job_stream,
            groupname=settings.job_group,
            consumername=consumer,
            min_idle_time=settings.autoclaim_idle_ms,
            start_id="0-0",
            count=10,
        )
        return claimed
    except ResponseError:
        # Older Redis or race with group creation -> no-op.
        return []


async def run_worker() -> None:
    client = aioredis.from_url(settings.redis_url, decode_responses=True)
    publisher = EventPublisher(client)
    graph = build_graph(publisher)

    await _ensure_group(client)

    consumer_name = f"{socket.gethostname()}-{os.getpid()}"
    logger.info(
        "worker=%s group=%s stream=%s online", consumer_name, settings.job_group, settings.job_stream
    )

    stop = asyncio.Event()

    def _handle_signal(*_: Any) -> None:
        logger.info("shutdown signal received")
        stop.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handle_signal)
        except NotImplementedError:
            # Windows: SIGTERM not supported via add_signal_handler; Ctrl+C
            # still works because asyncio surfaces KeyboardInterrupt.
            pass

    try:
        while not stop.is_set():
            # 1) Try to reclaim messages idle on other (dead?) consumers.
            claimed = await _reclaim_stuck(client, consumer_name)

            # 2) Pull any brand new jobs.
            try:
                resp = await client.xreadgroup(
                    groupname=settings.job_group,
                    consumername=consumer_name,
                    streams={settings.job_stream: ">"},
                    count=1,
                    block=5_000,
                )
            except ResponseError as e:
                logger.error("xreadgroup error: %s", e)
                await asyncio.sleep(1)
                continue

            batches: list[tuple[str, dict[str, str]]] = list(claimed)
            if resp:
                for _s, entries in resp:
                    batches.extend(entries)

            if not batches:
                continue

            for entry_id, fields in batches:
                try:
                    await handle_job(graph, publisher, fields)
                    await client.xack(settings.job_stream, settings.job_group, entry_id)
                except Exception as e:  # noqa: BLE001
                    await _route_to_dlq_or_ack(client, entry_id, fields, e)
    finally:
        await client.aclose()
        logger.info("worker=%s offline", consumer_name)


def main() -> None:
    try:
        asyncio.run(run_worker())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
