"""
End-to-end smoke test: exercises the full fire-and-forget flow without a browser.

  1. POST /agent/run with a single user message.
  2. Immediately close — simulates "user closed the browser".
  3. Sleep a bit, then GET /agent/history/<thread> and verify we got a
     RUN_FINISHED + at least one TEXT_MESSAGE_CONTENT.

Run the API server + at least one worker first, then:
    python -m tests.smoke
"""
from __future__ import annotations

import asyncio
import json
import sys
import uuid

import httpx

API = "http://localhost:8000"


async def main() -> int:
    thread_id = str(uuid.uuid4())
    async with httpx.AsyncClient(timeout=10.0) as c:
        r = await c.post(
            f"{API}/agent/run",
            json={
                "threadId": thread_id,
                "messages": [{"role": "user", "content": "Say hi in one short sentence."}],
            },
        )
        r.raise_for_status()
        print("enqueued:", r.json())

    # Wait for the worker to process (tune if you use a slow model).
    await asyncio.sleep(15)

    async with httpx.AsyncClient(timeout=10.0) as c:
        h = await c.get(f"{API}/agent/history/{thread_id}")
        h.raise_for_status()
        events = h.json()["events"]

    types = [e["type"] for e in events]
    print("event types:", types)

    text = ""
    for e in events:
        if e["type"] == "TEXT_MESSAGE_CONTENT":
            text += json.loads(e["data"]).get("delta", "")
    print("assistant text:", repr(text))

    ok = "RUN_FINISHED" in types and text
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
