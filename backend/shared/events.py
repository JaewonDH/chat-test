"""
Minimal AG-UI event schema used to bridge LangGraph -> Redis Streams -> SSE.

Reference: AG-UI protocol event taxonomy. We implement the subset needed for
streaming assistant text; extend with tool-call / state events as your graph grows.
"""
from __future__ import annotations

import time
import uuid
from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


def _now_ms() -> int:
    return int(time.time() * 1000)


def new_id() -> str:
    return str(uuid.uuid4())


class BaseEvent(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    type: str
    timestamp: int = Field(default_factory=_now_ms)
    raw_event: Optional[Any] = Field(default=None, alias="rawEvent")


class RunStartedEvent(BaseEvent):
    type: Literal["RUN_STARTED"] = "RUN_STARTED"
    thread_id: str = Field(alias="threadId")
    run_id: str = Field(alias="runId")


class RunFinishedEvent(BaseEvent):
    type: Literal["RUN_FINISHED"] = "RUN_FINISHED"
    thread_id: str = Field(alias="threadId")
    run_id: str = Field(alias="runId")


class RunErrorEvent(BaseEvent):
    type: Literal["RUN_ERROR"] = "RUN_ERROR"
    message: str
    code: Optional[str] = None


class TextMessageStartEvent(BaseEvent):
    type: Literal["TEXT_MESSAGE_START"] = "TEXT_MESSAGE_START"
    message_id: str = Field(alias="messageId")
    role: Literal["assistant"] = "assistant"


class TextMessageContentEvent(BaseEvent):
    type: Literal["TEXT_MESSAGE_CONTENT"] = "TEXT_MESSAGE_CONTENT"
    message_id: str = Field(alias="messageId")
    delta: str


class TextMessageEndEvent(BaseEvent):
    type: Literal["TEXT_MESSAGE_END"] = "TEXT_MESSAGE_END"
    message_id: str = Field(alias="messageId")
