"""
LangGraph definition.

Single streaming node that calls the LLM and publishes AG-UI TEXT_MESSAGE_*
events as tokens arrive. Extend with tool / router nodes as needed — the
publisher/state shape stays the same.
"""
from __future__ import annotations

import os
from typing import Annotated, Any, TypedDict

from langchain_core.messages import AIMessage, BaseMessage
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages

from shared.config import settings
from shared.events import (
    TextMessageContentEvent,
    TextMessageEndEvent,
    TextMessageStartEvent,
    new_id,
)


class AgentState(TypedDict):
    messages: Annotated[list[BaseMessage], add_messages]
    thread_id: str
    run_id: str


def _build_llm():
    # Lazy import so the worker can boot without the optional OpenAI dep in
    # environments that inject a different ChatModel.
    from langchain_openai import ChatOpenAI

    api_key = settings.openai_api_key or os.getenv("OPENAI_API_KEY", "")
    if not api_key:
        raise RuntimeError(
            "OPENAI_API_KEY is not set. Put it in backend/.env or the environment."
        )
    return ChatOpenAI(
        model=settings.model_name,
        temperature=0.7,
        streaming=True,
        api_key=api_key,
    )


def build_graph(publisher) -> Any:
    """
    `publisher` is any object with `async publish(thread_id, event)`.
    The graph is compiled once per worker and reused across jobs.
    """
    llm = _build_llm()

    async def agent_node(state: AgentState) -> dict[str, Any]:
        message_id = new_id()
        thread_id = state["thread_id"]

        await publisher.publish(
            thread_id, TextMessageStartEvent(messageId=message_id)
        )

        chunks: list[str] = []
        async for chunk in llm.astream(state["messages"]):
            delta = chunk.content or ""
            if not delta:
                continue
            chunks.append(delta if isinstance(delta, str) else str(delta))
            await publisher.publish(
                thread_id,
                TextMessageContentEvent(messageId=message_id, delta=chunks[-1]),
            )

        await publisher.publish(
            thread_id, TextMessageEndEvent(messageId=message_id)
        )

        return {"messages": [AIMessage(content="".join(chunks))]}

    graph = StateGraph(AgentState)
    graph.add_node("agent", agent_node)
    graph.add_edge(START, "agent")
    graph.add_edge("agent", END)
    return graph.compile()
