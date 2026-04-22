/**
 * AG-UI <-> assistant-ui bridge.
 *
 * - POST /agent/run      : enqueue the turn (returns immediately)
 * - GET  /agent/stream   : stream AG-UI events via SSE (resumable)
 *
 * Persists the `Last-Event-ID` in localStorage per thread so that closing +
 * reopening the browser re-connects the SSE stream from the same cursor.
 */
import {
  useLocalRuntime,
  type ChatModelAdapter,
  type ChatModelRunResult,
  type ThreadMessageLike,
} from "@assistant-ui/react";
import { useMemo } from "react";

const LAST_ID_KEY = (thread: string) => `agui:lastId:${thread}`;

function toWireMessage(m: { role: string; content: any }): { role: string; content: string } {
  // assistant-ui messages carry structured content parts; collapse to text for the wire.
  if (typeof m.content === "string") return { role: m.role, content: m.content };
  const text = (m.content as any[])
    .map((p) => (p.type === "text" ? p.text : ""))
    .join("");
  return { role: m.role, content: text };
}

interface SSEFrame {
  id?: string;
  event: string;
  data: string;
}

async function* parseSSE(
  body: ReadableStream<Uint8Array>,
  abortSignal: AbortSignal,
): AsyncGenerator<SSEFrame> {
  const reader = body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = "";
  try {
    while (!abortSignal.aborted) {
      const { value, done } = await reader.read();
      if (done) return;
      buffer += value;

      let sep: number;
      while ((sep = buffer.indexOf("\n\n")) !== -1) {
        const raw = buffer.slice(0, sep);
        buffer = buffer.slice(sep + 2);

        let event = "message";
        let data = "";
        let id: string | undefined;
        for (const line of raw.split("\n")) {
          if (line.startsWith("event:")) event = line.slice(6).trim();
          else if (line.startsWith("data:"))
            data += (data ? "\n" : "") + line.slice(5).replace(/^ /, "");
          else if (line.startsWith("id:")) id = line.slice(3).trim();
        }
        yield { id, event, data };
      }
    }
  } finally {
    reader.releaseLock();
  }
}

export interface AGUIRuntimeOptions {
  apiBase: string;
  threadId: string;
}

export function createAGUIAdapter({ apiBase, threadId }: AGUIRuntimeOptions): ChatModelAdapter {
  return {
    async *run({ messages, abortSignal }): AsyncGenerator<ChatModelRunResult> {
      // 1) Enqueue the run. Returns once the job is durable in Redis.
      const enqRes = await fetch(`${apiBase}/agent/run`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          threadId,
          messages: messages.map((m) => toWireMessage(m as any)),
        }),
        signal: abortSignal,
      });
      if (!enqRes.ok) {
        throw new Error(`enqueue failed: ${enqRes.status} ${await enqRes.text()}`);
      }

      // 2) Stream AG-UI events. Resume from stored cursor if present.
      yield* streamUntilFinished({ apiBase, threadId, abortSignal });
    },
  };
}

async function* streamUntilFinished({
  apiBase,
  threadId,
  abortSignal,
}: {
  apiBase: string;
  threadId: string;
  abortSignal: AbortSignal;
}): AsyncGenerator<ChatModelRunResult> {
  const lastIdKey = LAST_ID_KEY(threadId);
  // `$` means "only brand-new entries since now" on the backend; for fresh runs we
  // clear the persisted id so we only see events from this turn onward.
  localStorage.removeItem(lastIdKey);
  let cursor = "$";

  // Retry loop: EventSource-style auto-reconnect.
  while (!abortSignal.aborted) {
    const url = `${apiBase}/agent/stream/${encodeURIComponent(
      threadId,
    )}?last_event_id=${encodeURIComponent(cursor)}`;
    const res = await fetch(url, {
      headers: { Accept: "text/event-stream" },
      signal: abortSignal,
    });
    if (!res.ok || !res.body) throw new Error(`stream failed: ${res.status}`);

    let text = "";
    let currentMessageId: string | null = null;
    let sawTerminal = false;

    try {
      for await (const frame of parseSSE(res.body, abortSignal)) {
        if (frame.id) {
          cursor = frame.id;
          localStorage.setItem(lastIdKey, frame.id);
        }
        if (frame.event === "ping") continue;

        let data: any;
        try {
          data = JSON.parse(frame.data);
        } catch {
          continue;
        }

        switch (frame.event) {
          case "RUN_STARTED":
            // cosmetic: could surface status in UI
            break;
          case "TEXT_MESSAGE_START":
            currentMessageId = data.messageId;
            text = "";
            yield { content: [{ type: "text", text }] };
            break;
          case "TEXT_MESSAGE_CONTENT":
            text += data.delta ?? "";
            yield { content: [{ type: "text", text }] };
            break;
          case "TEXT_MESSAGE_END":
            yield { content: [{ type: "text", text }] };
            break;
          case "RUN_FINISHED":
            sawTerminal = true;
            return;
          case "RUN_ERROR":
            sawTerminal = true;
            throw new Error(data.message || "agent error");
        }
      }
    } catch (e) {
      if (abortSignal.aborted) return;
      // Transient network error -> reconnect with the last cursor.
      await new Promise((r) => setTimeout(r, 1000));
      continue;
    }

    if (sawTerminal) return;
    // Server closed the stream without a terminal event (rare) -> reconnect.
  }
}

/**
 * Fetch the thread's AG-UI event history and rebuild the assistant-ui message
 * list. Used on mount to restore the conversation after a browser reload.
 */
export async function loadInitialMessages(
  apiBase: string,
  threadId: string,
): Promise<ThreadMessageLike[]> {
  const res = await fetch(`${apiBase}/agent/history/${encodeURIComponent(threadId)}`);
  if (!res.ok) return [];
  const body = (await res.json()) as {
    events: { id: string; type: string; data: string }[];
  };

  const messages: ThreadMessageLike[] = [];
  const assistantBuffers = new Map<string, string>();

  for (const evt of body.events) {
    let parsed: any;
    try {
      parsed = JSON.parse(evt.data);
    } catch {
      continue;
    }
    switch (evt.type) {
      case "TEXT_MESSAGE_START":
        assistantBuffers.set(parsed.messageId, "");
        break;
      case "TEXT_MESSAGE_CONTENT": {
        const prev = assistantBuffers.get(parsed.messageId) ?? "";
        assistantBuffers.set(parsed.messageId, prev + (parsed.delta ?? ""));
        break;
      }
      case "TEXT_MESSAGE_END": {
        const text = assistantBuffers.get(parsed.messageId) ?? "";
        messages.push({ role: "assistant", content: [{ type: "text", text }] });
        break;
      }
    }
  }
  return messages;
}

export function useAGUIRuntime(opts: AGUIRuntimeOptions) {
  const adapter = useMemo(() => createAGUIAdapter(opts), [opts.apiBase, opts.threadId]);
  return useLocalRuntime(adapter);
}
