import { useEffect, useMemo, useState } from "react";
import {
  AssistantRuntimeProvider,
  Thread,
  type ThreadMessageLike,
} from "@assistant-ui/react";
import { loadInitialMessages, useAGUIRuntime } from "./runtime/aguiRuntime";

const API_BASE = "";

function useThreadId(): [string, () => void] {
  const [threadId, setThreadId] = useState(() => {
    const existing = localStorage.getItem("agui:threadId");
    if (existing) return existing;
    const fresh = crypto.randomUUID();
    localStorage.setItem("agui:threadId", fresh);
    return fresh;
  });
  const reset = () => {
    const fresh = crypto.randomUUID();
    localStorage.setItem("agui:threadId", fresh);
    localStorage.removeItem(`agui:lastId:${threadId}`);
    setThreadId(fresh);
  };
  return [threadId, reset];
}

export default function App() {
  const [threadId, resetThread] = useThreadId();
  const [initial, setInitial] = useState<ThreadMessageLike[] | null>(null);

  useEffect(() => {
    let cancelled = false;
    loadInitialMessages(API_BASE, threadId).then((msgs) => {
      if (!cancelled) setInitial(msgs);
    });
    return () => {
      cancelled = true;
    };
  }, [threadId]);

  if (initial === null) {
    return (
      <div className="h-full w-full flex items-center justify-center text-sm opacity-70">
        Loading thread…
      </div>
    );
  }

  return <Ready threadId={threadId} initial={initial} resetThread={resetThread} />;
}

function Ready({
  threadId,
  initial,
  resetThread,
}: {
  threadId: string;
  initial: ThreadMessageLike[];
  resetThread: () => void;
}) {
  const runtime = useAGUIRuntime({ apiBase: API_BASE, threadId });

  // Seed the thread with any prior assistant turns recovered from Redis.
  useEffect(() => {
    if (initial.length === 0) return;
    try {
      // Best-effort: assistant-ui exposes imperative thread APIs via runtime.
      (runtime as any).switchToThread?.({ messages: initial });
    } catch {
      /* noop */
    }
  }, [runtime, initial]);

  const shortId = useMemo(() => threadId.slice(0, 8), [threadId]);

  return (
    <AssistantRuntimeProvider runtime={runtime}>
      <div className="h-screen flex flex-col">
        <header className="flex items-center justify-between px-4 py-2 border-b border-white/10">
          <div className="text-sm opacity-80">
            Async ChatBot · AG-UI · thread <code>{shortId}</code>
          </div>
          <button
            onClick={resetThread}
            className="text-xs px-3 py-1 rounded bg-white/10 hover:bg-white/20"
          >
            New thread
          </button>
        </header>
        <main className="flex-1 min-h-0">
          <Thread />
        </main>
      </div>
    </AssistantRuntimeProvider>
  );
}
