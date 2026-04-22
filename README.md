# Async ChatBot (AG-UI · LangGraph · Redis Streams)

비동기 백그라운드 실행을 지원하는 레퍼런스 챗봇 구현.
브라우저를 닫아도 Agent는 Redis Streams 위에서 계속 동작하며, 재접속 시
`Last-Event-ID`로 끊긴 지점부터 SSE를 이어 받는다.

```
[React + assistant-ui]
       │  SSE (AG-UI events)
       ▼
[API Server :8000] ─XADD→ chat:jobs ─────► [Worker × N] ─XADD→ chat:events:<thread>
       ▲                                        │
       └──────────── XREAD ─────────────────────┘
```

## 구성

```
backend/
  shared/           설정 + AG-UI 이벤트 스키마
  api_server/       FastAPI (POST /agent/run, GET /agent/stream/{thread})
  agent_worker/     LangGraph 실행 + Redis 컨슈머 그룹 + DLQ + XAUTOCLAIM
  tests/smoke.py    end-to-end smoke test
frontend/
  src/runtime/      assistant-ui ↔ AG-UI SSE 어댑터
  src/App.tsx       thread 복원 + 재접속 로직
docker-compose.yml  Redis 7
```

## 1. Redis 기동

```bash
docker compose up -d redis
```

## 2. 백엔드

```bash
cd backend
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
cp .env.example .env                # OPENAI_API_KEY 입력
```

두 개의 프로세스를 기동한다 (별도 터미널):

```bash
# 터미널 A  — API 서버
./run_api.sh        # Windows: ./run_api.ps1

# 터미널 B  — Agent Worker (원하는 만큼 늘릴 수 있다)
./run_worker.sh     # Windows: ./run_worker.ps1
```

Health check:

```bash
curl http://localhost:8000/health
```

End-to-end smoke:

```bash
PYTHONPATH=. python -m tests.smoke
```

## 3. 프론트엔드

```bash
cd frontend
npm install
npm run dev
```

<http://localhost:5173> 접속. Vite dev server가 `/agent/*`와 `/health`를
`:8000`으로 프록시한다.

## 시나리오 테스트

### 브라우저 종료 → 백그라운드 수행 확인

1. 웹 UI에 "긴 답변이 필요한 질문" 입력 후 즉시 탭 닫기.
2. 15초 쯤 후 다시 열기 → 직전 thread가 복원되고 완성된 답변이 표시.

브라우저 없이 같은 플로우:

```bash
# 작업 큐잉
curl -X POST http://localhost:8000/agent/run \
  -H "Content-Type: application/json" \
  -d '{"threadId":"demo-1","messages":[{"role":"user","content":"hi"}]}'

# 잠시 후 이벤트 히스토리 확인
curl http://localhost:8000/agent/history/demo-1 | jq
```

### Worker 수평 확장

```bash
./run_worker.sh &
./run_worker.sh &
./run_worker.sh &
```

세 워커가 같은 컨슈머 그룹에 붙어 작업을 분산한다. 하나를 `kill`해도
다른 워커가 `XAUTOCLAIM`으로 미처리 작업을 자동 인수한다.

### 재시도 / DLQ

`MAX_RETRIES` 초과 시 `chat:jobs:dlq` 스트림으로 이관된다:

```bash
docker exec chat-redis redis-cli XLEN chat:jobs:dlq
docker exec chat-redis redis-cli XRANGE chat:jobs:dlq - + COUNT 5
```

## 설정값

`backend/.env` — `.env.example` 참고.

| Key | 기본값 | 설명 |
|---|---|---|
| `REDIS_URL` | `redis://localhost:6379/0` | Redis 접속 |
| `MODEL_NAME` | `gpt-4o-mini` | LangChain ChatOpenAI 모델 |
| `JOB_STREAM` | `chat:jobs` | 작업 큐 스트림 키 |
| `JOB_GROUP` | `agents` | Consumer group |
| `EVENT_STREAM_PREFIX` | `chat:events:` | 세션별 이벤트 스트림 prefix |
| `DLQ_STREAM` | `chat:jobs:dlq` | Dead letter queue |
| `MAX_RETRIES` | `3` | 재시도 후 DLQ 이관 |
| `EVENT_STREAM_TTL_SECONDS` | `86400` | 세션 스트림 TTL |
| `EVENT_STREAM_MAXLEN` | `10000` | 세션 스트림 최대 길이 |
| `AUTOCLAIM_IDLE_MS` | `60000` | Idle PEL 자동 재할당 임계 |

## 구현 메모

- **Submit/stream 분리**: `POST /agent/run`은 XADD만 하고 즉시 리턴.
  실제 실행은 워커 풀에서 수행되므로 HTTP 요청 수명과 독립적이다.
- **`Last-Event-ID` 재개**: SSE 엔드포인트가 `Last-Event-ID` 헤더와
  `?last_event_id=` 쿼리 모두 지원. 프론트는 entry id를 localStorage에
  저장해 두었다가 재접속 시 그 다음 이벤트부터 읽는다.
- **At-least-once**: XACK 전에 실패하면 다른 워커가 같은 job을 다시 받는다.
  LangGraph 노드를 idempotent하게 유지하거나 run_id 단위로 중복 판정 필요.
- **Backpressure / 메모리**: 세션 스트림은 `MAXLEN` + `EXPIRE`로 자동 정리.
- **확장 포인트**: `shared/events.py`에 `TOOL_CALL_*`, `STATE_DELTA` 등
  AG-UI 이벤트를 추가한 뒤 LangGraph 노드에서 `publisher.publish()`로 쏘면 된다.
