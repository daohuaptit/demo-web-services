# Streaming & Async AI Observability Demo

Demo cho `docs/ba.md`: SSE chat stream có TTFT/token metrics/abort và async task queue qua Redis Streams có queue latency, execution time, total latency.

## Run

Start Redis:

```bash
docker compose up -d redis
```

```bash
go run .
```

Mở `http://localhost:8080`.

Nếu port `8080` đang bận:

```bash
PORT=8081 go run .
```

Mở `http://localhost:8081`.

Build binary:

```bash
go build -o web-services-demo .
PORT=8081 ./web-services-demo
```

Server tự load `.env` nếu có. Các biến chính:

```bash
OPENAI_BASE_URL=http://100.68.55.52:20128/v1
OPENAI_API_KEY=...
OPENAI_MODEL=ag/gemini-3-flash
PORT=8080
REDIS_ADDR=localhost:6379
REDIS_STREAM=ai:tasks
REDIS_GROUP=ai-workers
```

## API

- `POST /api/chat/stream` body `{"prompt":"..."}` hoặc `{"messages":[{"role":"user","content":"..."}]}` trả SSE JSON event `token`, `done`, `error`.
- `POST /api/tasks` body `{"prompt":"..."}` trả `202 Accepted` sau khi enqueue bằng Redis `XADD`.
- `GET /api/tasks` trả danh sách task và metrics.
- `GET /api/tasks/{task_id}` trả chi tiết một task.

## Queue stack

- Message queue: Redis Streams.
- Producer: `POST /api/tasks` tạo task status rồi `XADD` vào stream `ai:tasks`.
- Worker: consumer group `ai-workers` dùng `XREADGROUP`, xử lý LLM, cập nhật status, rồi `XACK`.
- Task status: lưu JSON trong Redis key `task:{task_id}`; dashboard order lưu ở list `tasks:order`.

## Demo flow

1. Tab `Chat Stream`: nhập prompt dài, bấm `Send`, xem TTFT, token count, tốc độ token/s; bấm `Stop Generation` để backend log client abort.
2. Tab `Async Task`: bấm `Submit 3 Tasks`, quan sát `PENDING -> PROCESSING -> SUCCESS`; chọn `Metrics` để xem queue latency, execution time và total latency.
