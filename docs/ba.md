Dưới đây là **bản bổ sung BA/Technical Design** cho demo **Streaming Response & Async AI Services**, tập trung vào phần **Observability & Metrics Dashboard**. Phần này mở rộng trực tiếp từ PRD gốc của bạn: hệ thống đã có 2 luồng chính là **SSE Chat Stream** và **Async Task qua Redis/Asynq**, nên ta chỉ cần cắm thêm timestamp + UI metrics để chứng minh hiệu năng khi demo. 

---

# 1. Mục tiêu bổ sung

Demo không chỉ cho thấy hệ thống “chạy được”, mà phải chứng minh được:

| Luồng       | Cần chứng minh                                                                                         |
| ----------- | ------------------------------------------------------------------------------------------------------ |
| Chat Stream | Người dùng thấy token đầu tiên nhanh, stream chạy realtime, có thể abort để tiết kiệm chi phí          |
| Async Task  | Task không block request chính, có queue, có worker xử lý nền, đo được queue latency và execution time |
| Frontend    | Có panel “X-Ray” hiển thị thời gian xử lý trực quan                                                    |
| Backend     | Mỗi request/task đều có timestamp đủ để trace lifecycle                                                |

---

# 2. Thiết kế Metrics cho Tab 1 — Chat Stream

## 2.1 Metrics cần hiển thị

| Metric                | Công thức                                               | Ý nghĩa demo                                  |
| --------------------- | ------------------------------------------------------- | --------------------------------------------- |
| TTFT                  | `first_token_time - start_time`                         | Độ trễ cảm nhận đầu tiên                      |
| Total Generation Time | `done_time - start_time`                                | Tổng thời gian sinh phản hồi                  |
| Tokens Per Second     | `received_tokens / total_generation_time`               | Tốc độ sinh token                             |
| Abort Saving Estimate | `(expected_tokens - received_tokens) / expected_tokens` | Ước tính phần token đã tiết kiệm khi dừng sớm |

Lưu ý: nếu không có token usage thật từ LLM provider, demo nên ghi là **Estimated Saving**, không ghi là chi phí chính xác.

---

## 2.2 SSE Event Format mới

Thay vì gửi text thô:

```txt
data: Hệ
```

Backend nên gửi JSON có type rõ ràng:

```txt
data: {"type":"token","token":"Hệ","seq":1,"timestamp":1718364810234,"start_time":1718364810000,"first_token_time":1718364810234}

data: {"type":"done","timestamp":1718364816200,"start_time":1718364810000,"first_token_time":1718364810234,"total_tokens":128}

data: {"type":"error","message":"upstream timeout","timestamp":1718364816200}
```

Nên dùng `type` để frontend dễ phân biệt:

| Type      | Khi nào gửi                                                                                                                  |
| --------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `token`   | Mỗi lần nhận token từ LLM                                                                                                    |
| `done`    | Khi stream hoàn tất                                                                                                          |
| `error`   | Khi lỗi                                                                                                                      |
| `aborted` | Chỉ dùng nếu backend chủ động biết stream bị hủy, nhưng thực tế client abort thường không gửi được event này về frontend nữa |

---

## 2.3 Struct Go đề xuất

```go
type StreamEvent struct {
	Type           string `json:"type"`
	Token          string `json:"token,omitempty"`
	Seq            int    `json:"seq,omitempty"`
	Timestamp      int64  `json:"timestamp"`

	StartTime      int64  `json:"start_time,omitempty"`
	FirstTokenTime int64 `json:"first_token_time,omitempty"`
	DoneTime       int64 `json:"done_time,omitempty"`

	TotalTokens    int    `json:"total_tokens,omitempty"`
	Message        string `json:"message,omitempty"`
}
```

---

## 2.4 Handler Golang — ý tưởng chính

```go
func ChatStreamHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	start := time.Now()
	startMs := start.UnixMilli()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	send := func(event StreamEvent) error {
		b, _ := json.Marshal(event)
		_, err := fmt.Fprintf(w, "data: %s\n\n", b)
		flusher.Flush()
		return err
	}

	prompt := r.URL.Query().Get("prompt")

	stream, err := openAIClient.CreateChatCompletionStream(ctx, openai.ChatCompletionRequest{
		Model: "gpt-4o-mini",
		Messages: []openai.ChatCompletionMessage{
			{Role: "user", Content: prompt},
		},
		Stream: true,
	})
	if err != nil {
		_ = send(StreamEvent{
			Type:      "error",
			Message:   err.Error(),
			Timestamp: time.Now().UnixMilli(),
			StartTime: startMs,
		})
		return
	}
	defer stream.Close()

	var firstTokenMs int64
	totalTokens := 0
	seq := 0

	for {
		select {
		case <-ctx.Done():
			log.Printf("[chat-stream] client aborted after=%s tokens=%d", time.Since(start), totalTokens)
			return
		default:
		}

		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			doneMs := time.Now().UnixMilli()
			_ = send(StreamEvent{
				Type:           "done",
				Timestamp:      doneMs,
				StartTime:      startMs,
				FirstTokenTime: firstTokenMs,
				DoneTime:       doneMs,
				TotalTokens:    totalTokens,
			})
			return
		}

		if err != nil {
			_ = send(StreamEvent{
				Type:      "error",
				Message:   err.Error(),
				Timestamp: time.Now().UnixMilli(),
				StartTime: startMs,
			})
			return
		}

		token := resp.Choices[0].Delta.Content
		if token == "" {
			continue
		}

		nowMs := time.Now().UnixMilli()
		if firstTokenMs == 0 {
			firstTokenMs = nowMs
		}

		seq++
		totalTokens++

		_ = send(StreamEvent{
			Type:           "token",
			Token:          token,
			Seq:            seq,
			Timestamp:      nowMs,
			StartTime:      startMs,
			FirstTokenTime: firstTokenMs,
		})
	}
}
```

Điểm quan trọng khi demo: `ctx.Done()` phải được log rõ để chứng minh backend đã dừng stream khi user bấm **Stop Generation**.

---

# 3. Thiết kế Metrics cho Tab 2 — Async Task

## 3.1 Metadata Task cần lưu

```json
{
  "task_id": "task_abc123",
  "status": "SUCCESS",
  "created_at": "2026-06-05T17:00:00.000Z",
  "started_at": "2026-06-05T17:00:01.000Z",
  "completed_at": "2026-06-05T17:00:06.000Z",
  "queue_latency_ms": 1000,
  "execution_time_ms": 5000,
  "total_latency_ms": 6000,
  "result": "..."
}
```

Frontend có thể tự tính lại từ timestamp, nhưng backend nên trả sẵn `queue_latency_ms`, `execution_time_ms`, `total_latency_ms` để UI đơn giản hơn.

---

## 3.2 Struct Go cho Task

```go
type TaskStatus struct {
	TaskID       string `json:"task_id"`
	Status       string `json:"status"`

	CreatedAt   string `json:"created_at"`
	StartedAt   string `json:"started_at,omitempty"`
	CompletedAt string `json:"completed_at,omitempty"`

	QueueLatencyMs int64 `json:"queue_latency_ms,omitempty"`
	ExecutionTimeMs int64 `json:"execution_time_ms,omitempty"`
	TotalLatencyMs int64 `json:"total_latency_ms,omitempty"`

	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}
```

---

## 3.3 Khi Submit Task

```go
func CreateTaskHandler(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	taskID := "task_" + uuid.NewString()

	status := TaskStatus{
		TaskID:    taskID,
		Status:    "PENDING",
		CreatedAt: now.Format(time.RFC3339Nano),
	}

	saveTaskStatus(taskID, status)

	payload := TaskPayload{
		TaskID: taskID,
		Prompt: prompt,
	}

	b, _ := json.Marshal(payload)

	task := asynq.NewTask("ai:analytics", b)
	_, err := asynqClient.Enqueue(task)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(status)
}
```

---

## 3.4 Khi Worker bắt đầu xử lý

```go
func HandleAnalyticsTask(ctx context.Context, t *asynq.Task) error {
	var payload TaskPayload
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		return err
	}

	status := getTaskStatus(payload.TaskID)

	started := time.Now().UTC()
	status.Status = "PROCESSING"
	status.StartedAt = started.Format(time.RFC3339Nano)

	createdAt, _ := time.Parse(time.RFC3339Nano, status.CreatedAt)
	status.QueueLatencyMs = started.Sub(createdAt).Milliseconds()

	saveTaskStatus(payload.TaskID, status)

	result, err := callLLMSync(ctx, payload.Prompt)

	completed := time.Now().UTC()
	status.CompletedAt = completed.Format(time.RFC3339Nano)

	if err != nil {
		status.Status = "FAILED"
		status.Error = err.Error()
	} else {
		status.Status = "SUCCESS"
		status.Result = result
	}

	status.ExecutionTimeMs = completed.Sub(started).Milliseconds()
	status.TotalLatencyMs = completed.Sub(createdAt).Milliseconds()

	saveTaskStatus(payload.TaskID, status)
	return nil
}
```

---

# 4. Thiết kế Frontend Observability Panel

## 4.1 Layout đề xuất

```txt
┌──────────────────────────────────────────────────────────────┐
│ Tabs: [Chat Stream] [Async Task]                             │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  Left Area                                  Right Area        │
│  ┌───────────────────────────────┐         ┌──────────────┐  │
│  │ Chat / Task UI                │         │ Observability│  │
│  │                               │         │ Panel        │  │
│  │                               │         │              │  │
│  └───────────────────────────────┘         └──────────────┘  │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

Với Next.js + Tailwind:

```tsx
<div className="grid grid-cols-1 xl:grid-cols-[1fr_360px] gap-4">
  <ChatBox />
  <ObservabilityPanel />
</div>
```

---

# 5. UI Metrics cho Chat Stream

## 5.1 State metrics

```tsx
type ChatMetrics = {
  startedAtPerf?: number;
  firstTokenAtPerf?: number;
  doneAtPerf?: number;

  backendStartTime?: number;
  backendFirstTokenTime?: number;
  backendDoneTime?: number;

  ttftMs?: number;
  totalTimeMs?: number;
  tokenCount: number;
  tokensPerSecond?: number;

  aborted: boolean;
  abortAfterMs?: number;
  estimatedSavingPercent?: number;
};
```

---

## 5.2 Cách tính trong frontend

```tsx
const startedAtPerf = performance.now();

setMetrics({
  startedAtPerf,
  tokenCount: 0,
  aborted: false,
});

const response = await fetch(`/api/chat?prompt=${encodeURIComponent(prompt)}`, {
  signal: abortController.signal,
});

const reader = response.body?.getReader();
const decoder = new TextDecoder();

let buffer = "";
let tokenCount = 0;
let firstTokenPerf: number | undefined;

while (true) {
  const { value, done } = await reader!.read();
  if (done) break;

  buffer += decoder.decode(value, { stream: true });

  const parts = buffer.split("\n\n");
  buffer = parts.pop() || "";

  for (const part of parts) {
    if (!part.startsWith("data:")) continue;

    const raw = part.replace("data:", "").trim();
    const event = JSON.parse(raw);

    if (event.type === "token") {
      tokenCount++;

      if (!firstTokenPerf) {
        firstTokenPerf = performance.now();

        const ttftMs = event.first_token_time && event.start_time
          ? event.first_token_time - event.start_time
          : firstTokenPerf - startedAtPerf;

        setMetrics(prev => ({
          ...prev,
          ttftMs,
          firstTokenAtPerf: firstTokenPerf,
          backendStartTime: event.start_time,
          backendFirstTokenTime: event.first_token_time,
        }));
      }

      appendTokenToMessage(event.token);

      const now = performance.now();
      const elapsedSec = (now - startedAtPerf) / 1000;

      setMetrics(prev => ({
        ...prev,
        tokenCount,
        tokensPerSecond: tokenCount / elapsedSec,
      }));
    }

    if (event.type === "done") {
      const donePerf = performance.now();

      const totalTimeMs = event.done_time && event.start_time
        ? event.done_time - event.start_time
        : donePerf - startedAtPerf;

      setMetrics(prev => ({
        ...prev,
        doneAtPerf: donePerf,
        backendDoneTime: event.done_time,
        totalTimeMs,
        tokensPerSecond: event.total_tokens / (totalTimeMs / 1000),
      }));
    }
  }
}
```

---

## 5.3 Khi bấm Abort

```tsx
const handleStop = () => {
  abortControllerRef.current?.abort();

  const now = performance.now();
  const abortAfterMs = now - (metrics.startedAtPerf || now);

  const expectedTokens = 500;
  const estimatedSavingPercent =
    Math.max(0, (expectedTokens - metrics.tokenCount) / expectedTokens) * 100;

  setMetrics(prev => ({
    ...prev,
    aborted: true,
    abortAfterMs,
    estimatedSavingPercent,
  }));

  toast.success(
    `Đã ngắt kết nối sau ${(abortAfterMs / 1000).toFixed(1)} giây. Ước tính tiết kiệm ~${estimatedSavingPercent.toFixed(0)}% token còn lại.`
  );
};
```

---

# 6. Component Observability Panel cho Chat

```tsx
function ChatObservabilityPanel({ metrics }: { metrics: ChatMetrics }) {
  const ttftColor =
    !metrics.ttftMs ? "text-slate-500" :
    metrics.ttftMs < 1500 ? "text-green-600" :
    metrics.ttftMs < 3000 ? "text-yellow-600" :
    "text-red-600";

  return (
    <div className="rounded-xl border bg-white p-4 shadow-sm space-y-4">
      <div>
        <h3 className="text-lg font-semibold">Observability Panel</h3>
        <p className="text-sm text-slate-500">Realtime X-Ray for SSE stream</p>
      </div>

      <div className="grid grid-cols-2 gap-3">
        <MetricCard
          label="TTFT"
          value={metrics.ttftMs ? `${metrics.ttftMs.toFixed(0)} ms` : "--"}
          className={ttftColor}
        />

        <MetricCard
          label="Total Time"
          value={metrics.totalTimeMs ? `${(metrics.totalTimeMs / 1000).toFixed(2)} s` : "--"}
        />

        <MetricCard
          label="Tokens"
          value={String(metrics.tokenCount)}
        />

        <MetricCard
          label="Speed"
          value={metrics.tokensPerSecond ? `${metrics.tokensPerSecond.toFixed(1)} tok/s` : "--"}
        />
      </div>

      {metrics.aborted && (
        <div className="rounded-lg border border-orange-200 bg-orange-50 p-3 text-sm">
          <div className="font-medium text-orange-700">Stream aborted</div>
          <div>
            Dừng sau {(metrics.abortAfterMs! / 1000).toFixed(1)}s.
            Ước tính tiết kiệm ~{metrics.estimatedSavingPercent?.toFixed(0)}% token còn lại.
          </div>
        </div>
      )}
    </div>
  );
}
```

---

# 7. UI Metrics cho Async Task

## 7.1 Cột nên có trong Task Dashboard

| Cột            | Nội dung                                |
| -------------- | --------------------------------------- |
| Task ID        | `task_abc123`                           |
| Status         | PENDING / PROCESSING / SUCCESS / FAILED |
| Progress       | 10% / 60% / 100%                        |
| Queue Latency  | `50ms`                                  |
| Execution Time | `4.5s`                                  |
| Total Latency  | `4.55s`                                 |
| Action         | Xem kết quả / Xem Metrics               |

Progress có thể map đơn giản:

```tsx
const getProgress = (status: string) => {
  if (status === "PENDING") return 10;
  if (status === "PROCESSING") return 60;
  if (status === "SUCCESS") return 100;
  if (status === "FAILED") return 100;
  return 0;
};
```

---

## 7.2 Modal “Xem Metrics”

Hiển thị dạng timeline:

```txt
Submit Task
   │ created_at
   │
   ├── Queue Latency: 0.05s
   │
Worker Started
   │ started_at
   │
   ├── Execution Time: 4.50s
   │
Task Completed
   │ completed_at
   │
Total E2E Latency: 4.55s
```

---

## 7.3 Component timeline gợi ý

```tsx
function TaskMetricsModal({ task }: { task: TaskStatus }) {
  return (
    <div className="space-y-4">
      <h3 className="text-lg font-semibold">Task Execution Timeline</h3>

      <div className="rounded-lg border p-4 space-y-3">
        <TimelineItem
          title="Submit Task"
          time={task.created_at}
          description="Client gửi request tạo task"
        />

        <TimelineItem
          title="Queue Latency"
          time={`${task.queue_latency_ms} ms`}
          description="Thời gian task nằm chờ trong Redis Queue"
          highlight
        />

        <TimelineItem
          title="Worker Started"
          time={task.started_at}
          description="Worker nhận task và bắt đầu gọi LLM"
        />

        <TimelineItem
          title="Execution Time"
          time={`${(task.execution_time_ms / 1000).toFixed(2)} s`}
          description="Thời gian thực tế xử lý AI"
          highlight
        />

        <TimelineItem
          title="Completed"
          time={task.completed_at}
          description={`Total E2E: ${(task.total_latency_ms / 1000).toFixed(2)} s`}
        />
      </div>
    </div>
  );
}
```

---

# 8. Kịch bản demo proof đề xuất

## Demo 1 — Streaming Response

Người demo thao tác:

1. Nhập prompt dài:
   `Hãy phân tích kiến trúc AI Gateway trong doanh nghiệp và giải thích vì sao streaming response quan trọng.`
2. Bấm **Send**.
3. Quan sát bên phải:

   * TTFT hiện rất nhanh, ví dụ `450ms`.
   * Token counter tăng liên tục.
   * Speed tăng theo thời gian.
4. Khi stream đang chạy, bấm **Stop Generation**.
5. UI hiện:

```txt
Đã ngắt kết nối sau 3.2 giây.
Ước tính tiết kiệm ~80% token còn lại cho doanh nghiệp.
```

Backend log cần có:

```txt
[chat-stream] client aborted after=3.2s tokens=102
```

Ý nghĩa demo: chứng minh SSE giúp giảm perceived latency và abort giúp tiết kiệm tài nguyên.

---

## Demo 2 — Async Task

Người demo thao tác:

1. Submit liên tục 3 task nặng.
2. API trả về `202 Accepted` ngay.
3. Bảng task hiển thị:

   * Task 1: PROCESSING
   * Task 2: PENDING
   * Task 3: PENDING
4. Sau vài giây, trạng thái chuyển dần sang SUCCESS.
5. Bấm **Xem Metrics** ở từng task.

Pop-up hiển thị:

```txt
Queue Latency: 50ms
Execution Time: 4.5s
Total E2E Latency: 4.55s
```

Ý nghĩa demo: chứng minh hệ thống async không block web server, task được điều phối qua queue, worker xử lý độc lập.

---

# 9. Acceptance Criteria cho BA/Engineer

| Mã    | Tiêu chí nghiệm thu                                          |
| ----- | ------------------------------------------------------------ |
| AC-01 | Chat stream trả về SSE JSON, không còn text thô              |
| AC-02 | Frontend đo và hiển thị TTFT                                 |
| AC-03 | Frontend hiển thị Total Generation Time                      |
| AC-04 | Frontend hiển thị Tokens Per Second                          |
| AC-05 | Bấm Stop Generation thì stream dừng ngay                     |
| AC-06 | Backend log được client abort                                |
| AC-07 | Async task lưu đủ `created_at`, `started_at`, `completed_at` |
| AC-08 | Frontend hiển thị Queue Latency                              |
| AC-09 | Frontend hiển thị Execution Time                             |
| AC-10 | Frontend hiển thị Total End-to-End Latency                   |
| AC-11 | Task dashboard có progress bar                               |
| AC-12 | Có modal timeline để xem metrics chi tiết                    |
| AC-13 | Submit nhiều task liên tục không làm UI bị đơ                |
| AC-14 | API tạo task trả về `202 Accepted` nhanh                     |

---

# 10. Đề xuất scope demo hợp lý

Để demo môn học không bị quá nặng, nên chia scope như sau:

| Mức            | Nên làm                                                      |
| -------------- | ------------------------------------------------------------ |
| Bắt buộc       | SSE stream, abort, async task, polling, metrics panel        |
| Nên có         | Redis/Asynq, progress bar, timeline modal                    |
| Có thể giả lập | LLM response nếu chưa có API key                             |
| Chưa cần       | Prometheus, Grafana, OpenTelemetry, distributed tracing thật |

Nếu muốn nâng cấp theo hướng enterprise sau demo, lúc đó mới bổ sung:

```txt
OpenTelemetry Trace ID
Prometheus Metrics
Grafana Dashboard
Request Cost Tracking
Token Usage Billing
Per-user Rate Limit
Model Routing Metrics
SLA/SLO Dashboard
```
