package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type Config struct {
	BaseURL       string
	APIKey        string
	Model         string
	Port          string
	RedisAddr     string
	RedisStream   string
	RedisGroup    string
	RedisConsumer string
}

type StreamEvent struct {
	Type           string `json:"type"`
	Token          string `json:"token,omitempty"`
	Seq            int    `json:"seq,omitempty"`
	Timestamp      int64  `json:"timestamp"`
	StartTime      int64  `json:"start_time,omitempty"`
	FirstTokenTime int64  `json:"first_token_time,omitempty"`
	DoneTime       int64  `json:"done_time,omitempty"`
	TotalTokens    int    `json:"total_tokens,omitempty"`
	Message        string `json:"message,omitempty"`
}

type ChatRequest struct {
	Prompt   string          `json:"prompt,omitempty"`
	Messages []openAIMessage `json:"messages,omitempty"`
}

type TaskStatus struct {
	TaskID          string `json:"task_id"`
	Status          string `json:"status"`
	CreatedAt       string `json:"created_at"`
	StartedAt       string `json:"started_at,omitempty"`
	CompletedAt     string `json:"completed_at,omitempty"`
	QueueLatencyMs  int64  `json:"queue_latency_ms"`
	ExecutionTimeMs int64  `json:"execution_time_ms"`
	TotalLatencyMs  int64  `json:"total_latency_ms"`
	Result          string `json:"result,omitempty"`
	Error           string `json:"error,omitempty"`
}

type TaskPayload struct {
	TaskID    string
	Prompt    string
	CreatedAt string
	StreamID  string
}

type Server struct {
	cfg    Config
	client *http.Client
	redis  *redis.Client
	tasks  *TaskStore
}

type TaskStore struct {
	redis     *redis.Client
	keyPrefix string
	orderKey  string
}

type openAIMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type openAIRequest struct {
	Model       string          `json:"model"`
	Messages    []openAIMessage `json:"messages"`
	Stream      bool            `json:"stream,omitempty"`
	Temperature float64         `json:"temperature,omitempty"`
}

type chatCompletionResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error,omitempty"`
}

type streamChunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error,omitempty"`
}

func main() {
	loadDotEnv(".env")

	cfg := Config{
		BaseURL:       strings.TrimRight(getenv("OPENAI_BASE_URL", "http://100.68.55.52:20128/v1"), "/"),
		APIKey:        os.Getenv("OPENAI_API_KEY"),
		Model:         getenv("OPENAI_MODEL", "ag/gemini-3-flash"),
		Port:          getenv("PORT", "8080"),
		RedisAddr:     getenv("REDIS_ADDR", "localhost:6379"),
		RedisStream:   getenv("REDIS_STREAM", "ai:tasks"),
		RedisGroup:    getenv("REDIS_GROUP", "ai-workers"),
		RedisConsumer: getenv("REDIS_CONSUMER", consumerName()),
	}
	if cfg.APIKey == "" {
		log.Println("[config] OPENAI_API_KEY is empty; API calls will fail until it is set")
	}

	ctx := context.Background()
	redisClient := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	if err := redisClient.Ping(ctx).Err(); err != nil {
		log.Fatalf("[redis] ping %s failed: %v", cfg.RedisAddr, err)
	}
	if err := ensureConsumerGroup(ctx, redisClient, cfg); err != nil {
		log.Fatalf("[redis] create consumer group failed: %v", err)
	}

	s := &Server{
		cfg:    cfg,
		client: &http.Client{},
		redis:  redisClient,
		tasks:  newTaskStore(redisClient),
	}

	go s.worker(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("/api/chat/stream", s.handleChatStream)
	mux.HandleFunc("/api/tasks", s.handleTasks)
	mux.HandleFunc("/api/tasks/", s.handleTaskByID)
	mux.HandleFunc("/health", s.handleHealth)
	mux.Handle("/", http.FileServer(http.Dir("web")))

	addr := ":" + cfg.Port
	log.Printf("[server] listening on http://localhost:%s model=%s base_url=%s redis=%s stream=%s group=%s consumer=%s", cfg.Port, cfg.Model, cfg.BaseURL, cfg.RedisAddr, cfg.RedisStream, cfg.RedisGroup, cfg.RedisConsumer)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	redisStatus := "ok"
	if err := s.redis.Ping(ctx).Err(); err != nil {
		redisStatus = err.Error()
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"status":       "ok",
		"model":        s.cfg.Model,
		"redis":        redisStatus,
		"redis_stream": s.cfg.RedisStream,
		"redis_group":  s.cfg.RedisGroup,
	})
}

func (s *Server) handleChatStream(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		writeCORS(w)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var input ChatRequest
	if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	messages := buildChatMessages(input)
	if len(messages) <= 1 {
		http.Error(w, "prompt or messages are required", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	start := time.Now()
	startMs := start.UnixMilli()

	writeCORS(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	send := func(event StreamEvent) error {
		b, err := json.Marshal(event)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	body, _ := json.Marshal(openAIRequest{
		Model:       s.cfg.Model,
		Messages:    messages,
		Stream:      true,
		Temperature: 0.4,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.BaseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		_ = send(StreamEvent{Type: "error", Message: err.Error(), Timestamp: time.Now().UnixMilli(), StartTime: startMs})
		return
	}
	s.setOpenAIHeaders(req)

	resp, err := s.client.Do(req)
	if err != nil {
		_ = send(StreamEvent{Type: "error", Message: err.Error(), Timestamp: time.Now().UnixMilli(), StartTime: startMs})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := readLimited(resp.Body, 4096)
		_ = send(StreamEvent{Type: "error", Message: fmt.Sprintf("upstream status %d: %s", resp.StatusCode, msg), Timestamp: time.Now().UnixMilli(), StartTime: startMs})
		return
	}

	var firstTokenMs int64
	totalTokens := 0
	seq := 0
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			log.Printf("[chat-stream] client aborted after=%s tokens=%d", time.Since(start).Truncate(time.Millisecond), totalTokens)
			return
		default:
		}

		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "event:") {
			continue
		}
		if !strings.HasPrefix(line, "data:") {
			continue
		}

		raw := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if raw == "[DONE]" {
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

		var chunk streamChunk
		if err := json.Unmarshal([]byte(raw), &chunk); err != nil {
			continue
		}
		if chunk.Error != nil {
			_ = send(StreamEvent{Type: "error", Message: chunk.Error.Message, Timestamp: time.Now().UnixMilli(), StartTime: startMs})
			return
		}
		if len(chunk.Choices) == 0 {
			continue
		}

		token := chunk.Choices[0].Delta.Content
		if token == "" {
			continue
		}

		nowMs := time.Now().UnixMilli()
		if firstTokenMs == 0 {
			firstTokenMs = nowMs
		}
		seq++
		totalTokens += estimateTokenUnits(token)

		if err := send(StreamEvent{
			Type:           "token",
			Token:          token,
			Seq:            seq,
			Timestamp:      nowMs,
			StartTime:      startMs,
			FirstTokenTime: firstTokenMs,
			TotalTokens:    totalTokens,
		}); err != nil {
			log.Printf("[chat-stream] client aborted after=%s tokens=%d err=%v", time.Since(start).Truncate(time.Millisecond), totalTokens, err)
			return
		}
	}

	if err := scanner.Err(); err != nil && !errors.Is(err, context.Canceled) {
		_ = send(StreamEvent{Type: "error", Message: err.Error(), Timestamp: time.Now().UnixMilli(), StartTime: startMs})
		return
	}

	doneMs := time.Now().UnixMilli()
	_ = send(StreamEvent{
		Type:           "done",
		Timestamp:      doneMs,
		StartTime:      startMs,
		FirstTokenTime: firstTokenMs,
		DoneTime:       doneMs,
		TotalTokens:    totalTokens,
	})
}

func (s *Server) handleTasks(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		writeCORS(w)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, s.tasks.list())
	case http.MethodPost:
		var input ChatRequest
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			http.Error(w, "invalid json body", http.StatusBadRequest)
			return
		}
		input.Prompt = strings.TrimSpace(input.Prompt)
		if input.Prompt == "" {
			http.Error(w, "prompt is required", http.StatusBadRequest)
			return
		}

		now := time.Now().UTC()
		taskID := "task_" + randomID(8)
		status := TaskStatus{
			TaskID:         taskID,
			Status:         "PENDING",
			CreatedAt:      now.Format(time.RFC3339Nano),
			QueueLatencyMs: 0,
		}
		if err := s.tasks.create(status); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		streamID, err := s.redis.XAdd(r.Context(), &redis.XAddArgs{
			Stream: s.cfg.RedisStream,
			Values: map[string]any{
				"task_id":    taskID,
				"prompt":     input.Prompt,
				"created_at": status.CreatedAt,
			},
		}).Result()
		if err != nil {
			status.Status = "FAILED"
			status.Error = "enqueue failed: " + err.Error()
			_ = s.tasks.save(status)
			http.Error(w, status.Error, http.StatusInternalServerError)
			return
		}
		log.Printf("[redis-stream] xadd stream=%s id=%s task_id=%s", s.cfg.RedisStream, streamID, taskID)

		writeJSON(w, http.StatusAccepted, status)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleTaskByID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/api/tasks/")
	if id == "" {
		http.Error(w, "task id is required", http.StatusBadRequest)
		return
	}
	task, ok := s.tasks.get(id)
	if !ok {
		http.Error(w, "task not found", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) worker(ctx context.Context) {
	log.Printf("[worker] started redis_stream=%s group=%s consumer=%s concurrency=1", s.cfg.RedisStream, s.cfg.RedisGroup, s.cfg.RedisConsumer)
	for {
		streams, err := s.redis.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    s.cfg.RedisGroup,
			Consumer: s.cfg.RedisConsumer,
			Streams:  []string{s.cfg.RedisStream, ">"},
			Count:    1,
			Block:    5 * time.Second,
		}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			log.Printf("[redis-stream] xreadgroup error: %v", err)
			time.Sleep(time.Second)
			continue
		}

		for _, stream := range streams {
			for _, msg := range stream.Messages {
				payload := TaskPayload{
					TaskID:    redisString(msg.Values["task_id"]),
					Prompt:    redisString(msg.Values["prompt"]),
					CreatedAt: redisString(msg.Values["created_at"]),
					StreamID:  msg.ID,
				}
				if payload.TaskID == "" || payload.Prompt == "" {
					log.Printf("[redis-stream] invalid message id=%s values=%v", msg.ID, msg.Values)
					_ = s.redis.XAck(ctx, s.cfg.RedisStream, s.cfg.RedisGroup, msg.ID).Err()
					continue
				}

				s.handleTask(ctx, payload)
				if err := s.redis.XAck(ctx, s.cfg.RedisStream, s.cfg.RedisGroup, msg.ID).Err(); err != nil {
					log.Printf("[redis-stream] xack failed stream_id=%s task_id=%s err=%v", msg.ID, payload.TaskID, err)
				} else {
					log.Printf("[redis-stream] xack stream_id=%s task_id=%s", msg.ID, payload.TaskID)
				}
			}
		}
	}
}

func (s *Server) handleTask(ctx context.Context, payload TaskPayload) {
	status, ok := s.tasks.get(payload.TaskID)
	if !ok {
		status = TaskStatus{
			TaskID:    payload.TaskID,
			Status:    "PENDING",
			CreatedAt: payload.CreatedAt,
		}
		if status.CreatedAt == "" {
			status.CreatedAt = time.Now().UTC().Format(time.RFC3339Nano)
		}
	}

	started := time.Now().UTC()
	status.Status = "PROCESSING"
	status.StartedAt = started.Format(time.RFC3339Nano)
	createdAt, _ := time.Parse(time.RFC3339Nano, status.CreatedAt)
	status.QueueLatencyMs = started.Sub(createdAt).Milliseconds()
	if err := s.tasks.save(status); err != nil {
		log.Printf("[task] save processing failed id=%s err=%v", payload.TaskID, err)
	}
	log.Printf("[task] started id=%s stream_id=%s queue_latency_ms=%d", payload.TaskID, payload.StreamID, status.QueueLatencyMs)

	result, err := s.callLLMSync(ctx, payload.Prompt)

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
	if err := s.tasks.save(status); err != nil {
		log.Printf("[task] save completed failed id=%s err=%v", payload.TaskID, err)
	}
	log.Printf("[task] completed id=%s status=%s execution_time_ms=%d total_latency_ms=%d", payload.TaskID, status.Status, status.ExecutionTimeMs, status.TotalLatencyMs)
}

func (s *Server) callLLMSync(ctx context.Context, prompt string) (string, error) {
	body, _ := json.Marshal(openAIRequest{
		Model: s.cfg.Model,
		Messages: []openAIMessage{
			{Role: "system", Content: "Bạn là worker phân tích async task. Trả lời ngắn gọn, có bullet và kết luận."},
			{Role: "user", Content: prompt},
		},
		Temperature: 0.4,
	})

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.BaseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	s.setOpenAIHeaders(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("upstream status %d: %s", resp.StatusCode, readLimited(resp.Body, 4096))
	}

	var output chatCompletionResponse
	if err := json.NewDecoder(resp.Body).Decode(&output); err != nil {
		return "", err
	}
	if output.Error != nil {
		return "", errors.New(output.Error.Message)
	}
	if len(output.Choices) == 0 {
		return "", errors.New("upstream returned no choices")
	}
	return output.Choices[0].Message.Content, nil
}

func (s *Server) setOpenAIHeaders(req *http.Request) {
	req.Header.Set("Authorization", "Bearer "+s.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
}

func newTaskStore(redisClient *redis.Client) *TaskStore {
	return &TaskStore{
		redis:     redisClient,
		keyPrefix: "task:",
		orderKey:  "tasks:order",
	}
}

func (t *TaskStore) create(status TaskStatus) error {
	ctx := context.Background()
	if err := t.save(status); err != nil {
		return err
	}
	return t.redis.LPush(ctx, t.orderKey, status.TaskID).Err()
}

func (t *TaskStore) save(status TaskStatus) error {
	ctx := context.Background()
	b, err := json.Marshal(status)
	if err != nil {
		return err
	}
	return t.redis.Set(ctx, t.keyPrefix+status.TaskID, b, 0).Err()
}

func (t *TaskStore) get(id string) (TaskStatus, bool) {
	ctx := context.Background()
	raw, err := t.redis.Get(ctx, t.keyPrefix+id).Result()
	if err != nil {
		return TaskStatus{}, false
	}
	var status TaskStatus
	if err := json.Unmarshal([]byte(raw), &status); err != nil {
		return TaskStatus{}, false
	}
	return status, true
}

func (t *TaskStore) list() []TaskStatus {
	ctx := context.Background()
	ids, err := t.redis.LRange(ctx, t.orderKey, 0, 99).Result()
	if err != nil {
		return []TaskStatus{}
	}
	out := make([]TaskStatus, 0, len(ids))
	for _, id := range ids {
		if status, ok := t.get(id); ok {
			out = append(out, status)
		}
	}
	return out
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	writeCORS(w)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeCORS(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type,Authorization")
}

func readLimited(r io.Reader, limit int64) string {
	var b strings.Builder
	_, _ = io.Copy(&b, io.LimitReader(r, limit))
	return strings.TrimSpace(b.String())
}

func ensureConsumerGroup(ctx context.Context, redisClient *redis.Client, cfg Config) error {
	err := redisClient.XGroupCreateMkStream(ctx, cfg.RedisStream, cfg.RedisGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func redisString(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
}

func buildChatMessages(input ChatRequest) []openAIMessage {
	messages := []openAIMessage{
		{Role: "system", Content: "Bạn là trợ lý demo web services. Trả lời bằng tiếng Việt rõ ràng, có cấu trúc. Luôn dùng lịch sử hội thoại được cung cấp để hiểu các câu như 'tiếp tục', 'giải thích thêm', hoặc 'ý trên'."},
	}

	if len(input.Messages) > 0 {
		start := 0
		if len(input.Messages) > 12 {
			start = len(input.Messages) - 12
		}
		for _, msg := range input.Messages[start:] {
			role := strings.TrimSpace(msg.Role)
			content := strings.TrimSpace(msg.Content)
			if content == "" || (role != "user" && role != "assistant") {
				continue
			}
			messages = append(messages, openAIMessage{Role: role, Content: content})
		}
		return messages
	}

	prompt := strings.TrimSpace(input.Prompt)
	if prompt != "" {
		messages = append(messages, openAIMessage{Role: "user", Content: prompt})
	}
	return messages
}

func estimateTokenUnits(text string) int {
	count := 0
	inToken := false
	for _, r := range text {
		if r == ' ' || r == '\n' || r == '\t' || r == '\r' {
			inToken = false
			continue
		}
		if !inToken {
			count++
			inToken = true
		}
	}
	if count == 0 && text != "" {
		return 1
	}
	return count
}

func randomID(bytesLen int) string {
	b := make([]byte, bytesLen)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(b)
}

func consumerName() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "local"
	}
	return host + "-" + randomID(4)
}

func getenv(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func loadDotEnv(path string) {
	file, err := os.Open(filepath.Clean(path))
	if err != nil {
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.Trim(strings.TrimSpace(value), `"'`)
		if key != "" && os.Getenv(key) == "" {
			_ = os.Setenv(key, value)
		}
	}
}
