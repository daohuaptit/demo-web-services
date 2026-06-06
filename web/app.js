const state = {
  abortController: null,
  activeAssistantMessage: null,
  chatMessages: [],
  currentAssistantText: "",
  pendingAssistantText: "",
  flushScheduled: false,
  metrics: null,
  tasks: [],
  selectedTaskId: null,
};

const $ = (id) => document.getElementById(id);

document.addEventListener("DOMContentLoaded", () => {
  bindTabs();
  bindChat();
  bindTasks();
  checkHealth();
  refreshTasks();
  setInterval(refreshTasks, 1200);
});

function bindTabs() {
  document.querySelectorAll(".tab").forEach((button) => {
    button.addEventListener("click", () => {
      document.querySelectorAll(".tab").forEach((tab) => tab.classList.remove("active"));
      document.querySelectorAll(".tab-panel").forEach((panel) => panel.classList.remove("active"));
      button.classList.add("active");
      $(`${button.dataset.tab}Panel`).classList.add("active");
    });
  });
}

function bindChat() {
  $("chatForm").addEventListener("submit", async (event) => {
    event.preventDefault();
    await startChatStream();
  });

  $("stopButton").addEventListener("click", () => {
    if (!state.abortController || !state.metrics) return;
    state.abortController.abort();
    const now = performance.now();
    const abortAfterMs = now - state.metrics.startedAtPerf;
    const expectedTokens = 500;
    const estimatedSavingPercent = Math.max(0, (expectedTokens - state.metrics.tokenCount) / expectedTokens) * 100;
    state.metrics.aborted = true;
    state.metrics.abortAfterMs = abortAfterMs;
    state.metrics.estimatedSavingPercent = estimatedSavingPercent;
    $("abortNotice").classList.remove("hidden");
    $("abortNotice").innerHTML = `<b>Stream aborted</b><br>Dừng sau ${formatMs(abortAfterMs)}. Estimated saving khoảng ${estimatedSavingPercent.toFixed(0)}% token còn lại.`;
    $("stopButton").disabled = true;
  });
}

async function startChatStream() {
  if (state.abortController) return;

  const prompt = $("chatPrompt").value.trim();
  if (!prompt) return;

  state.abortController = new AbortController();
  state.currentAssistantText = "";
  state.pendingAssistantText = "";
  appendChatMessage("user", prompt);
  state.activeAssistantMessage = appendChatMessage("assistant", "");
  state.chatMessages.push({ role: "user", content: prompt });
  trimChatHistory();
  state.metrics = {
    startedAtPerf: performance.now(),
    tokenCount: 0,
    aborted: false,
  };

  $("chatPrompt").value = "";
  $("sendButton").disabled = true;
  $("stopButton").disabled = false;
  $("abortNotice").classList.add("hidden");
  $("chatTimeline").innerHTML = "";
  renderChatMetrics();
  appendTimeline("Request started", new Date().toLocaleTimeString(), "Client mở fetch stream tới backend SSE.");

  try {
    const response = await fetch("/api/chat/stream", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ messages: state.chatMessages }),
      signal: state.abortController.signal,
    });

    if (!response.ok || !response.body) {
      throw new Error(await response.text());
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const parts = buffer.split("\n\n");
      buffer = parts.pop() || "";

      for (const part of parts) {
        const line = part.trim();
        if (!line.startsWith("data:")) continue;
        const raw = line.replace(/^data:\s*/, "");
        const event = JSON.parse(raw);
        handleStreamEvent(event);
      }
    }
  } catch (error) {
    if (error.name !== "AbortError") {
      appendTimeline("Stream error", new Date().toLocaleTimeString(), error.message);
      appendToActiveAssistant(`\n\n[ERROR] ${error.message}`);
    }
  } finally {
    flushAssistantBuffer();
    if (state.currentAssistantText.trim()) {
      state.chatMessages.push({ role: "assistant", content: state.currentAssistantText });
      trimChatHistory();
    }
    $("sendButton").disabled = false;
    $("stopButton").disabled = true;
    state.abortController = null;
    state.activeAssistantMessage = null;
    $("chatPrompt").focus();
  }
}

function handleStreamEvent(event) {
  const metrics = state.metrics;
  if (!metrics) return;

  if (event.type === "token") {
    metrics.tokenCount = Number.isFinite(event.total_tokens) && event.total_tokens > 0
      ? event.total_tokens
      : metrics.tokenCount + 1;
    if (!metrics.firstTokenAtPerf) {
      metrics.firstTokenAtPerf = performance.now();
      metrics.backendStartTime = event.start_time;
      metrics.backendFirstTokenTime = event.first_token_time;
      metrics.ttftMs = event.first_token_time && event.start_time
        ? event.first_token_time - event.start_time
        : metrics.firstTokenAtPerf - metrics.startedAtPerf;
      appendTimeline("First token", new Date(event.first_token_time || Date.now()).toLocaleTimeString(), `TTFT ${formatMs(metrics.ttftMs)}.`);
    }

    appendToActiveAssistant(event.token);
    const elapsedSec = Math.max(0.001, (performance.now() - metrics.startedAtPerf) / 1000);
    metrics.tokensPerSecond = metrics.tokenCount / elapsedSec;
    renderChatMetrics();
  }

  if (event.type === "done") {
    metrics.doneAtPerf = performance.now();
    metrics.backendDoneTime = event.done_time;
    metrics.totalTimeMs = event.done_time && event.start_time
      ? event.done_time - event.start_time
      : metrics.doneAtPerf - metrics.startedAtPerf;
    metrics.tokensPerSecond = event.total_tokens / Math.max(0.001, metrics.totalTimeMs / 1000);
    appendTimeline("Stream done", new Date(event.done_time || Date.now()).toLocaleTimeString(), `${event.total_tokens} tokens, total ${formatMs(metrics.totalTimeMs)}.`);
    renderChatMetrics();
  }

  if (event.type === "error") {
    appendTimeline("Backend error", new Date(event.timestamp || Date.now()).toLocaleTimeString(), event.message);
    appendToActiveAssistant(`\n\n[ERROR] ${event.message}`);
  }
}

function appendChatMessage(role, content) {
  $("chatEmpty")?.remove();
  const row = document.createElement("div");
  row.className = `chat-message ${role}`;

  const bubble = document.createElement("div");
  bubble.className = "chat-bubble";
  if (role === "assistant") {
    bubble.classList.add("markdown-body");
    bubble.innerHTML = renderMarkdown(content);
  } else {
    bubble.textContent = content;
  }

  row.appendChild(bubble);
  $("chatThread").appendChild(row);
  scrollChatToBottom();
  return bubble;
}

function appendToActiveAssistant(token) {
  if (!state.activeAssistantMessage) {
    state.activeAssistantMessage = appendChatMessage("assistant", "");
  }
  state.currentAssistantText += token;
  state.pendingAssistantText += token;
  scheduleAssistantFlush();
}

function scheduleAssistantFlush() {
  if (state.flushScheduled) return;
  state.flushScheduled = true;
  requestAnimationFrame(() => {
    flushAssistantBuffer();
  });
}

function flushAssistantBuffer() {
  state.flushScheduled = false;
  if (!state.activeAssistantMessage || !state.pendingAssistantText) return;
  state.activeAssistantMessage.innerHTML = renderMarkdown(state.currentAssistantText);
  state.pendingAssistantText = "";
  scrollChatToBottom();
}

function scrollChatToBottom() {
  const thread = $("chatThread");
  thread.scrollTop = thread.scrollHeight;
}

function trimChatHistory() {
  if (state.chatMessages.length > 12) {
    state.chatMessages = state.chatMessages.slice(-12);
  }
}

function renderChatMetrics() {
  const metrics = state.metrics || { tokenCount: 0 };
  $("ttft").textContent = metrics.ttftMs ? formatMs(metrics.ttftMs) : "--";
  $("totalTime").textContent = metrics.totalTimeMs ? formatMs(metrics.totalTimeMs) : "--";
  $("tokenCount").textContent = String(metrics.tokenCount || 0);
  $("tokensPerSecond").textContent = metrics.tokensPerSecond ? `${metrics.tokensPerSecond.toFixed(1)} tok/s` : "--";
}

function appendTimeline(title, time, description) {
  const item = document.createElement("div");
  item.className = "timeline-item";
  item.innerHTML = `<b>${escapeHtml(title)}</b><span>${escapeHtml(time)}</span><span>${escapeHtml(description)}</span>`;
  $("chatTimeline").appendChild(item);
}

function bindTasks() {
  $("taskForm").addEventListener("submit", async (event) => {
    event.preventDefault();
    await submitTask($("taskPrompt").value);
  });
  $("submitBurst").addEventListener("click", async () => {
    const basePrompt = $("taskPrompt").value;
    await Promise.all([1, 2, 3].map((index) => submitTask(`${basePrompt}\n\nTask batch #${index}`)));
  });
}

async function submitTask(prompt) {
  prompt = prompt.trim();
  if (!prompt) return;
  const response = await fetch("/api/tasks", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ prompt }),
  });
  if (!response.ok) {
    alert(await response.text());
    return;
  }
  const task = await response.json();
  state.selectedTaskId = task.task_id;
  await refreshTasks();
}

async function refreshTasks() {
  try {
    const response = await fetch("/api/tasks");
    if (!response.ok) return;
    state.tasks = await response.json();
    renderTasks();
  } catch {
    // polling should stay quiet during server restart
  }
}

function renderTasks() {
  const rows = $("taskRows");
  rows.innerHTML = "";

  if (state.tasks.length === 0) {
    rows.innerHTML = `<tr><td colspan="7" class="empty-state">Chưa có task nào.</td></tr>`;
    renderTaskDetail(null);
    return;
  }

  for (const task of state.tasks) {
    const row = document.createElement("tr");
    const progress = getProgress(task.status);
    row.innerHTML = `
      <td>${escapeHtml(shortTaskID(task.task_id))}</td>
      <td><span class="status ${task.status.toLowerCase()}">${escapeHtml(task.status)}</span></td>
      <td><div class="progress" aria-label="${progress}%"><div style="width: ${progress}%"></div></div></td>
      <td>${formatMetricMs(task.queue_latency_ms)}</td>
      <td>${formatMetricMs(task.execution_time_ms)}</td>
      <td>${formatMetricMs(task.total_latency_ms)}</td>
      <td><button class="link-button" type="button" data-task="${task.task_id}">Metrics</button></td>
    `;
    rows.appendChild(row);
  }

  rows.querySelectorAll("[data-task]").forEach((button) => {
    button.addEventListener("click", () => {
      state.selectedTaskId = button.dataset.task;
      renderTaskDetail(state.tasks.find((task) => task.task_id === state.selectedTaskId));
    });
  });

  const selected = state.tasks.find((task) => task.task_id === state.selectedTaskId) || state.tasks[0];
  state.selectedTaskId = selected?.task_id;
  renderTaskDetail(selected || null);
}

function renderTaskDetail(task) {
  const detail = $("taskDetail");
  if (!task) {
    detail.className = "empty-state";
    detail.textContent = "Chọn một task để xem lifecycle metrics.";
    return;
  }

  detail.className = "";
  detail.innerHTML = `
    <div class="timeline">
      ${taskTimelineItem("Submit Task", formatDate(task.created_at), "API trả 202 Accepted ngay sau khi enqueue.")}
      ${taskTimelineItem("Queue Latency", formatMetricMs(task.queue_latency_ms), "Thời gian task chờ worker nhận xử lý.")}
      ${taskTimelineItem("Worker Started", formatDate(task.started_at), "Worker bắt đầu gọi LLM.")}
      ${taskTimelineItem("Execution Time", formatMetricMs(task.execution_time_ms), "Thời gian xử lý AI thực tế.")}
      ${taskTimelineItem("Completed", formatDate(task.completed_at), `Total E2E ${formatMetricMs(task.total_latency_ms)}.`)}
    </div>
    ${task.result ? `<div class="result-box markdown-body">${renderMarkdown(task.result)}</div>` : ""}
    ${task.error ? `<div class="notice"><b>Task failed</b><br>${escapeHtml(task.error)}</div>` : ""}
  `;
}

function taskTimelineItem(title, time, description) {
  return `<div class="timeline-item"><b>${escapeHtml(title)}</b><span>${escapeHtml(time || "--")}</span><span>${escapeHtml(description)}</span></div>`;
}

async function checkHealth() {
  try {
    const response = await fetch("/health");
    const data = await response.json();
    $("healthStatus").textContent = response.ok ? data.model : "Offline";
  } catch {
    $("healthStatus").textContent = "Offline";
  }
}

function getProgress(status) {
  if (status === "PENDING") return 10;
  if (status === "PROCESSING") return 60;
  if (status === "SUCCESS" || status === "FAILED") return 100;
  return 0;
}

function formatMs(ms) {
  if (!Number.isFinite(ms)) return "--";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

function formatMetricMs(ms) {
  return Number.isFinite(ms) ? formatMs(ms) : "--";
}

function formatDate(value) {
  if (!value) return "--";
  return new Date(value).toLocaleString();
}

function shortTaskID(id) {
  return id.length > 18 ? `${id.slice(0, 14)}...` : id;
}

function renderMarkdown(markdown) {
  const lines = String(markdown ?? "").replace(/\r\n/g, "\n").split("\n");
  const blocks = [];
  let paragraph = [];
  let list = null;
  let code = null;

  const flushParagraph = () => {
    if (!paragraph.length) return;
    blocks.push(`<p>${renderInline(paragraph.join(" "))}</p>`);
    paragraph = [];
  };

  const flushList = () => {
    if (!list) return;
    const tag = list.type === "ol" ? "ol" : "ul";
    blocks.push(`<${tag}>${list.items.map((item) => `<li>${renderInline(item)}</li>`).join("")}</${tag}>`);
    list = null;
  };

  for (const line of lines) {
    const fence = line.match(/^```(\w+)?\s*$/);
    if (fence) {
      if (code) {
        blocks.push(`<pre><code>${escapeHtml(code.lines.join("\n"))}</code></pre>`);
        code = null;
      } else {
        flushParagraph();
        flushList();
        code = { lines: [] };
      }
      continue;
    }

    if (code) {
      code.lines.push(line);
      continue;
    }

    if (!line.trim()) {
      flushParagraph();
      flushList();
      continue;
    }

    const heading = line.match(/^(#{1,4})\s+(.+)$/);
    if (heading) {
      flushParagraph();
      flushList();
      const level = heading[1].length + 1;
      blocks.push(`<h${level}>${renderInline(heading[2])}</h${level}>`);
      continue;
    }

    const unordered = line.match(/^\s*[-*]\s+(.+)$/);
    if (unordered) {
      flushParagraph();
      if (!list || list.type !== "ul") {
        flushList();
        list = { type: "ul", items: [] };
      }
      list.items.push(unordered[1]);
      continue;
    }

    const ordered = line.match(/^\s*\d+[.)]\s*(.+)$/);
    if (ordered) {
      flushParagraph();
      if (!list || list.type !== "ol") {
        flushList();
        list = { type: "ol", items: [] };
      }
      list.items.push(ordered[1]);
      continue;
    }

    paragraph.push(line.trim());
  }

  if (code) {
    blocks.push(`<pre><code>${escapeHtml(code.lines.join("\n"))}</code></pre>`);
  }
  flushParagraph();
  flushList();
  return blocks.join("");
}

function renderInline(value) {
  let html = escapeHtml(value);
  html = html.replace(/`([^`]+)`/g, "<code>$1</code>");
  html = html.replace(/\*\*(.+?)\*\*/g, "<strong>$1</strong>");
  html = html.replace(/(^|[^\*])\*([^\*]+?)\*/g, "$1<em>$2</em>");
  return html;
}

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}
