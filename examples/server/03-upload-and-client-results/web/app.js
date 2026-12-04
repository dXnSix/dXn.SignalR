(() => {
  const connStatusEl = document.getElementById("connStatus");
  const selfConnIdEl = document.getElementById("selfConnId");
  const approvalBanner = document.getElementById("approvalBanner");
  const approvalTitle = document.getElementById("approvalTitle");
  const approvalDetails = document.getElementById("approvalDetails");
  const approveRpcBtn = document.getElementById("approveRpcBtn");
  const rejectRpcBtn = document.getElementById("rejectRpcBtn");

  const sensorIdInput = document.getElementById("sensorIdInput");
  const sampleCountInput = document.getElementById("sampleCountInput");
  const sampleCountVal = document.getElementById("sampleCountVal");
  const sampleDelayInput = document.getElementById("sampleDelayInput");
  const sampleDelayVal = document.getElementById("sampleDelayVal");
  const telemetryBar = document.getElementById("telemetryBar");
  const telemetryMetrics = document.getElementById("telemetryMetrics");
  const startTelemetryBtn = document.getElementById("startTelemetryBtn");
  const telemetryResult = document.getElementById("telemetryResult");

  const fileNameInput = document.getElementById("fileNameInput");
  const chunkTextInput = document.getElementById("chunkTextInput");
  const chunkBar = document.getElementById("chunkBar");
  const chunkMetrics = document.getElementById("chunkMetrics");
  const startChunksBtn = document.getElementById("startChunksBtn");
  const chunkResult = document.getElementById("chunkResult");

  const workerSelect = document.getElementById("workerSelect");
  const refreshWorkersBtn = document.getElementById("refreshWorkersBtn");
  const batchIdInput = document.getElementById("batchIdInput");
  const batchCountInput = document.getElementById("batchCountInput");
  const requestApprovalBtn = document.getElementById("requestApprovalBtn");
  const probeHealthBtn = document.getElementById("probeHealthBtn");
  const rpcResult = document.getElementById("rpcResult");
  const activityLog = document.getElementById("activityLog");

  let selfConnectionId = "";
  let pendingRequestId = null;

  function logActivity(text, cls = "") {
    const line = document.createElement("div");
    line.className = `log-line ${cls}`.trim();
    const ts = new Date().toLocaleTimeString([], { hour12: false });
    line.textContent = `[${ts}] ${text}`;
    activityLog.prepend(line);
    while (activityLog.children.length > 60) {
      activityLog.lastChild.remove();
    }
  }

  function showApprovalBanner(requestId, batchId, itemCount) {
    pendingRequestId = requestId;
    approvalTitle.textContent = `Approve batch "${batchId}" (${itemCount} items)?`;
    approvalDetails.textContent =
      "The Tokio server invoked SingleClientProxy::invoke_core(\"ConfirmBatch\") on console-worker-rust.";
    approvalBanner.classList.remove("hidden");
  }

  function hideApprovalBanner() {
    pendingRequestId = null;
    approvalBanner.classList.add("hidden");
  }

  function renderWorkers(workers) {
    const previous = workerSelect.value;
    workerSelect.innerHTML = "";
    for (const w of workers || []) {
      const opt = document.createElement("option");
      opt.value = w.connectionId;
      const isSelf = w.connectionId === selfConnectionId;
      const tag = isSelf
        ? "Interactive Rust Client (Approve in UI)"
        : w.kind === "rust"
          ? "Autonomous Rust Edge Worker"
          : w.kind;
      opt.textContent = `${w.workerName} — ${tag}`;
      workerSelect.appendChild(opt);
    }
    if (previous && (workers || []).some((w) => w.connectionId === previous)) {
      workerSelect.value = previous;
    } else if (selfConnectionId) {
      workerSelect.value = selfConnectionId;
    }
  }

  async function postJson(url, payload) {
    const resp = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const body = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(body.error || `HTTP ${resp.status}`);
    return body;
  }

  sampleCountInput.addEventListener("input", () => {
    sampleCountVal.textContent = sampleCountInput.value;
  });
  sampleDelayInput.addEventListener("input", () => {
    sampleDelayVal.textContent = sampleDelayInput.value;
  });

  async function respondApproval(accepted) {
    if (pendingRequestId === null) return;
    const reqId = pendingRequestId;
    hideApprovalBanner();
    try {
      await postJson("/api/rpc/respond", { requestId: reqId, accepted });
    } catch (err) {
      logActivity(`Failed to respond to ConfirmBatch: ${err.message}`, "err");
    }
  }

  approveRpcBtn.addEventListener("click", () => respondApproval(true));
  rejectRpcBtn.addEventListener("click", () => respondApproval(false));

  async function refreshWorkers() {
    try {
      const resp = await fetch("/api/workers");
      const data = await resp.json();
      if (resp.ok) renderWorkers(data.workers);
    } catch (err) {
      logActivity(`ListWorkers failed: ${err}`, "err");
    }
  }

  refreshWorkersBtn.addEventListener("click", refreshWorkers);

  startTelemetryBtn.addEventListener("click", async () => {
    const sensorId = sensorIdInput.value.trim() || "rust-console-rack-01";
    const sampleCount = parseInt(sampleCountInput.value, 10) || 25;
    const delayMs = parseInt(sampleDelayInput.value, 10) || 40;

    startTelemetryBtn.disabled = true;
    telemetryBar.style.width = "0%";
    telemetryMetrics.textContent = `Streaming 0 / ${sampleCount} samples…`;
    telemetryResult.textContent = "Streaming samples via Rust dxn-signalr-client…";

    try {
      const report = await postJson("/api/upload/telemetry", { sensorId, sampleCount, delayMs });
      telemetryBar.style.width = "100%";
      telemetryResult.textContent = JSON.stringify(report, null, 2);
    } catch (err) {
      telemetryResult.textContent = `Upload failed: ${err.message}`;
      logActivity(`IngestReadings error: ${err.message}`, "err");
    } finally {
      startTelemetryBtn.disabled = false;
    }
  });

  startChunksBtn.addEventListener("click", async () => {
    const fileName = fileNameInput.value.trim() || "upload.txt";
    const lines = chunkTextInput.value.split(/\r?\n/).filter((l) => l.length > 0);
    if (lines.length === 0) return;

    startChunksBtn.disabled = true;
    chunkBar.style.width = "0%";
    chunkMetrics.textContent = `Streaming 0 / ${lines.length} chunks…`;
    chunkResult.textContent = "Streaming file chunks via Rust dxn-signalr-client…";

    try {
      const summary = await postJson("/api/upload/chunks", { fileName, lines });
      chunkBar.style.width = "100%";
      chunkResult.textContent = JSON.stringify(summary, null, 2);
    } catch (err) {
      chunkResult.textContent = `Chunk upload failed: ${err.message}`;
      logActivity(`UploadChunks error: ${err.message}`, "err");
    } finally {
      startChunksBtn.disabled = false;
    }
  });

  requestApprovalBtn.addEventListener("click", async () => {
    const targetConnectionId = workerSelect.value || selfConnectionId;
    const batchId = batchIdInput.value.trim() || "batch-live-001";
    const itemCount = parseInt(batchCountInput.value, 10) || 1;
    rpcResult.textContent = `Waiting for ConfirmBatch client result from ${targetConnectionId}…`;
    try {
      const res = await postJson("/api/rpc/confirm", { targetConnectionId, batchId, itemCount });
      rpcResult.textContent = `Completed in ${res.elapsedMs} ms:\n${JSON.stringify(res.ack, null, 2)}`;
    } catch (err) {
      rpcResult.textContent = `RPC failed: ${err.message}`;
      logActivity(`ConfirmBatch RPC failed: ${err.message}`, "err");
    }
  });

  probeHealthBtn.addEventListener("click", async () => {
    const targetConnectionId = workerSelect.value || selfConnectionId;
    rpcResult.textContent = `Probing HealthCheck on ${targetConnectionId}…`;
    try {
      const res = await postJson("/api/rpc/health", { targetConnectionId });
      rpcResult.textContent = `Completed in ${res.elapsedMs} ms:\n${JSON.stringify(res.health, null, 2)}`;
    } catch (err) {
      rpcResult.textContent = `HealthCheck failed: ${err.message}`;
      logActivity(`HealthCheck RPC failed: ${err.message}`, "err");
    }
  });

  function connectEvents() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "activity") {
          logActivity(msg.text, msg.level || "");
        } else if (msg.type === "workers") {
          renderWorkers(msg.workers);
        } else if (msg.type === "approvalRequest") {
          showApprovalBanner(msg.requestId, msg.batchId, msg.itemCount);
        } else if (msg.type === "approvalResolved") {
          if (pendingRequestId === msg.requestId) hideApprovalBanner();
        } else if (msg.type === "telemetryProgress") {
          const pct = Math.round((msg.sent / Math.max(1, msg.total)) * 100);
          telemetryBar.style.width = `${pct}%`;
          telemetryMetrics.textContent = `${msg.sent} / ${msg.total} samples · ${msg.rate} samples/sec`;
        } else if (msg.type === "chunkProgress") {
          const pct = Math.round((msg.sent / Math.max(1, msg.total)) * 100);
          chunkBar.style.width = `${pct}%`;
          chunkMetrics.textContent = `${msg.sent} / ${msg.total} chunks · ${msg.bytes} bytes`;
        }
      } catch (_) {}
    };
  }

  async function boot() {
    try {
      const resp = await fetch("/api/state");
      const state = await resp.json();
      if (state.selfWorker) {
        selfConnectionId = state.selfWorker.connectionId;
        selfConnIdEl.textContent = `${state.selfWorker.workerName} (${state.selfWorker.connectionId})`;
      }
      connStatusEl.textContent = state.connected ? "Connected (Rust Client)" : "Disconnected";
      connStatusEl.className = `pill ${state.connected ? "pill-ok" : "pill-err"}`;
      renderWorkers(state.workers || []);
      activityLog.innerHTML = "";
      for (const entry of state.activity || []) {
        logActivity(entry.text, entry.level || "");
      }
      if (state.pendingApproval) {
        showApprovalBanner(
          state.pendingApproval.requestId,
          state.pendingApproval.batchId,
          state.pendingApproval.itemCount
        );
      }
      connectEvents();
    } catch (err) {
      connStatusEl.textContent = "Client UI Offline";
      connStatusEl.className = "pill pill-err";
      logActivity(`Failed to load /api/state: ${err}`, "err");
    }
  }

  boot();
})();
