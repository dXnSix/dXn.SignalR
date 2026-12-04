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

  const browserWorkerName = `browser-worker-${Math.floor(100 + Math.random() * 900)}`;
  let selfConnectionId = "";
  let pendingResolver = null;
  let pendingCount = 0;

  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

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

  sampleCountInput.addEventListener("input", () => {
    sampleCountVal.textContent = sampleCountInput.value;
  });
  sampleDelayInput.addEventListener("input", () => {
    sampleDelayVal.textContent = sampleDelayInput.value;
  });

  const connection = new signalR.HubConnectionBuilder()
    .withUrl("/hubs/telemetry")
    .withAutomaticReconnect()
    .configureLogging(signalR.LogLevel.Warning)
    .build();
  connection.serverTimeoutInMilliseconds = 120000;

  // Register client-result RPC handlers BEFORE start().
  connection.on("ConfirmBatch", (batchId, itemCount) => {
    logActivity(`Incoming server RPC ConfirmBatch("${batchId}", ${itemCount}) — awaiting user decision`, "warn");
    pendingCount += 1;
    return new Promise((resolve) => {
      pendingResolver = (accepted) => {
        pendingCount = Math.max(0, pendingCount - 1);
        approvalBanner.classList.add("hidden");
        pendingResolver = null;
        logActivity(`Browser answered ConfirmBatch("${batchId}") -> accepted=${accepted}`, accepted ? "ok" : "err");
        resolve({
          batchId,
          workerName: browserWorkerName,
          accepted,
        });
      };
      approvalTitle.textContent = `Approve batch "${batchId}" (${itemCount} items)?`;
      approvalDetails.textContent =
        "The server invoked SingleClientProxy::invoke_core(\"ConfirmBatch\") on this browser connection.";
      approvalBanner.classList.remove("hidden");
    });
  });

  connection.on("HealthCheck", () => {
    const payload = {
      workerName: browserWorkerName,
      healthy: true,
      queueDepth: pendingCount,
    };
    logActivity(`Browser answered server HealthCheck -> ${JSON.stringify(payload)}`, "ok");
    return payload;
  });

  connection.on("UploadActivity", (summary) => {
    logActivity(summary, "ok");
  });

  connection.on("WorkersUpdated", () => {
    refreshWorkers();
  });

  approveRpcBtn.addEventListener("click", () => {
    if (pendingResolver) pendingResolver(true);
  });
  rejectRpcBtn.addEventListener("click", () => {
    if (pendingResolver) pendingResolver(false);
  });

  async function refreshWorkers() {
    if (connection.state !== signalR.HubConnectionState.Connected) return;
    try {
      const workers = await connection.invoke("ListWorkers");
      const previous = workerSelect.value;
      workerSelect.innerHTML = "";
      for (const w of workers) {
        const opt = document.createElement("option");
        opt.value = w.connectionId;
        const isSelf = w.connectionId === selfConnectionId;
        const tag = isSelf ? "Browser (This Tab)" : w.kind === "rust" ? "Rust Companion Worker" : "Remote Worker";
        opt.textContent = `${w.workerName} — ${tag}`;
        workerSelect.appendChild(opt);
      }
      if (previous && workers.some((w) => w.connectionId === previous)) {
        workerSelect.value = previous;
      }
    } catch (err) {
      logActivity(`ListWorkers failed: ${err}`, "err");
    }
  }

  startTelemetryBtn.addEventListener("click", async () => {
    if (connection.state !== signalR.HubConnectionState.Connected) return;
    const sensorId = sensorIdInput.value.trim() || "browser-rack-01";
    const total = parseInt(sampleCountInput.value, 10) || 25;
    const delayMs = parseInt(sampleDelayInput.value, 10) || 40;

    startTelemetryBtn.disabled = true;
    telemetryBar.style.width = "0%";
    telemetryResult.textContent = "Streaming samples…";
    const startedAt = performance.now();

    try {
      const subject = new signalR.Subject();
      const invokePromise = connection.invoke("IngestReadings", subject);

      for (let seq = 1; seq <= total; seq += 1) {
        const celsius = Number((20 + Math.sin(seq / 4) * 3.5 + (seq % 5) * 0.4).toFixed(2));
        subject.next({ sensorId, celsius, seq });
        const elapsedSec = Math.max((performance.now() - startedAt) / 1000, 0.001);
        const rate = (seq / elapsedSec).toFixed(1);
        telemetryBar.style.width = `${Math.round((seq / total) * 100)}%`;
        telemetryMetrics.textContent = `${seq} / ${total} samples · ${rate} samples/sec`;
        await sleep(delayMs);
      }
      subject.complete();

      const report = await invokePromise;
      telemetryResult.textContent = JSON.stringify(report, null, 2);
    } catch (err) {
      telemetryResult.textContent = `Upload failed: ${err}`;
      logActivity(`IngestReadings error: ${err}`, "err");
    } finally {
      startTelemetryBtn.disabled = false;
    }
  });

  startChunksBtn.addEventListener("click", async () => {
    if (connection.state !== signalR.HubConnectionState.Connected) return;
    const fileName = fileNameInput.value.trim() || "upload.txt";
    const lines = chunkTextInput.value
      .split(/\r?\n/)
      .filter((l) => l.length > 0)
      .map((l) => `${l}\n`);
    if (lines.length === 0) return;

    startChunksBtn.disabled = true;
    chunkBar.style.width = "0%";
    chunkResult.textContent = "Streaming file chunks…";

    try {
      const subject = new signalR.Subject();
      const invokePromise = connection.invoke("UploadChunks", fileName, subject);
      let sentBytes = 0;

      for (let i = 0; i < lines.length; i += 1) {
        subject.next(lines[i]);
        sentBytes += lines[i].length;
        chunkBar.style.width = `${Math.round(((i + 1) / lines.length) * 100)}%`;
        chunkMetrics.textContent = `${i + 1} / ${lines.length} chunks · ${sentBytes} bytes`;
        await sleep(60);
      }
      subject.complete();

      const summary = await invokePromise;
      chunkResult.textContent = JSON.stringify(summary, null, 2);
    } catch (err) {
      chunkResult.textContent = `Chunk upload failed: ${err}`;
      logActivity(`UploadChunks error: ${err}`, "err");
    } finally {
      startChunksBtn.disabled = false;
    }
  });

  requestApprovalBtn.addEventListener("click", async () => {
    if (connection.state !== signalR.HubConnectionState.Connected) return;
    const targetId = workerSelect.value || selfConnectionId;
    const batchId = batchIdInput.value.trim() || "batch-live-001";
    const itemCount = parseInt(batchCountInput.value, 10) || 1;
    const t0 = performance.now();
    rpcResult.textContent = `Waiting for ConfirmBatch client result from ${targetId}…`;
    try {
      const ack =
        targetId === selfConnectionId
          ? await connection.invoke("DispatchWorkWithConfirmation", batchId, itemCount)
          : await connection.invoke("DispatchWorkToWorker", targetId, batchId, itemCount);
      const ms = Math.round(performance.now() - t0);
      rpcResult.textContent = `Completed in ${ms} ms:\n${JSON.stringify(ack, null, 2)}`;
    } catch (err) {
      rpcResult.textContent = `RPC failed: ${err}`;
      logActivity(`ConfirmBatch RPC failed: ${err}`, "err");
    }
  });

  probeHealthBtn.addEventListener("click", async () => {
    if (connection.state !== signalR.HubConnectionState.Connected) return;
    const targetId = workerSelect.value || selfConnectionId;
    const t0 = performance.now();
    rpcResult.textContent = `Probing HealthCheck on ${targetId}…`;
    try {
      const health =
        targetId === selfConnectionId
          ? await connection.invoke("ProbeWorkerHealth")
          : await connection.invoke("ProbeSpecificWorkerHealth", targetId);
      const ms = Math.round(performance.now() - t0);
      rpcResult.textContent = `Completed in ${ms} ms:\n${JSON.stringify(health, null, 2)}`;
    } catch (err) {
      rpcResult.textContent = `HealthCheck failed: ${err}`;
      logActivity(`HealthCheck RPC failed: ${err}`, "err");
    }
  });

  refreshWorkersBtn.addEventListener("click", refreshWorkers);

  async function boot() {
    try {
      await connection.start();
      const info = await connection.invoke("RegisterWorker", browserWorkerName, "browser");
      selfConnectionId = info.connectionId;
      selfConnIdEl.textContent = `${info.workerName} (${info.connectionId})`;
      connStatusEl.textContent = "Connected";
      connStatusEl.className = "pill pill-ok";
      logActivity(`Connected and registered as ${info.workerName}`, "ok");
      await refreshWorkers();
    } catch (err) {
      connStatusEl.textContent = "Connection Failed";
      connStatusEl.className = "pill pill-err";
      logActivity(`Failed to connect: ${err}`, "err");
    }
  }

  boot();
})();
