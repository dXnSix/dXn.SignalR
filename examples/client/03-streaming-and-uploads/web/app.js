(() => {
  const connBadge = document.getElementById("conn-badge");
  const workerBadge = document.getElementById("worker-badge");
  const canceledCountEl = document.getElementById("canceled-count");
  const streamSymbol = document.getElementById("stream-symbol");
  const streamMax = document.getElementById("stream-max");
  const streamInterval = document.getElementById("stream-interval");
  const startStreamBtn = document.getElementById("start-stream-btn");
  const cancelStreamBtn = document.getElementById("cancel-stream-btn");
  const tickerSymbol = document.getElementById("ticker-symbol");
  const tickerPrice = document.getElementById("ticker-price");
  const tickerSeq = document.getElementById("ticker-seq");
  const ticksLog = document.getElementById("ticks-log");

  const uploadSensor = document.getElementById("upload-sensor");
  const uploadCount = document.getElementById("upload-count");
  const uploadDelay = document.getElementById("upload-delay");
  const startUploadBtn = document.getElementById("start-upload-btn");
  const uploadStatus = document.getElementById("upload-status");
  const uploadBar = document.getElementById("upload-bar");
  const uploadProgressText = document.getElementById("upload-progress-text");
  const uploadSummary = document.getElementById("upload-summary");

  const orderIdInput = document.getElementById("order-id");
  const orderSymbolInput = document.getElementById("order-symbol");
  const orderQtyInput = document.getElementById("order-qty");
  const orderPriceInput = document.getElementById("order-price");
  const reqBrowserApprovalBtn = document.getElementById("req-browser-approval-btn");
  const reqRustApprovalBtn = document.getElementById("req-rust-approval-btn");
  const approvalResult = document.getElementById("approval-result");

  const approvalModal = document.getElementById("approval-modal");
  const modalOrderId = document.getElementById("modal-order-id");
  const modalOrderSummary = document.getElementById("modal-order-summary");
  const modalReason = document.getElementById("modal-reason");
  const approveYesBtn = document.getElementById("approve-yes-btn");
  const approveNoBtn = document.getElementById("approve-no-btn");

  const activityLog = document.getElementById("activity-log");
  const clearLogBtn = document.getElementById("clear-log-btn");

  function setStatus(label, kind) {
    connBadge.className = `badge badge-${kind}`;
    connBadge.innerHTML = `<span class="dot"></span>${label}`;
  }

  function addActivity(tag, text) {
    const line = document.createElement("div");
    const ts = new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    line.textContent = `[${ts}] [${tag}] ${text}`;
    activityLog.prepend(line);
    while (activityLog.childElementCount > 60) {
      activityLog.lastElementChild.remove();
    }
  }

  function setControlsEnabled(enabled) {
    startStreamBtn.disabled = !enabled;
    startUploadBtn.disabled = !enabled;
    reqBrowserApprovalBtn.disabled = !enabled;
    reqRustApprovalBtn.disabled = !enabled;
  }

  function showApprovalPopup(proposal) {
    modalOrderId.textContent = proposal.orderId;
    modalOrderSummary.textContent =
      `Buy ${proposal.quantity} x ${proposal.symbol} @ $${Number(proposal.limitPrice).toFixed(2)} (Total $${(proposal.quantity * proposal.limitPrice).toFixed(2)})`;
    modalReason.value = "Approved interactively via Rust ctx.complete()";
    approvalModal.classList.remove("hidden");
  }

  async function postJson(url, body) {
    const resp = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    });
    return resp.json();
  }

  async function submitDecision(approved) {
    approvalModal.classList.add("hidden");
    await postJson("/api/approval/decide", {
      approved,
      reason: modalReason.value.trim(),
    });
  }

  approveYesBtn.addEventListener("click", () => submitDecision(true));
  approveNoBtn.addEventListener("click", () => submitDecision(false));

  async function boot() {
    setStatus("Connecting (Rust Client)...", "warn");
    try {
      const resp = await fetch("/api/state");
      const state = await resp.json();
      setStatus("Connected (Rust Client)", "ok");
      canceledCountEl.textContent = `Canceled: ${state.canceledCount ?? 0}`;
      workerBadge.className = state.hasRustWorker ? "badge badge-ok" : "badge badge-warn";
      workerBadge.innerHTML = `<span class="dot"></span>Rust Risk Worker: ${state.hasRustWorker ? "Online" : "Waiting"}`;
      setControlsEnabled(true);
      cancelStreamBtn.disabled = !state.streamActive;
      startStreamBtn.disabled = Boolean(state.streamActive);
      for (const ev of (state.activity || []).slice().reverse()) {
        addActivity(ev.kind || "hub", ev.detail || "");
      }
      if (state.pendingApproval) {
        showApprovalPopup(state.pendingApproval);
      }
      addActivity("connected", `Rust dxn-signalr-client connected to ${state.serverUrl}/streaming (${state.connectionId || "active"})`);
    } catch (err) {
      setStatus("Error", "danger");
      addActivity("error", String(err));
    }

    const es = new EventSource("/events");
    es.addEventListener("tick", (ev) => {
      const tick = JSON.parse(ev.data);
      tickerSymbol.textContent = tick.symbol;
      tickerPrice.textContent = `$${Number(tick.price).toFixed(2)}`;
      tickerSeq.textContent = `tick #${tick.sequence}/${tick.maxTicks}`;
      const line = document.createElement("div");
      line.textContent = `#${String(tick.sequence).padStart(3, "0")}  ${tick.symbol}  $${Number(tick.price).toFixed(2)}`;
      ticksLog.prepend(line);
    });
    es.addEventListener("stream_done", (ev) => {
      const info = JSON.parse(ev.data);
      canceledCountEl.textContent = `Canceled: ${info.canceledCount ?? 0}`;
      cancelStreamBtn.disabled = true;
      startStreamBtn.disabled = false;
    });
    es.addEventListener("upload_progress", (ev) => {
      const p = JSON.parse(ev.data);
      const pct = Math.round((p.sent / p.total) * 100);
      uploadBar.style.width = `${pct}%`;
      uploadProgressText.textContent = `${p.sent} / ${p.total} chunks sent via Rust stream (latest ${p.temperatureC} C)`;
    });
    es.addEventListener("approval_request", (ev) => {
      showApprovalPopup(JSON.parse(ev.data));
    });
    es.addEventListener("activity", (ev) => {
      const act = JSON.parse(ev.data);
      addActivity(act.kind || "hub", act.detail || "");
    });
  }

  startStreamBtn.addEventListener("click", async () => {
    const sym = streamSymbol.value;
    const maxTicks = Math.min(200, Math.max(5, Number(streamMax.value) || 40));
    const intervalMs = Math.min(1500, Math.max(50, Number(streamInterval.value) || 250));
    ticksLog.textContent = "";
    tickerSymbol.textContent = sym;
    cancelStreamBtn.disabled = false;
    startStreamBtn.disabled = true;
    await postJson("/api/stream/start", { symbol: sym, maxTicks, intervalMs });
  });

  cancelStreamBtn.addEventListener("click", async () => {
    cancelStreamBtn.disabled = true;
    await postJson("/api/stream/cancel");
  });

  startUploadBtn.addEventListener("click", async () => {
    const sensorId = uploadSensor.value.trim() || "rust-thermo-01";
    const count = Math.min(50, Math.max(2, Number(uploadCount.value) || 10));
    const delayMs = Math.min(600, Math.max(40, Number(uploadDelay.value) || 160));

    startUploadBtn.disabled = true;
    uploadStatus.textContent = "Uploading (Rust)...";
    uploadBar.style.width = "0%";
    uploadProgressText.textContent = `0 / ${count} chunks sent`;
    uploadSummary.textContent = "Streaming SensorReading chunks via Rust ArgumentConfiguration::stream...";

    try {
      const data = await postJson("/api/upload", { sensorId, count, delayMs });
      if (data.ok) {
        uploadStatus.textContent = "Completed";
        uploadSummary.textContent = JSON.stringify(data.summary, null, 2);
      } else {
        uploadStatus.textContent = "Error";
        uploadSummary.textContent = `Upload failed: ${data.error}`;
      }
    } finally {
      startUploadBtn.disabled = false;
    }
  });

  function buildProposal(mode) {
    return {
      orderId: orderIdInput.value.trim() || "ORD-2042",
      symbol: orderSymbolInput.value.trim() || "DXN",
      quantity: Number(orderQtyInput.value) || 40,
      limitPrice: Number(orderPriceInput.value) || 148.5,
      mode,
    };
  }

  reqBrowserApprovalBtn.addEventListener("click", async () => {
    const proposal = buildProposal("interactive");
    approvalResult.textContent = `Invoking RequestOrderApproval(${proposal.orderId}) -> awaiting operator decision for Rust ctx.complete()...`;
    const data = await postJson("/api/approval/request", proposal);
    approvalResult.textContent = data.ok
      ? `// Returned via Rust ClientResult (interactive ctx.complete)\n${JSON.stringify(data.decision, null, 2)}`
      : `Error: ${data.error}`;
  });

  reqRustApprovalBtn.addEventListener("click", async () => {
    const proposal = buildProposal("auto");
    approvalResult.textContent = `Routing ApproveOrder(${proposal.orderId}) to Rust Auto Risk Worker...`;
    const data = await postJson("/api/approval/request", proposal);
    approvalResult.textContent = data.ok
      ? `// Returned via Rust Auto Risk Worker ClientResult\n${JSON.stringify(data.decision, null, 2)}`
      : `Error: ${data.error}`;
  });

  clearLogBtn.addEventListener("click", () => {
    activityLog.innerHTML = "";
  });

  boot();
})();
