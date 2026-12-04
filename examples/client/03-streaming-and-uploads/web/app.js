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

  let connection = null;
  let activeStreamSub = null;
  let pendingApprovalResolver = null;
  let pendingOrderId = null;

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

  async function refreshMetadata() {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const [canceled, hasWorker] = await Promise.all([
      connection.invoke("CanceledStreamCount"),
      connection.invoke("HasRustWorker"),
    ]);
    canceledCountEl.textContent = `Canceled: ${canceled}`;
    workerBadge.className = hasWorker ? "badge badge-ok" : "badge badge-warn";
    workerBadge.innerHTML = `<span class="dot"></span>Rust Worker: ${hasWorker ? "Online" : "Waiting"}`;
    reqRustApprovalBtn.disabled = !hasWorker;
  }

  function setControlsEnabled(enabled) {
    startStreamBtn.disabled = !enabled;
    startUploadBtn.disabled = !enabled;
    reqBrowserApprovalBtn.disabled = !enabled;
    reqRustApprovalBtn.disabled = !enabled;
  }

  function resolvePendingApproval(approved) {
    if (!pendingApprovalResolver) return;
    const resolver = pendingApprovalResolver;
    const oid = pendingOrderId;
    pendingApprovalResolver = null;
    pendingOrderId = null;
    approvalModal.classList.add("hidden");
    const decision = {
      orderId: oid,
      approved,
      reason: modalReason.value.trim() || (approved ? "Approved by operator" : "Rejected by operator"),
    };
    resolver(decision);
  }

  approveYesBtn.addEventListener("click", () => resolvePendingApproval(true));
  approveNoBtn.addEventListener("click", () => resolvePendingApproval(false));

  async function boot() {
    setStatus("Connecting...", "warn");
    connection = new signalR.HubConnectionBuilder()
      .withUrl("/streaming")
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Information)
      .build();

    // Server-to-client ClientResult handler: pops up an interactive Approve/Reject card!
    connection.on("ApproveOrder", (proposal) => {
      return new Promise((resolve) => {
        pendingOrderId = proposal.orderId;
        pendingApprovalResolver = resolve;
        modalOrderId.textContent = proposal.orderId;
        modalOrderSummary.textContent =
          `Buy ${proposal.quantity} x ${proposal.symbol} @ $${Number(proposal.limitPrice).toFixed(2)} (Total $${(proposal.quantity * proposal.limitPrice).toFixed(2)})`;
        modalReason.value = "Approved interactively in browser console";
        approvalModal.classList.remove("hidden");
        addActivity("client-result", `Server invoked ApproveOrder(${proposal.orderId}) — awaiting your decision...`);
      });
    });

    connection.on("HubActivity", (ev) => {
      addActivity(ev.kind || "hub", ev.detail || "");
      if (ev.kind === "worker") {
        refreshMetadata().catch(() => {});
      }
    });

    connection.onreconnecting(() => {
      setStatus("Reconnecting...", "warn");
      setControlsEnabled(false);
    });

    connection.onreconnected(async () => {
      setStatus("Connected", "ok");
      setControlsEnabled(true);
      await refreshMetadata();
    });

    connection.onclose(() => {
      setStatus("Disconnected", "danger");
      setControlsEnabled(false);
    });

    try {
      await connection.start();
      setStatus("Connected", "ok");
      setControlsEnabled(true);
      addActivity("connected", `Connected to /streaming (${connection.connectionId})`);
      await refreshMetadata();
    } catch (err) {
      setStatus("Error", "danger");
      addActivity("error", String(err));
    }
  }

  // 1. Server-to-Client Streaming + Cancel
  startStreamBtn.addEventListener("click", () => {
    if (!connection) return;
    if (activeStreamSub) {
      activeStreamSub.dispose();
      activeStreamSub = null;
    }
    const sym = streamSymbol.value;
    const maxTicks = Math.min(200, Math.max(5, Number(streamMax.value) || 40));
    const interval = Math.min(1500, Math.max(50, Number(streamInterval.value) || 250));
    ticksLog.textContent = "";
    tickerSymbol.textContent = sym;
    cancelStreamBtn.disabled = false;
    startStreamBtn.disabled = true;
    addActivity("stream", `Started StreamLivePrices(${sym}, max=${maxTicks}, ${interval}ms)`);

    activeStreamSub = connection
      .stream("StreamLivePrices", sym, maxTicks, interval)
      .subscribe({
        next: (tick) => {
          tickerSymbol.textContent = tick.symbol;
          tickerPrice.textContent = `$${Number(tick.price).toFixed(2)}`;
          tickerSeq.textContent = `tick #${tick.sequence}/${maxTicks}`;
          const line = document.createElement("div");
          line.textContent = `#${String(tick.sequence).padStart(3, "0")}  ${tick.symbol}  $${Number(tick.price).toFixed(2)}`;
          ticksLog.prepend(line);
        },
        complete: () => {
          addActivity("stream", `StreamLivePrices(${sym}) completed normally.`);
          activeStreamSub = null;
          cancelStreamBtn.disabled = true;
          startStreamBtn.disabled = false;
        },
        error: (err) => {
          addActivity("stream-error", String(err));
          activeStreamSub = null;
          cancelStreamBtn.disabled = true;
          startStreamBtn.disabled = false;
        },
      });
  });

  cancelStreamBtn.addEventListener("click", async () => {
    if (!activeStreamSub) return;
    activeStreamSub.dispose();
    activeStreamSub = null;
    cancelStreamBtn.disabled = true;
    startStreamBtn.disabled = false;
    addActivity("cancel", "Disposed stream subscription -> sent CancelInvocation to server");
    setTimeout(() => refreshMetadata().catch(() => {}), 300);
  });

  // 2. Client-to-Server Chunked Upload Stream
  startUploadBtn.addEventListener("click", async () => {
    if (!connection) return;
    const sensorId = uploadSensor.value.trim() || "browser-thermo-01";
    const total = Math.min(50, Math.max(2, Number(uploadCount.value) || 10));
    const delay = Math.min(600, Math.max(40, Number(uploadDelay.value) || 160));

    startUploadBtn.disabled = true;
    uploadStatus.textContent = "Uploading...";
    uploadBar.style.width = "0%";
    uploadProgressText.textContent = `0 / ${total} chunks sent`;
    uploadSummary.textContent = "Streaming chunks via SignalR Subject...";

    const subject = new signalR.Subject();
    const invokePromise = connection.invoke("UploadReadings", sensorId, subject);

    try {
      for (let i = 1; i <= total; i++) {
        const temp = Number((20.0 + Math.sin(i * 0.7) * 4.5 + Math.random() * 1.2).toFixed(2));
        subject.next({ sequence: i, temperatureC: temp });
        const pct = Math.round((i / total) * 100);
        uploadBar.style.width = `${pct}%`;
        uploadProgressText.textContent = `${i} / ${total} chunks sent (latest ${temp} C)`;
        await new Promise((r) => setTimeout(r, delay));
      }
      subject.complete();
      const summary = await invokePromise;
      uploadStatus.textContent = "Completed";
      uploadSummary.textContent = JSON.stringify(summary, null, 2);
    } catch (err) {
      uploadStatus.textContent = "Error";
      uploadSummary.textContent = `Upload failed: ${err}`;
    } finally {
      startUploadBtn.disabled = false;
    }
  });

  // 3. Bidirectional ClientResult (Browser or Rust Client)
  function buildProposal() {
    return {
      orderId: orderIdInput.value.trim() || "ORD-2042",
      symbol: orderSymbolInput.value.trim() || "DXN",
      quantity: Number(orderQtyInput.value) || 40,
      limitPrice: Number(orderPriceInput.value) || 148.5,
    };
  }

  reqBrowserApprovalBtn.addEventListener("click", async () => {
    if (!connection) return;
    const proposal = buildProposal();
    approvalResult.textContent = `Invoking RequestOrderApproval(${proposal.orderId}) -> awaiting browser operator decision...`;
    try {
      const decision = await connection.invoke("RequestOrderApproval", proposal);
      approvalResult.textContent = `// Returned via Browser ClientResult\n${JSON.stringify(decision, null, 2)}`;
    } catch (err) {
      approvalResult.textContent = `Error: ${err}`;
    }
  });

  reqRustApprovalBtn.addEventListener("click", async () => {
    if (!connection) return;
    const proposal = buildProposal();
    approvalResult.textContent = `Routing ApproveOrder(${proposal.orderId}) to live Rust dxn-signalr-client...`;
    try {
      const decision = await connection.invoke("RequestRustOrderApproval", proposal);
      approvalResult.textContent = `// Returned via Live Rust ClientResult\n${JSON.stringify(decision, null, 2)}`;
    } catch (err) {
      approvalResult.textContent = `Error: ${err}`;
    }
  });

  clearLogBtn.addEventListener("click", () => {
    activityLog.innerHTML = "";
  });

  boot();
})();
