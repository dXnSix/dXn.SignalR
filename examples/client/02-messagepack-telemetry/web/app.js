(() => {
  const connBadge = document.getElementById("conn-badge");
  const kpiCpu = document.getElementById("kpi-cpu");
  const kpiDevice = document.getElementById("kpi-device");
  const kpiSamples = document.getElementById("kpi-samples");
  const kpiAlerts = document.getElementById("kpi-alerts");
  const kpiThresholdLabel = document.getElementById("kpi-threshold-label");
  const kpiProtocol = document.getElementById("kpi-protocol");
  const chartCount = document.getElementById("chart-count");
  const sparkLine = document.getElementById("spark-line");
  const sparkArea = document.getElementById("spark-area");
  const thresholdLine = document.getElementById("threshold-line");
  const batchSizeInput = document.getElementById("batch-size");
  const batchSpikeInput = document.getElementById("batch-spike");
  const sendBatchBtn = document.getElementById("send-batch-btn");
  const batchResult = document.getElementById("batch-result");
  const thresholdSlider = document.getElementById("threshold-slider");
  const thresholdVal = document.getElementById("threshold-val");
  const applyThresholdBtn = document.getElementById("apply-threshold-btn");
  const sampleDeviceInput = document.getElementById("sample-device");
  const sampleCpuInput = document.getElementById("sample-cpu");
  const pushSampleBtn = document.getElementById("push-sample-btn");
  const samplesBody = document.getElementById("samples-body");
  const alertsFeed = document.getElementById("alerts-feed");
  const clearAlertsBtn = document.getElementById("clear-alerts-btn");

  const MAX_POINTS = 45;
  let points = [];
  let recentSamples = [];
  let currentThreshold = 85.0;
  let browserSeq = 10000;
  let connection = null;

  function setStatus(label, kind) {
    connBadge.className = `badge badge-${kind}`;
    connBadge.innerHTML = `<span class="dot"></span>${label}`;
  }

  function setControlsEnabled(enabled) {
    sendBatchBtn.disabled = !enabled;
    applyThresholdBtn.disabled = !enabled;
    pushSampleBtn.disabled = !enabled;
  }

  function updateThresholdDisplay(val) {
    currentThreshold = Number(val);
    thresholdSlider.value = String(Math.round(currentThreshold));
    thresholdVal.textContent = `${currentThreshold.toFixed(0)}%`;
    kpiThresholdLabel.textContent = `Threshold: ${currentThreshold.toFixed(1)}%`;
    const y = 220 - (Math.min(100, Math.max(0, currentThreshold)) / 100) * 220;
    thresholdLine.setAttribute("y1", y.toFixed(1));
    thresholdLine.setAttribute("y2", y.toFixed(1));
  }

  function renderChart() {
    chartCount.textContent = `${points.length} pts`;
    if (points.length === 0) {
      sparkLine.setAttribute("points", "");
      sparkArea.setAttribute("points", "");
      return;
    }
    const width = 700;
    const height = 220;
    const step = points.length > 1 ? width / (points.length - 1) : width;
    const coords = points.map((cpu, idx) => {
      const x = (idx * step).toFixed(1);
      const clamped = Math.min(100, Math.max(0, cpu));
      const y = (height - (clamped / 100) * height).toFixed(1);
      return `${x},${y}`;
    });
    sparkLine.setAttribute("points", coords.join(" "));
    sparkArea.setAttribute("points", `0,${height} ${coords.join(" ")} ${width},${height}`);
  }

  function renderSamplesTable() {
    samplesBody.innerHTML = "";
    const top = recentSamples.slice(-12).reverse();
    for (const s of top) {
      const tr = document.createElement("tr");
      const cpu = Number(s.CpuPercent ?? s.cpuPercent ?? 0);
      const dev = s.DeviceId ?? s.deviceId ?? "unknown";
      const seq = s.Sequence ?? s.sequence ?? 0;
      const mem = s.MemoryMb ?? s.memoryMb ?? 0;
      const tags = (s.Tags ?? s.tags ?? []).join(", ");
      tr.innerHTML = `
        <td class="mono">#${seq}</td>
        <td class="mono">${escapeHtml(dev)}</td>
        <td class="mono" style="color:${cpu >= currentThreshold ? "#f87171" : "#38bdf8"}">${cpu.toFixed(1)}%</td>
        <td class="mono">${mem} MB</td>
        <td class="muted">${escapeHtml(tags)}</td>
      `;
      samplesBody.appendChild(tr);
    }
  }

  function prependAlert(alert) {
    if (alertsFeed.firstElementChild?.classList.contains("muted")) {
      alertsFeed.innerHTML = "";
    }
    const sev = (alert.severity || "warning").toLowerCase();
    const card = document.createElement("div");
    card.className = `alert-card alert-${sev === "critical" ? "critical" : "warning"}`;
    const time = new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    card.innerHTML = `
      <div class="alert-head">
        <span class="sev-${sev === "critical" ? "critical" : "warning"}">${escapeHtml(sev.toUpperCase())}</span>
        <span class="muted mono">${time}</span>
      </div>
      <div class="mono">${escapeHtml(alert.deviceId)} · seq #${alert.sequence}</div>
      <div>CPU reached <strong>${Number(alert.cpuPercent).toFixed(1)}%</strong></div>
    `;
    alertsFeed.prepend(card);
    while (alertsFeed.childElementCount > 30) {
      alertsFeed.lastElementChild.remove();
    }
  }

  function recordSample(sample) {
    const cpu = Number(sample.CpuPercent ?? sample.cpuPercent ?? 0);
    const dev = sample.DeviceId ?? sample.deviceId ?? "unknown";
    kpiCpu.textContent = `${cpu.toFixed(1)}%`;
    kpiCpu.style.color = cpu >= currentThreshold ? "#f87171" : "#38bdf8";
    kpiDevice.textContent = `Latest: ${dev} (#${sample.Sequence ?? sample.sequence ?? 0})`;
    points.push(cpu);
    if (points.length > MAX_POINTS) points.shift();
    recentSamples.push(sample);
    if (recentSamples.length > 60) recentSamples.shift();
    renderChart();
    renderSamplesTable();
  }

  function escapeHtml(text) {
    return String(text)
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;");
  }

  async function boot() {
    setStatus("Connecting (MessagePack)...", "warn");
    connection = new signalR.HubConnectionBuilder()
      .withUrl("/telemetry")
      .withHubProtocol(new signalR.protocols.msgpack.MessagePackHubProtocol())
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Information)
      .build();

    connection.on("TelemetryUpdate", (update) => {
      if (update.sample) {
        recordSample(update.sample);
      }
      kpiSamples.textContent = String(update.totalSamples ?? 0);
      kpiAlerts.textContent = String(update.totalAlerts ?? 0);
      if (typeof update.alertThreshold === "number") {
        updateThresholdDisplay(update.alertThreshold);
      }
    });

    connection.on("MetricAlert", (alert) => {
      prependAlert(alert);
    });

    connection.on("ThresholdChanged", (newThreshold) => {
      updateThresholdDisplay(newThreshold);
    });

    connection.onreconnecting(() => {
      setStatus("Reconnecting...", "warn");
      setControlsEnabled(false);
    });

    connection.onreconnected(() => {
      setStatus("Connected (MessagePack)", "ok");
      setControlsEnabled(true);
    });

    connection.onclose(() => {
      setStatus("Disconnected", "danger");
      setControlsEnabled(false);
    });

    try {
      await connection.start();
      setStatus("Connected (MessagePack)", "ok");
      setControlsEnabled(true);

      const stats = await connection.invoke("GetStats");
      kpiSamples.textContent = String(stats.totalSamples ?? 0);
      kpiAlerts.textContent = String(stats.totalAlerts ?? 0);
      kpiProtocol.textContent = stats.protocol || "messagepack";
      updateThresholdDisplay(stats.alertThreshold ?? 85.0);

      const history = await connection.invoke("GetRecentSamples");
      for (const s of history) recordSample(s);

      const alerts = await connection.invoke("GetRecentAlerts");
      for (const a of alerts.slice().reverse()) prependAlert(a);
    } catch (err) {
      setStatus("Connection Failed", "danger");
      console.error("MessagePack hub connection failed:", err);
    }
  }

  thresholdSlider.addEventListener("input", () => {
    thresholdVal.textContent = `${thresholdSlider.value}%`;
  });

  applyThresholdBtn.addEventListener("click", async () => {
    if (!connection) return;
    const val = Number(thresholdSlider.value);
    const applied = await connection.invoke("SetAlertThreshold", val);
    updateThresholdDisplay(applied);
  });

  sendBatchBtn.addEventListener("click", async () => {
    if (!connection) return;
    const count = Math.min(100, Math.max(1, Number(batchSizeInput.value) || 15));
    const includeSpike = batchSpikeInput.checked;
    const batch = [];
    for (let i = 0; i < count; i++) {
      browserSeq += 1;
      const isSpike = includeSpike && i === count - 1;
      batch.push({
        DeviceId: "browser-batch-node",
        Sequence: browserSeq,
        CpuPercent: isSpike ? 96.4 : Number((30 + Math.random() * 45).toFixed(1)),
        MemoryMb: 2048 + i * 16,
        Tags: ["browser", "msgpack-batch"],
      });
    }
    const summary = await connection.invoke("IngestBatch", batch);
    batchResult.textContent = `Accepted ${summary.acceptedCount} · avg ${summary.averageCpu.toFixed(1)}% · peak ${summary.peakCpu.toFixed(1)}% · total ${summary.totalIngested}`;
  });

  pushSampleBtn.addEventListener("click", async () => {
    if (!connection) return;
    browserSeq += 1;
    const sample = {
      DeviceId: sampleDeviceInput.value.trim() || "browser-probe-01",
      Sequence: browserSeq,
      CpuPercent: Number(sampleCpuInput.value) || 50.0,
      MemoryMb: 1800,
      Tags: ["browser", "live"],
    };
    await connection.send("PushSample", sample);
  });

  clearAlertsBtn.addEventListener("click", () => {
    alertsFeed.innerHTML = `<div class="muted small">Alerts cleared — listening for new <code>MetricAlert</code> events...</div>`;
  });

  boot();
})();
