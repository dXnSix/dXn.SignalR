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

  function setStatus(label, kind) {
    connBadge.className = `badge badge-${kind}`;
    connBadge.innerHTML = `<span class="dot"></span>${label}`;
  }

  function setControlsEnabled(enabled) {
    sendBatchBtn.disabled = !enabled;
    applyThresholdBtn.disabled = !enabled;
    pushSampleBtn.disabled = !enabled;
  }

  function escapeHtml(text) {
    return String(text)
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;");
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

  async function postJson(url, body) {
    const resp = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    return resp.json();
  }

  async function boot() {
    setStatus("Connecting (Rust MessagePack)...", "warn");
    try {
      const resp = await fetch("/api/state");
      const state = await resp.json();
      kpiSamples.textContent = String(state.totalSamples ?? 0);
      kpiAlerts.textContent = String(state.totalAlerts ?? 0);
      kpiProtocol.textContent = state.protocol || "messagepack";
      updateThresholdDisplay(state.alertThreshold ?? 85.0);
      for (const s of state.recentSamples || []) recordSample(s);
      for (const a of (state.recentAlerts || []).slice().reverse()) prependAlert(a);
      setStatus("Connected (Rust MessagePack)", "ok");
      setControlsEnabled(true);
    } catch (err) {
      setStatus("Disconnected", "danger");
      console.error("Failed to load state:", err);
    }

    const es = new EventSource("/events");
    es.addEventListener("telemetry", (ev) => {
      const update = JSON.parse(ev.data);
      if (update.sample) recordSample(update.sample);
      kpiSamples.textContent = String(update.totalSamples ?? 0);
      kpiAlerts.textContent = String(update.totalAlerts ?? 0);
      if (typeof update.alertThreshold === "number") {
        updateThresholdDisplay(update.alertThreshold);
      }
    });
    es.addEventListener("alert", (ev) => {
      prependAlert(JSON.parse(ev.data));
    });
    es.addEventListener("threshold", (ev) => {
      const data = JSON.parse(ev.data);
      updateThresholdDisplay(data.threshold);
    });
  }

  thresholdSlider.addEventListener("input", () => {
    thresholdVal.textContent = `${thresholdSlider.value}%`;
  });

  applyThresholdBtn.addEventListener("click", async () => {
    const val = Number(thresholdSlider.value);
    const data = await postJson("/api/threshold", { threshold: val });
    if (data.ok) updateThresholdDisplay(data.threshold);
  });

  sendBatchBtn.addEventListener("click", async () => {
    const count = Math.min(100, Math.max(1, Number(batchSizeInput.value) || 15));
    const includeSpike = batchSpikeInput.checked;
    const data = await postJson("/api/ingest-batch", { count, includeSpike });
    if (data.ok && data.summary) {
      const s = data.summary;
      batchResult.textContent = `Rust MessagePack accepted ${s.acceptedCount} · avg ${s.averageCpu.toFixed(1)}% · peak ${s.peakCpu.toFixed(1)}% · total ${s.totalIngested}`;
    } else {
      batchResult.textContent = `Batch error: ${data.error || "unknown"}`;
    }
  });

  pushSampleBtn.addEventListener("click", async () => {
    await postJson("/api/push-sample", {
      deviceId: sampleDeviceInput.value.trim() || "rust-probe-01",
      cpuPercent: Number(sampleCpuInput.value) || 50.0,
    });
  });

  clearAlertsBtn.addEventListener("click", () => {
    alertsFeed.innerHTML = `<div class="muted small">Alerts cleared — listening for new <code>MetricAlert</code> events...</div>`;
  });

  boot();
})();
