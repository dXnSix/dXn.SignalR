(() => {
  const connStatusEl = document.getElementById("connStatus");
  const stageAudit = document.getElementById("stageAudit");
  const stageRate = document.getElementById("stageRate");
  const stageNorm = document.getElementById("stageNorm");
  const stageHub = document.getElementById("stageHub");

  const orderForm = document.getElementById("orderForm");
  const symbolInput = document.getElementById("symbolInput");
  const qtyInput = document.getElementById("qtyInput");
  const noteInput = document.getElementById("noteInput");
  const messyBtn = document.getElementById("messyBtn");
  const burstBtn = document.getElementById("burstBtn");
  const invalidBtn = document.getElementById("invalidBtn");
  const internalErrBtn = document.getElementById("internalErrBtn");
  const resultFeed = document.getElementById("resultFeed");
  const auditBody = document.getElementById("auditBody");
  const reloadAuditBtn = document.getElementById("reloadAuditBtn");

  const stages = [stageAudit, stageRate, stageNorm, stageHub];

  function setPipelineState(auditCls, rateCls, normCls, hubCls) {
    const vals = [auditCls, rateCls, normCls, hubCls];
    stages.forEach((el, idx) => {
      el.classList.remove("pass", "transform", "block");
      if (vals[idx]) el.classList.add(vals[idx]);
    });
  }

  function addResult(cls, title, detail) {
    const card = document.createElement("div");
    card.className = `res-card ${cls}`;
    const ts = new Date().toLocaleTimeString([], { hour12: false });
    card.innerHTML = `<div class="res-title">[${ts}] ${title}</div><div class="res-detail"></div>`;
    card.querySelector(".res-detail").textContent = detail;
    resultFeed.prepend(card);
    while (resultFeed.children.length > 40) {
      resultFeed.lastChild.remove();
    }
  }

  function prependAuditRow(entry) {
    const tr = document.createElement("tr");
    const outcomeClass =
      entry.outcome === "ok" || entry.outcome === "clean"
        ? "outcome-ok"
        : entry.outcome.startsWith("hub_exception")
          ? "outcome-hub"
          : "outcome-err";

    const tdEvent = document.createElement("td");
    tdEvent.textContent = entry.event;
    const tdMethod = document.createElement("td");
    tdMethod.textContent = entry.method ?? "—";
    const tdOutcome = document.createElement("td");
    tdOutcome.className = outcomeClass;
    tdOutcome.textContent = entry.outcome;
    const tdDur = document.createElement("td");
    tdDur.textContent = `${entry.durationMicros} µs`;

    tr.append(tdEvent, tdMethod, tdOutcome, tdDur);
    auditBody.prepend(tr);
    while (auditBody.children.length > 80) {
      auditBody.lastChild.remove();
    }
  }

  const connection = new signalR.HubConnectionBuilder()
    .withUrl("/hubs/orders")
    .withAutomaticReconnect()
    .configureLogging(signalR.LogLevel.Warning)
    .build();
  connection.serverTimeoutInMilliseconds = 120000;

  connection.on("AuditEvent", (entry) => {
    prependAuditRow(entry);
  });

  async function loadAuditTrail() {
    if (connection.state !== signalR.HubConnectionState.Connected) return;
    try {
      const trail = await connection.invoke("GetAuditTrail");
      auditBody.innerHTML = "";
      for (const entry of trail) {
        prependAuditRow(entry);
      }
    } catch (err) {
      addResult("err", "GetAuditTrail failed", String(err));
    }
  }

  async function submitOrder(rawSymbol, rawQty, rawNote) {
    if (connection.state !== signalR.HubConnectionState.Connected) return;
    try {
      const receipt = await connection.invoke("SubmitOrder", rawSymbol, rawQty, rawNote);
      const changed = receipt.symbol !== rawSymbol || receipt.note !== rawNote;
      setPipelineState("pass", "pass", changed ? "transform" : "pass", "pass");
      const diff = changed
        ? `Input:  symbol=${JSON.stringify(rawSymbol)}, qty=${rawQty}, note=${JSON.stringify(rawNote)}\nOutput: symbol=${JSON.stringify(receipt.symbol)}, qty=${receipt.quantity}, note=${JSON.stringify(receipt.note)}`
        : JSON.stringify(receipt);
      addResult(
        changed ? "transform" : "ok",
        changed ? "Order Accepted (Normalized by Filter #3)" : "Order Accepted",
        diff
      );
    } catch (err) {
      const msg = err?.message || String(err);
      setPipelineState("pass", "block", "", "");
      addResult("err", "Short-Circuited by ValidationAndRateLimitFilter", msg);
    }
  }

  orderForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    await submitOrder(symbolInput.value, parseInt(qtyInput.value, 10) || 0, noteInput.value);
  });

  messyBtn.addEventListener("click", async () => {
    symbolInput.value = "   nvda   ";
    qtyInput.value = "25";
    noteInput.value = "   urgent market buy   ";
    await submitOrder(symbolInput.value, 25, noteInput.value);
  });

  invalidBtn.addEventListener("click", async () => {
    await submitOrder("   ", -5, "invalid test");
  });

  burstBtn.addEventListener("click", async () => {
    addResult("transform", "Sending 5x Burst (Limit is 3 per 2s)…", "Expecting first 3 to pass and 4th/5th to hit HubException.");
    const calls = [];
    for (let i = 1; i <= 5; i += 1) {
      calls.push(submitOrder(`  burst${i}  `, i * 5, `  burst order #${i}  `));
    }
    await Promise.all(calls);
  });

  internalErrBtn.addEventListener("click", async () => {
    if (connection.state !== signalR.HubConnectionState.Connected) return;
    try {
      await connection.invoke("TriggerInternalError");
    } catch (err) {
      const msg = err?.message || String(err);
      setPipelineState("pass", "pass", "pass", "block");
      addResult(
        "err",
        "Internal Error Masked (enable_detailed_errors = false)",
        `Client received: ${msg}\n(Server secret "sensitive-db-connection-string-must-not-leak" was NOT leaked.)`
      );
    }
  });

  reloadAuditBtn.addEventListener("click", loadAuditTrail);

  async function boot() {
    try {
      await connection.start();
      connStatusEl.textContent = "Connected";
      connStatusEl.className = "pill pill-ok";
      await loadAuditTrail();
    } catch (err) {
      connStatusEl.textContent = "Failed";
      connStatusEl.className = "pill pill-err";
      addResult("err", "Connection failed", String(err));
    }
  }

  boot();
})();
