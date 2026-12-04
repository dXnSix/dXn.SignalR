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

  function renderOrderOutcome(outcome) {
    if (outcome.ok && outcome.receipt) {
      const receipt = outcome.receipt;
      const changed = Boolean(outcome.normalized);
      setPipelineState("pass", "pass", changed ? "transform" : "pass", "pass");
      const diff = changed
        ? `Input:  symbol=${JSON.stringify(outcome.rawSymbol)}, qty=${outcome.rawQuantity}, note=${JSON.stringify(outcome.rawNote)}\nOutput: symbol=${JSON.stringify(receipt.symbol)}, qty=${receipt.quantity}, note=${JSON.stringify(receipt.note)}`
        : JSON.stringify(receipt);
      addResult(
        changed ? "transform" : "ok",
        changed ? "Order Accepted (Normalized by Filter #3)" : "Order Accepted",
        diff
      );
    } else {
      setPipelineState("pass", "block", "", "");
      addResult("err", "Short-Circuited by ValidationAndRateLimitFilter", outcome.error || "Rejected");
    }
  }

  async function postJson(url, payload) {
    const resp = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    return resp.json();
  }

  async function loadAuditTrail() {
    try {
      const resp = await fetch("/api/audit");
      const data = await resp.json();
      auditBody.innerHTML = "";
      for (const entry of data.auditTrail || []) {
        prependAuditRow(entry);
      }
    } catch (err) {
      addResult("err", "GetAuditTrail failed", String(err));
    }
  }

  async function submitOrder(rawSymbol, rawQty, rawNote) {
    try {
      const outcome = await postJson("/api/orders", {
        symbol: rawSymbol,
        quantity: rawQty,
        note: rawNote,
      });
      renderOrderOutcome(outcome);
    } catch (err) {
      addResult("err", "SubmitOrder request failed", String(err));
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
    addResult(
      "transform",
      "Sending 5x Burst via Rust dxn-signalr-client (Limit is 3 per 2s)…",
      "Expecting first 3 to pass and 4th/5th to hit HubException."
    );
    try {
      const data = await postJson("/api/orders/burst", { count: 5 });
      for (const outcome of data.results || []) {
        renderOrderOutcome(outcome);
      }
    } catch (err) {
      addResult("err", "Burst request failed", String(err));
    }
  });

  internalErrBtn.addEventListener("click", async () => {
    try {
      const res = await postJson("/api/internal-error", {});
      setPipelineState("pass", "pass", "pass", "block");
      addResult(
        "err",
        "Internal Error Masked (enable_detailed_errors = false)",
        `Rust client received: ${res.error}\n(Server secret "sensitive-db-connection-string-must-not-leak" leaked? ${res.masked ? "NO" : "YES"})`
      );
    } catch (err) {
      addResult("err", "TriggerInternalError failed", String(err));
    }
  });

  reloadAuditBtn.addEventListener("click", loadAuditTrail);

  function connectEvents() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "audit" && msg.entry) {
          prependAuditRow(msg.entry);
        }
      } catch (_) {}
    };
  }

  async function boot() {
    try {
      const resp = await fetch("/api/state");
      const state = await resp.json();
      connStatusEl.textContent = state.connected ? "Connected (Rust Client)" : "Disconnected";
      connStatusEl.className = `pill ${state.connected ? "pill-ok" : "pill-err"}`;
      auditBody.innerHTML = "";
      for (const entry of state.auditTrail || []) {
        prependAuditRow(entry);
      }
      connectEvents();
    } catch (err) {
      connStatusEl.textContent = "Client UI Offline";
      connStatusEl.className = "pill pill-err";
      addResult("err", "Failed to load /api/state", String(err));
    }
  }

  boot();
})();
