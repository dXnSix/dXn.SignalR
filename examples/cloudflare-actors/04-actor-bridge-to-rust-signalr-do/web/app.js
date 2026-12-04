(() => {
  const statusPill = document.getElementById("status-pill");
  const btnProtoBoth = document.getElementById("btn-proto-both");
  const btnProtoJson = document.getElementById("btn-proto-json");
  const btnProtoMsgpack = document.getElementById("btn-proto-msgpack");
  const activeProtoLabel = document.getElementById("active-proto-label");
  const statOrders = document.getElementById("stat-orders");
  const statDispatches = document.getElementById("stat-dispatches");
  const statFollowups = document.getElementById("stat-followups");
  const statAudits = document.getElementById("stat-audits");
  const statRustUrl = document.getElementById("stat-rust-url");
  const orderForm = document.getElementById("order-form");
  const orderIdInput = document.getElementById("order-id");
  const orderCustomerInput = document.getElementById("order-customer");
  const orderTopicInput = document.getElementById("order-topic");
  const orderCentsInput = document.getElementById("order-cents");
  const orderSubmitResult = document.getElementById("order-submit-result");
  const topicForm = document.getElementById("topic-form");
  const subTopicInput = document.getElementById("sub-topic");
  const btnPingHub = document.getElementById("btn-ping-hub");
  const btnProbeDispatch = document.getElementById("btn-probe-dispatch");
  const probeResult = document.getElementById("probe-result");
  const ordersTbody = document.getElementById("orders-tbody");
  const auditsTbody = document.getElementById("audits-tbody");
  const btnRefreshOrders = document.getElementById("btn-refresh-orders");
  const eventsFeed = document.getElementById("events-feed");
  const btnClearEvents = document.getElementById("btn-clear-events");

  let activeProtocol = "both";
  let activeTopic = "orders-eu";
  let nextOrderSeq = 1002;
  let allEvents = [];

  function setStatus(state, label) {
    statusPill.textContent = label;
    statusPill.className = `status-pill status-${state}`;
  }

  function formatDollars(cents) {
    return `$${(Number(cents || 0) / 100).toFixed(2)}`;
  }

  function matchesProtocolFilter(protocol) {
    return activeProtocol === "both" || activeProtocol === protocol;
  }

  function buildEventCard(evt) {
    if (!evt || !evt.event) return null;
    if (evt.event === "order_event") {
      const protocol = evt.data.protocol || "json";
      const o = evt.data.payload;
      if (!matchesProtocolFilter(protocol)) return null;
      const isUpdate = o.source === "cloudflare-actors-update";
      return createCardElement(
        isUpdate ? "event-update" : "event-order",
        protocol,
        `OrderEvent · ${o.orderId} [${o.status}]`,
        `${o.source} · ${new Date(o.emittedAt).toLocaleTimeString()}`,
        `Customer: ${o.customer} · Topic: ${o.topic} · Total: ${formatDollars(o.totalCents)}`,
      );
    }
    if (evt.event === "order_followup") {
      const protocol = evt.data.protocol || "json";
      const fu = evt.data.payload;
      if (!matchesProtocolFilter(protocol)) return null;
      return createCardElement(
        "event-followup",
        protocol,
        `OrderFollowUp (2s Alarm) · ${fu.orderId} [${fu.status}]`,
        `${fu.source} · ${new Date(fu.emittedAt).toLocaleTimeString()}`,
        `Delayed @cloudflare/actors alarm fulfilled order for ${fu.customer} on topic '${fu.topic}'.`,
      );
    }
    return null;
  }

  function createCardElement(kindClass, protocol, titleText, metaText, bodyText) {
    const card = document.createElement("article");
    card.className = `event-card ${kindClass}`;

    const top = document.createElement("div");
    top.className = "event-top";

    const left = document.createElement("span");
    const protoBadge = document.createElement("span");
    protoBadge.className = "proto-pill";
    protoBadge.textContent = protocol.toUpperCase();
    left.append(protoBadge, document.createTextNode(` ${titleText}`));

    const meta = document.createElement("span");
    meta.className = "muted";
    meta.textContent = metaText;

    top.append(left, meta);

    const body = document.createElement("div");
    body.textContent = bodyText;

    card.append(top, body);
    return card;
  }

  function renderAllEvents() {
    eventsFeed.replaceChildren();
    for (const evt of allEvents) {
      const card = buildEventCard(evt);
      if (card) eventsFeed.prepend(card);
    }
  }

  function renderOrders(orders) {
    ordersTbody.replaceChildren();
    if (!Array.isArray(orders) || orders.length === 0) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 6;
      td.className = "muted center";
      td.textContent = "No orders yet. Submit one on the left!";
      tr.appendChild(td);
      ordersTbody.appendChild(tr);
      return;
    }

    const statuses = ["accepted", "packing", "shipped", "fulfilled", "cancelled"];
    for (const o of orders) {
      const tr = document.createElement("tr");

      const tdId = document.createElement("td");
      const idCode = document.createElement("code");
      idCode.textContent = o.orderId;
      tdId.appendChild(idCode);

      const tdCust = document.createElement("td");
      tdCust.textContent = o.customer;

      const tdTopic = document.createElement("td");
      const tCode = document.createElement("code");
      tCode.textContent = o.topic;
      tdTopic.appendChild(tCode);

      const tdTotal = document.createElement("td");
      tdTotal.textContent = formatDollars(o.totalCents);

      const tdStatus = document.createElement("td");
      const badge = document.createElement("span");
      badge.className = `status-badge st-${o.status}`;
      badge.textContent = o.status;
      tdStatus.appendChild(badge);

      const tdUpdate = document.createElement("td");
      const wrap = document.createElement("div");
      wrap.className = "update-inline";
      const sel = document.createElement("select");
      for (const st of statuses) {
        const opt = document.createElement("option");
        opt.value = st;
        opt.textContent = st;
        if (st === o.status) opt.selected = true;
        sel.appendChild(opt);
      }
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "btn-mini";
      btn.textContent = "Update";
      btn.addEventListener("click", async () => {
        try {
          const res = await fetch("/api/orders/update", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ orderId: o.orderId, status: sel.value }),
          });
          const data = await res.json();
          if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
          orderSubmitResult.className = "probe-box ok";
          orderSubmitResult.textContent = `Updated ${data.orderId} → '${data.status}' (bridge HTTP ${data.dispatchStatus})`;
          await refreshOrders();
        } catch (err) {
          orderSubmitResult.className = "probe-box guard";
          orderSubmitResult.textContent = `Update error: ${err.message}`;
        }
      });
      wrap.append(sel, btn);
      tdUpdate.appendChild(wrap);

      tr.append(tdId, tdCust, tdTopic, tdTotal, tdStatus, tdUpdate);
      ordersTbody.appendChild(tr);
    }
  }

  function renderAudits(audits) {
    auditsTbody.replaceChildren();
    if (!Array.isArray(audits) || audits.length === 0) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 6;
      td.className = "muted center";
      td.textContent = "No bridge dispatches recorded yet.";
      tr.appendChild(td);
      auditsTbody.appendChild(tr);
      return;
    }

    for (const a of audits) {
      const tr = document.createElement("tr");
      const tdId = document.createElement("td");
      tdId.textContent = String(a.id);

      const tdOrder = document.createElement("td");
      const oCode = document.createElement("code");
      oCode.textContent = a.orderId;
      tdOrder.appendChild(oCode);

      const tdMethod = document.createElement("td");
      const mCode = document.createElement("code");
      mCode.textContent = a.method;
      tdMethod.appendChild(mCode);

      const tdShard = document.createElement("td");
      tdShard.textContent = a.shard;

      const tdCode = document.createElement("td");
      tdCode.textContent = String(a.statusCode);

      const tdTime = document.createElement("td");
      tdTime.textContent = a.dispatchedAt ? new Date(a.dispatchedAt).toLocaleTimeString() : "—";

      tr.append(tdId, tdOrder, tdMethod, tdShard, tdCode, tdTime);
      auditsTbody.appendChild(tr);
    }
  }

  function applyOrdersSnapshot(data) {
    if (!data || data.error) return;
    statOrders.textContent = String(data.metrics?.ordersCreated ?? 0);
    statDispatches.textContent = String(data.metrics?.dispatchesSent ?? 0);
    statFollowups.textContent = String(data.metrics?.followUpsFired ?? 0);
    statAudits.textContent = String(data.dispatchAuditCount ?? 0);
    renderOrders(data.orders ?? []);
    renderAudits(data.dispatchAudits ?? []);
  }

  async function refreshOrders() {
    try {
      const res = await fetch("/api/orders");
      if (!res.ok) return;
      applyOrdersSnapshot(await res.json());
    } catch {
      // ignore transient refresh failure
    }
  }

  function updateProtocolButtons(protocol) {
    activeProtocol = protocol;
    activeProtoLabel.textContent = protocol;
    btnProtoBoth.classList.toggle("active", protocol === "both");
    btnProtoJson.classList.toggle("active", protocol === "json");
    btnProtoMsgpack.classList.toggle("active", protocol === "messagepack");
  }

  async function selectProtocol(protocol) {
    updateProtocolButtons(protocol);
    renderAllEvents();
    try {
      const res = await fetch("/api/protocol", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ protocol }),
      });
      if (res.ok) {
        probeResult.className = "probe-box ok";
        probeResult.textContent = `Switched UI delivery view & RPC target to ${protocol.toUpperCase()} on live Rust dxn-signalr-client.`;
      }
    } catch (err) {
      probeResult.className = "probe-box guard";
      probeResult.textContent = `Protocol switch error: ${err.message}`;
    }
  }

  async function joinTopic(topic) {
    activeTopic = topic.trim() || "orders-eu";
    subTopicInput.value = activeTopic;
    try {
      const res = await fetch("/api/topic", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ topic: activeTopic }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      probeResult.className = "probe-box ok";
      probeResult.textContent = `Both JSON and MessagePack Rust clients joined topic '${data.topic}' on Rust SignalRHubDO.`;
    } catch (err) {
      probeResult.className = "probe-box guard";
      probeResult.textContent = `JoinTopic error: ${err.message}`;
    }
  }

  async function loadInitialState() {
    setStatus("connecting", "Loading Rust Dual-Protocol State…");
    try {
      const res = await fetch("/api/state");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      statRustUrl.textContent = data.rustSignalrUrl || "(unset)";
      activeTopic = data.activeTopic || "orders-eu";
      subTopicInput.value = activeTopic;
      updateProtocolButtons(data.activeProtocol || "both");
      const connected = Boolean(data.connectedJson && data.connectedMessagePack);
      setStatus(
        connected ? "connected" : "disconnected",
        connected ? "Connected (Rust Dual JSON + MessagePack)" : "Disconnected",
      );
      if (data.ordersSnapshot) applyOrdersSnapshot(data.ordersSnapshot);
      allEvents = Array.isArray(data.recentEvents) ? data.recentEvents : [];
      renderAllEvents();
    } catch (err) {
      setStatus("disconnected", `Error: ${err.message}`);
    }
  }

  function startEventStream() {
    const es = new EventSource("/events");
    const handleStreamEvent = (ev) => {
      const parsed = JSON.parse(ev.data);
      allEvents.push(parsed);
      const card = buildEventCard(parsed);
      if (card) eventsFeed.prepend(card);
      refreshOrders();
    };
    es.addEventListener("order_event", handleStreamEvent);
    es.addEventListener("order_followup", handleStreamEvent);
    es.addEventListener("status", (ev) => {
      const parsed = JSON.parse(ev.data);
      const info = parsed.data;
      if (info) {
        setStatus(info.connected ? "connected" : "connecting", info.label || "Connected");
      }
    });
    es.onerror = () => setStatus("connecting", "Reconnecting SSE…");
    es.onopen = () => setStatus("connected", "Connected (Rust Dual JSON + MessagePack)");
  }

  btnProtoBoth.addEventListener("click", () => selectProtocol("both"));
  btnProtoJson.addEventListener("click", () => selectProtocol("json"));
  btnProtoMsgpack.addEventListener("click", () => selectProtocol("messagepack"));

  orderForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const payload = {
      orderId: orderIdInput.value.trim(),
      customer: orderCustomerInput.value.trim(),
      topic: orderTopicInput.value.trim() || "orders-eu",
      totalCents: Number(orderCentsInput.value || 1000),
    };
    try {
      const res = await fetch("/api/orders", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      orderSubmitResult.className = "probe-box ok";
      orderSubmitResult.textContent = `HTTP 201 · ${data.orderId} dispatched (HTTP ${data.dispatchStatus}), 2s alarm '${data.followUpScheduleId}' queued.`;
      nextOrderSeq += 1;
      orderIdInput.value = `ORD-${nextOrderSeq}`;
      await refreshOrders();
    } catch (err) {
      orderSubmitResult.className = "probe-box guard";
      orderSubmitResult.textContent = `Order error: ${err.message}`;
    }
  });

  topicForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    await joinTopic(subTopicInput.value);
  });

  document.querySelectorAll(".topic-chip").forEach((chip) => {
    chip.addEventListener("click", async () => {
      orderTopicInput.value = chip.dataset.topic;
      await joinTopic(chip.dataset.topic);
    });
  });

  btnPingHub.addEventListener("click", async () => {
    try {
      const res = await fetch("/api/ping", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ protocol: activeProtocol }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      probeResult.className = "probe-box ok";
      probeResult.textContent = `[${String(data.protocol).toUpperCase()}] Rust PingHub() → "${data.reply}" (${Number(data.elapsedMs).toFixed(1)} ms)`;
    } catch (err) {
      probeResult.className = "probe-box guard";
      probeResult.textContent = `PingHub error: ${err.message}`;
    }
  });

  btnProbeDispatch.addEventListener("click", async () => {
    try {
      const res = await fetch("/api/probe-dispatch", { method: "POST" });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      probeResult.className = data.blocked ? "probe-box ok" : "probe-box guard";
      probeResult.textContent = `Security guard verified: POST ${data.target} → HTTP ${data.status} (${data.body})`;
    } catch (err) {
      probeResult.className = "probe-box guard";
      probeResult.textContent = `Probe request failed: ${err.message}`;
    }
  });

  btnRefreshOrders.addEventListener("click", () => refreshOrders());
  btnClearEvents.addEventListener("click", () => {
    allEvents = [];
    eventsFeed.replaceChildren();
  });

  loadInitialState();
  startEventStream();
  setInterval(refreshOrders, 4000);
})();
