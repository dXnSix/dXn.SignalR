(() => {
  const statusPill = document.getElementById("status-pill");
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

  let config = { rustSignalrUrl: "", defaultTopic: "orders-eu", defaultShard: "events-default" };
  let connection = null;
  let activeProtocol = "json";
  let activeTopic = "orders-eu";
  let nextOrderSeq = 1002;

  function setStatus(state, label) {
    statusPill.textContent = label;
    statusPill.className = `status-pill status-${state}`;
  }

  function formatDollars(cents) {
    return `$${(Number(cents || 0) / 100).toFixed(2)}`;
  }

  function prependEvent(kindClass, titleText, metaText, bodyText) {
    const card = document.createElement("article");
    card.className = `event-card ${kindClass}`;

    const top = document.createElement("div");
    top.className = "event-top";

    const left = document.createElement("span");
    const protoBadge = document.createElement("span");
    protoBadge.className = "proto-pill";
    protoBadge.textContent = activeProtocol.toUpperCase();
    left.append(protoBadge, document.createTextNode(` ${titleText}`));

    const meta = document.createElement("span");
    meta.className = "muted";
    meta.textContent = metaText;

    top.append(left, meta);

    const body = document.createElement("div");
    body.textContent = bodyText;

    card.append(top, body);
    eventsFeed.prepend(card);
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
          const res = await fetch("/orders/update", {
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

  async function refreshOrders() {
    try {
      const res = await fetch("/orders");
      if (!res.ok) return;
      const data = await res.json();
      statOrders.textContent = String(data.metrics?.ordersCreated ?? 0);
      statDispatches.textContent = String(data.metrics?.dispatchesSent ?? 0);
      statFollowups.textContent = String(data.metrics?.followUpsFired ?? 0);
      statAudits.textContent = String(data.dispatchAuditCount ?? 0);
      renderOrders(data.orders ?? []);
      renderAudits(data.dispatchAudits ?? []);
    } catch {
      // ignore transient refresh failure
    }
  }

  async function joinTopic(topic) {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    activeTopic = topic.trim() || "orders-eu";
    subTopicInput.value = activeTopic;
    await connection.invoke("JoinTopic", activeTopic);
    probeResult.className = "probe-box ok";
    probeResult.textContent = `Joined topic '${activeTopic}' on Rust SignalRHubDO using ${activeProtocol.toUpperCase()} protocol.`;
  }

  async function connectRustSignalR(protocol) {
    activeProtocol = protocol;
    activeProtoLabel.textContent = protocol;
    btnProtoJson.classList.toggle("active", protocol === "json");
    btnProtoMsgpack.classList.toggle("active", protocol === "messagepack");

    if (connection) {
      try {
        await connection.stop();
      } catch {
        // ignore
      }
    }

    if (!config.rustSignalrUrl) {
      setStatus("disconnected", "Missing RUST_SIGNALR_URL");
      return;
    }

    setStatus("connecting", `Connecting (${protocol.toUpperCase()})…`);

    const builder = new signalR.HubConnectionBuilder()
      .withUrl(`${config.rustSignalrUrl}/hubs/events`, {
        transport: signalR.HttpTransportType.WebSockets,
      })
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning);

    if (protocol === "messagepack") {
      builder.withHubProtocol(new signalR.protocols.msgpack.MessagePackHubProtocol());
    }

    connection = builder.build();

    connection.on("OrderEvent", (evt) => {
      const isUpdate = evt.source === "cloudflare-actors-update";
      prependEvent(
        isUpdate ? "event-update" : "event-order",
        `OrderEvent · ${evt.orderId} [${evt.status}]`,
        `${evt.source} · ${new Date(evt.emittedAt).toLocaleTimeString()}`,
        `Customer: ${evt.customer} · Topic: ${evt.topic} · Total: ${formatDollars(evt.totalCents)}`,
      );
      refreshOrders();
    });

    connection.on("OrderFollowUp", (fu) => {
      prependEvent(
        "event-followup",
        `OrderFollowUp (2s Alarm) · ${fu.orderId} [${fu.status}]`,
        `${fu.source} · ${new Date(fu.emittedAt).toLocaleTimeString()}`,
        `Delayed @cloudflare/actors alarm fulfilled order for ${fu.customer} on topic '${fu.topic}'.`,
      );
      refreshOrders();
    });

    connection.onreconnecting(() => setStatus("connecting", `Reconnecting (${protocol.toUpperCase()})…`));
    connection.onreconnected(async () => {
      setStatus("connected", `Connected (${protocol.toUpperCase()})`);
      await joinTopic(activeTopic);
    });
    connection.onclose(() => setStatus("disconnected", "Disconnected"));

    try {
      await connection.start();
      setStatus("connected", `Connected (${protocol.toUpperCase()})`);
      await joinTopic(activeTopic);
    } catch (err) {
      setStatus("disconnected", `Error: ${err.message}`);
    }
  }

  btnProtoJson.addEventListener("click", () => connectRustSignalR("json"));
  btnProtoMsgpack.addEventListener("click", () => connectRustSignalR("messagepack"));

  orderForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const payload = {
      orderId: orderIdInput.value.trim(),
      customer: orderCustomerInput.value.trim(),
      topic: orderTopicInput.value.trim() || "orders-eu",
      totalCents: Number(orderCentsInput.value || 1000),
    };
    try {
      const res = await fetch("/orders", {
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
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) {
      probeResult.className = "probe-box guard";
      probeResult.textContent = "Connect to /hubs/events first.";
      return;
    }
    const t0 = performance.now();
    try {
      const pong = await connection.invoke("PingHub");
      const elapsed = (performance.now() - t0).toFixed(1);
      probeResult.className = "probe-box ok";
      probeResult.textContent = `[${activeProtocol.toUpperCase()}] PingHub() → "${pong}" (${elapsed} ms)`;
    } catch (err) {
      probeResult.className = "probe-box guard";
      probeResult.textContent = `PingHub error: ${err.message}`;
    }
  });

  btnProbeDispatch.addEventListener("click", async () => {
    if (!config.rustSignalrUrl) return;
    try {
      const res = await fetch(`${config.rustSignalrUrl}/__dispatch`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ cmd: "send_all", method: "Blocked", args: [] }),
      });
      const body = await res.text();
      probeResult.className = res.status === 403 ? "probe-box ok" : "probe-box guard";
      probeResult.textContent = `Security guard verified: POST ${config.rustSignalrUrl}/__dispatch → HTTP ${res.status} (${body})`;
    } catch (err) {
      probeResult.className = "probe-box guard";
      probeResult.textContent = `Probe request failed: ${err.message}`;
    }
  });

  btnRefreshOrders.addEventListener("click", () => refreshOrders());
  btnClearEvents.addEventListener("click", () => eventsFeed.replaceChildren());

  async function init() {
    try {
      const res = await fetch("/api/config");
      config = await res.json();
      statRustUrl.textContent = config.rustSignalrUrl || "(unset)";
      activeTopic = config.defaultTopic || "orders-eu";
      subTopicInput.value = activeTopic;
    } catch (err) {
      statRustUrl.textContent = `Config error: ${err.message}`;
    }
    await refreshOrders();
    await connectRustSignalR("json");
    setInterval(refreshOrders, 4000);
  }

  init();
})();
