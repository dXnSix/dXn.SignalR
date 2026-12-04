(() => {
  const FEATURED = [
    { symbol: "AAPL", label: "Apple Inc." },
    { symbol: "MSFT", label: "Microsoft Corp." },
    { symbol: "NVDA", label: "NVIDIA Corp." },
    { symbol: "BTC", label: "Bitcoin / USD" },
  ];
  const MAX_HISTORY = 32;

  const connStatusEl = document.getElementById("connStatus");
  const protoJsonBtn = document.getElementById("protoJsonBtn");
  const protoMsgpackBtn = document.getElementById("protoMsgpackBtn");
  const statProtocolEl = document.getElementById("statProtocol");
  const statTicksEl = document.getElementById("statTicks");
  const statStreamsEl = document.getElementById("statStreams");
  const statFramesEl = document.getElementById("statFrames");
  const tickerGridEl = document.getElementById("tickerGrid");
  const streamBadgeEl = document.getElementById("streamBadge");
  const streamSymbolSelect = document.getElementById("streamSymbolSelect");
  const startStreamBtn = document.getElementById("startStreamBtn");
  const cancelStreamBtn = document.getElementById("cancelStreamBtn");
  const streamTapeEl = document.getElementById("streamTape");
  const shockSymbolSelect = document.getElementById("shockSymbolSelect");
  const shockPctInput = document.getElementById("shockPctInput");
  const shockSurgeBtn = document.getElementById("shockSurgeBtn");
  const shockDropBtn = document.getElementById("shockDropBtn");
  const shockCustomBtn = document.getElementById("shockCustomBtn");
  const eventLogEl = document.getElementById("eventLog");

  let activeProtocol = "json";
  const market = new Map();
  const cardRefs = new Map();

  function formatPrice(symbol, price) {
    return symbol === "BTC"
      ? `$${price.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`
      : `$${price.toFixed(2)}`;
  }

  function addTapeLine(container, text, cls = "") {
    const div = document.createElement("div");
    div.className = `tape-line ${cls}`.trim();
    const ts = new Date().toLocaleTimeString([], { hour12: false });
    div.textContent = `[${ts}] ${text}`;
    container.prepend(div);
    while (container.children.length > 60) {
      container.lastChild.remove();
    }
  }

  function buildCards() {
    tickerGridEl.innerHTML = "";
    for (const item of FEATURED) {
      market.set(item.symbol, { history: [], open: null, last: null, seq: 0 });
      const card = document.createElement("article");
      card.className = "ticker-card";
      card.innerHTML = `
        <div class="card-head">
          <span class="symbol-name">${item.symbol}</span>
          <span class="symbol-sub">${item.label}</span>
        </div>
        <div class="price-row">
          <span class="price-val" data-price>—</span>
          <span class="delta-pill delta-flat" data-delta>0.00%</span>
        </div>
        <svg class="sparkline" viewBox="0 0 240 64" preserveAspectRatio="none">
          <defs>
            <linearGradient id="grad-${item.symbol}" x1="0" x2="0" y1="0" y2="1">
              <stop offset="0%" stop-color="#3b82f6" stop-opacity="0.35" />
              <stop offset="100%" stop-color="#3b82f6" stop-opacity="0.02" />
            </linearGradient>
          </defs>
          <path data-area fill="url(#grad-${item.symbol})" d="" />
          <polyline data-line fill="none" stroke="#60a5fa" stroke-width="2.2" points="" />
        </svg>
        <div class="card-foot">
          <span data-range>Range: —</span>
          <span data-seq>Seq #0</span>
        </div>
      `;
      tickerGridEl.appendChild(card);
      cardRefs.set(item.symbol, {
        card,
        priceEl: card.querySelector("[data-price]"),
        deltaEl: card.querySelector("[data-delta]"),
        lineEl: card.querySelector("[data-line]"),
        areaEl: card.querySelector("[data-area]"),
        rangeEl: card.querySelector("[data-range]"),
        seqEl: card.querySelector("[data-seq]"),
      });
    }
  }

  function updateSparkline(symbol, state, refs, isUp) {
    const hist = state.history;
    if (hist.length < 2) return;
    const min = Math.min(...hist);
    const max = Math.max(...hist);
    const span = max - min || 1;
    const width = 240;
    const height = 56;
    const padY = 4;

    const pts = hist.map((val, idx) => {
      const x = (idx / (hist.length - 1)) * width;
      const y = padY + height - ((val - min) / span) * height;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    });

    const strokeColor = isUp ? "#4ade80" : "#f87171";
    refs.lineEl.setAttribute("stroke", strokeColor);
    refs.lineEl.setAttribute("points", pts.join(" "));
    refs.areaEl.setAttribute("d", `M 0,64 L ${pts.join(" L ")} L ${width},64 Z`);
    refs.rangeEl.textContent = `L ${formatPrice(symbol, min)} · H ${formatPrice(symbol, max)}`;
  }

  function renderCard(symbol, state, flashUp) {
    const refs = cardRefs.get(symbol);
    if (!refs || state.last === null) return;
    const pct = state.open ? ((state.last - state.open) / state.open) * 100 : 0;
    refs.priceEl.textContent = formatPrice(symbol, state.last);
    refs.deltaEl.textContent = `${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%`;
    refs.deltaEl.className = `delta-pill ${pct > 0 ? "delta-up" : pct < 0 ? "delta-down" : "delta-flat"}`;
    refs.seqEl.textContent = `Seq #${state.seq}`;
    updateSparkline(symbol, state, refs, pct >= 0);

    if (flashUp !== null) {
      refs.card.classList.remove("flash-up", "flash-down");
      void refs.card.offsetWidth;
      refs.card.classList.add(flashUp ? "flash-up" : "flash-down");
    }
  }

  function handleQuote(quote) {
    const sym = quote.symbol;
    const state = market.get(sym);
    if (!state) return;

    const prev = state.last;
    if (state.open === null) state.open = quote.price;
    state.last = quote.price;
    state.seq = quote.sequence;
    state.history.push(quote.price);
    if (state.history.length > MAX_HISTORY) state.history.shift();

    const pct = state.open ? ((quote.price - state.open) / state.open) * 100 : 0;
    const up = prev === null ? pct >= 0 : quote.price >= prev;
    renderCard(sym, state, up);
  }

  function applyStats(stats) {
    if (!stats) return;
    statTicksEl.textContent = stats.broadcastTicks.toLocaleString();
    statStreamsEl.textContent = `${stats.startedStreams} / ${stats.canceledStreams}`;
    statFramesEl.textContent = `${stats.jsonFrameBytes} B vs ${stats.messagepackFrameBytes} B`;
  }

  function applyProtocol(proto, connected) {
    activeProtocol = proto;
    protoJsonBtn.classList.toggle("active", proto === "json");
    protoMsgpackBtn.classList.toggle("active", proto === "messagepack");
    statProtocolEl.textContent = proto === "messagepack" ? "MessagePack (Binary)" : "JSON (Text)";
    connStatusEl.textContent = connected ? `Connected · ${proto.toUpperCase()} (Rust)` : "Disconnected";
    connStatusEl.className = `pill ${connected ? "pill-ok" : "pill-err"}`;
  }

  function applyStreamStatus(active, label) {
    streamBadgeEl.textContent = label || (active ? "Streaming" : "Idle");
    streamBadgeEl.className = `pill ${active ? "pill-ok" : label === "Canceled" ? "pill-warn" : "pill-muted"}`;
    startStreamBtn.disabled = active;
    cancelStreamBtn.disabled = !active;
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

  async function switchProtocol(proto) {
    if (proto === activeProtocol) return;
    connStatusEl.textContent = `Switching to ${proto}…`;
    connStatusEl.className = "pill pill-warn";
    try {
      const state = await postJson("/api/protocol", { protocol: proto });
      applyProtocol(state.protocol, state.connected);
      applyStats(state.stats);
      applyStreamStatus(state.streamActive, state.streamActive ? `Streaming ${state.streamSymbol}` : "Idle");
    } catch (err) {
      connStatusEl.textContent = "Switch Failed";
      connStatusEl.className = "pill pill-err";
      addTapeLine(eventLogEl, `Protocol switch failed: ${err.message}`, "down");
    }
  }

  async function triggerShock(deltaPct) {
    const symbol = shockSymbolSelect.value;
    try {
      const res = await postJson("/api/shock", { symbol, deltaPercent: Number(deltaPct) });
      if (res.quote) handleQuote(res.quote);
      if (res.stats) applyStats(res.stats);
    } catch (err) {
      addTapeLine(eventLogEl, `TriggerMarketShock failed: ${err.message}`, "down");
    }
  }

  protoJsonBtn.addEventListener("click", () => switchProtocol("json"));
  protoMsgpackBtn.addEventListener("click", () => switchProtocol("messagepack"));

  startStreamBtn.addEventListener("click", async () => {
    const symbol = streamSymbolSelect.value;
    try {
      const res = await postJson("/api/stream/start", { symbol, maxItems: 500, intervalMs: 250 });
      applyStreamStatus(true, `Streaming ${symbol}`);
      if (res.stats) applyStats(res.stats);
    } catch (err) {
      addTapeLine(streamTapeEl, `Start StreamQuotes failed: ${err.message}`, "down");
    }
  });

  cancelStreamBtn.addEventListener("click", async () => {
    try {
      const res = await postJson("/api/stream/cancel", {});
      applyStreamStatus(false, "Canceled");
      if (res.stats) applyStats(res.stats);
    } catch (err) {
      addTapeLine(streamTapeEl, `Cancel stream failed: ${err.message}`, "down");
    }
  });

  shockSurgeBtn.addEventListener("click", () => triggerShock(5));
  shockDropBtn.addEventListener("click", () => triggerShock(-5));
  shockCustomBtn.addEventListener("click", () => triggerShock(parseFloat(shockPctInput.value) || 0));

  function connectEvents() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "tick" && msg.quote) {
          handleQuote(msg.quote);
        } else if (msg.type === "streamItem" && msg.quote) {
          addTapeLine(
            streamTapeEl,
            `${msg.quote.symbol} @ ${formatPrice(msg.quote.symbol, msg.quote.price)} (seq=${msg.quote.sequence})`,
            "up"
          );
          handleQuote(msg.quote);
        } else if (msg.type === "streamStatus") {
          applyStreamStatus(Boolean(msg.active), msg.status);
          if (msg.message) {
            addTapeLine(streamTapeEl, msg.message, msg.active ? "muted" : "down");
          }
        } else if (msg.type === "stats" && msg.stats) {
          applyStats(msg.stats);
        } else if (msg.type === "protocol") {
          applyProtocol(msg.protocol, Boolean(msg.connected));
        } else if (msg.type === "log") {
          addTapeLine(eventLogEl, msg.text, msg.level || "");
        }
      } catch (_) {}
    };
  }

  async function boot() {
    buildCards();
    try {
      const resp = await fetch("/api/state");
      const state = await resp.json();
      applyProtocol(state.protocol || "json", Boolean(state.connected));
      applyStats(state.stats);
      applyStreamStatus(
        Boolean(state.streamActive),
        state.streamActive ? `Streaming ${state.streamSymbol}` : "Idle"
      );
      for (const [sym, hist] of Object.entries(state.quotes || {})) {
        const entry = market.get(sym);
        if (!entry) continue;
        entry.open = hist.open;
        entry.last = hist.last;
        entry.seq = hist.sequence;
        entry.history = Array.isArray(hist.history) ? hist.history.slice(-MAX_HISTORY) : [];
        renderCard(sym, entry, null);
      }
      connectEvents();
    } catch (err) {
      connStatusEl.textContent = "Client UI Offline";
      connStatusEl.className = "pill pill-err";
      addTapeLine(eventLogEl, `Failed to load /api/state: ${err}`, "down");
    }
  }

  boot();
})();
