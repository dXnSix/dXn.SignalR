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
  let connection = null;
  let activeStreamSub = null;
  let statsTimer = null;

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

  function handleQuote(quote) {
    const sym = quote.symbol;
    const state = market.get(sym);
    const refs = cardRefs.get(sym);
    if (!state || !refs) return;

    const prev = state.last;
    if (state.open === null) state.open = quote.price;
    state.last = quote.price;
    state.seq = quote.sequence;
    state.history.push(quote.price);
    if (state.history.length > MAX_HISTORY) state.history.shift();

    const pct = state.open ? ((quote.price - state.open) / state.open) * 100 : 0;
    const up = prev === null ? pct >= 0 : quote.price >= prev;

    refs.priceEl.textContent = formatPrice(sym, quote.price);
    refs.deltaEl.textContent = `${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%`;
    refs.deltaEl.className = `delta-pill ${pct > 0 ? "delta-up" : pct < 0 ? "delta-down" : "delta-flat"}`;
    refs.seqEl.textContent = `Seq #${quote.sequence}`;
    updateSparkline(sym, state, refs, pct >= 0);

    refs.card.classList.remove("flash-up", "flash-down");
    void refs.card.offsetWidth;
    refs.card.classList.add(up ? "flash-up" : "flash-down");
  }

  async function refreshStats() {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    try {
      const stats = await connection.invoke("GetStats");
      statTicksEl.textContent = stats.broadcastTicks.toLocaleString();
      statStreamsEl.textContent = `${stats.startedStreams} / ${stats.canceledStreams}`;
      statFramesEl.textContent = `${stats.jsonFrameBytes} B vs ${stats.messagepackFrameBytes} B`;
    } catch (_) {}
  }

  function stopActiveStream(logMsg = false) {
    if (activeStreamSub) {
      activeStreamSub.dispose();
      activeStreamSub = null;
      streamBadgeEl.textContent = "Canceled";
      streamBadgeEl.className = "pill pill-warn";
      startStreamBtn.disabled = false;
      cancelStreamBtn.disabled = true;
      if (logMsg) {
        addTapeLine(streamTapeEl, "Sent CancelInvocation — server drops LiveQuoteStream.", "down");
        setTimeout(refreshStats, 150);
      }
    }
  }

  async function connectWithProtocol(proto) {
    stopActiveStream(false);
    if (statsTimer) {
      clearInterval(statsTimer);
      statsTimer = null;
    }
    if (connection) {
      try { await connection.stop(); } catch (_) {}
    }

    activeProtocol = proto;
    protoJsonBtn.classList.toggle("active", proto === "json");
    protoMsgpackBtn.classList.toggle("active", proto === "messagepack");
    statProtocolEl.textContent = proto === "messagepack" ? "MessagePack (Binary)" : "JSON (Text)";
    connStatusEl.textContent = `Connecting (${proto})…`;
    connStatusEl.className = "pill pill-warn";

    const builder = new signalR.HubConnectionBuilder()
      .withUrl("/hubs/ticker")
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning);

    if (proto === "messagepack") {
      builder.withHubProtocol(new signalR.protocols.msgpack.MessagePackHubProtocol());
    }

    connection = builder.build();
    connection.on("MarketTick", handleQuote);
    connection.onclose(() => {
      connStatusEl.textContent = "Disconnected";
      connStatusEl.className = "pill pill-err";
    });

    try {
      await connection.start();
      connStatusEl.textContent = `Connected · ${proto.toUpperCase()}`;
      connStatusEl.className = "pill pill-ok";
      addTapeLine(eventLogEl, `Connected to /hubs/ticker using ${proto.toUpperCase()} protocol.`, "up");

      for (const item of FEATURED) {
        const quote = await connection.invoke("GetQuote", item.symbol);
        handleQuote(quote);
      }
      await refreshStats();
      statsTimer = setInterval(refreshStats, 1500);
    } catch (err) {
      connStatusEl.textContent = "Failed";
      connStatusEl.className = "pill pill-err";
      addTapeLine(eventLogEl, `Connection failed: ${err}`, "down");
    }
  }

  async function triggerShock(deltaPct) {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    const symbol = shockSymbolSelect.value;
    try {
      const quote = await connection.invoke("TriggerMarketShock", symbol, Number(deltaPct));
      addTapeLine(
        eventLogEl,
        `Shock ${symbol} (${deltaPct >= 0 ? "+" : ""}${deltaPct}%) -> ${formatPrice(symbol, quote.price)} (seq=${quote.sequence})`,
        deltaPct >= 0 ? "up" : "down"
      );
      await refreshStats();
    } catch (err) {
      addTapeLine(eventLogEl, `TriggerMarketShock failed: ${err}`, "down");
    }
  }

  protoJsonBtn.addEventListener("click", () => {
    if (activeProtocol !== "json") connectWithProtocol("json");
  });
  protoMsgpackBtn.addEventListener("click", () => {
    if (activeProtocol !== "messagepack") connectWithProtocol("messagepack");
  });

  startStreamBtn.addEventListener("click", () => {
    if (!connection || connection.state !== signalR.HubConnectionState.Connected) return;
    stopActiveStream(false);
    const symbol = streamSymbolSelect.value;
    streamBadgeEl.textContent = `Streaming ${symbol}`;
    streamBadgeEl.className = "pill pill-ok";
    startStreamBtn.disabled = true;
    cancelStreamBtn.disabled = false;
    addTapeLine(streamTapeEl, `Subscribed to StreamQuotes("${symbol}", 500, 250ms)…`, "muted");

    activeStreamSub = connection.stream("StreamQuotes", symbol, 500, 250).subscribe({
      next: (quote) => {
        addTapeLine(streamTapeEl, `${quote.symbol} @ ${formatPrice(quote.symbol, quote.price)} (seq=${quote.sequence})`, "up");
        handleQuote(quote);
      },
      complete: () => {
        activeStreamSub = null;
        streamBadgeEl.textContent = "Completed";
        streamBadgeEl.className = "pill pill-muted";
        startStreamBtn.disabled = false;
        cancelStreamBtn.disabled = true;
        addTapeLine(streamTapeEl, `StreamQuotes("${symbol}") completed normally.`, "muted");
        refreshStats();
      },
      error: (err) => {
        activeStreamSub = null;
        streamBadgeEl.textContent = "Error";
        streamBadgeEl.className = "pill pill-err";
        startStreamBtn.disabled = false;
        cancelStreamBtn.disabled = true;
        addTapeLine(streamTapeEl, `Stream error: ${err}`, "down");
      },
    });
    setTimeout(refreshStats, 150);
  });

  cancelStreamBtn.addEventListener("click", () => stopActiveStream(true));
  shockSurgeBtn.addEventListener("click", () => triggerShock(5));
  shockDropBtn.addEventListener("click", () => triggerShock(-5));
  shockCustomBtn.addEventListener("click", () => triggerShock(parseFloat(shockPctInput.value) || 0));

  buildCards();
  connectWithProtocol("json");
})();
