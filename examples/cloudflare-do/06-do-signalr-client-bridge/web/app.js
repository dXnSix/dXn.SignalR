(() => {
  const el = {
    connBadge: document.getElementById("connBadge"),
    connText: document.getElementById("connText"),
    bridgeBadge: document.getElementById("bridgeBadge"),
    kpiBridgeStatus: document.getElementById("kpiBridgeStatus"),
    kpiTicker: document.getElementById("kpiTicker"),
    kpiLatest: document.getElementById("kpiLatest"),
    kpiCachedCount: document.getElementById("kpiCachedCount"),
    kpiUpstream: document.getElementById("kpiUpstream"),
    publishForm: document.getElementById("publishForm"),
    pubSymbolInput: document.getElementById("pubSymbolInput"),
    pubPriceInput: document.getElementById("pubPriceInput"),
    bumpDownBtn: document.getElementById("bumpDownBtn"),
    bumpUpBtn: document.getElementById("bumpUpBtn"),
    publishBtn: document.getElementById("publishBtn"),
    publishResult: document.getElementById("publishResult"),
    tickerInput: document.getElementById("tickerInput"),
    connectBridgeBtn: document.getElementById("connectBridgeBtn"),
    refreshCacheBtn: document.getElementById("refreshCacheBtn"),
    statusJson: document.getElementById("statusJson"),
    quoteFeed: document.getElementById("quoteFeed"),
    clearFeedBtn: document.getElementById("clearFeedBtn"),
    cacheTableBody: document.getElementById("cacheTableBody"),
  };

  let connection = null;

  function nowStr() {
    return new Date().toLocaleTimeString([], { hour12: false });
  }

  function setConnected(state) {
    el.connBadge.className = `status-pill status-${state}`;
    el.connText.textContent =
      state === "connected" ? "Connected" : state === "connecting" ? "Connecting..." : "Disconnected";
    const ok = state === "connected";
    el.connectBridgeBtn.disabled = !ok;
    el.refreshCacheBtn.disabled = !ok;
  }

  function appendQuote(symbol, price, seq) {
    const card = document.createElement("div");
    card.className = "quote-card";
    const left = document.createElement("div");
    const sym = document.createElement("div");
    sym.className = "quote-sym";
    sym.textContent = `${symbol} · seq=${seq}`;
    const meta = document.createElement("div");
    meta.className = "quote-meta";
    meta.textContent = `Relayed via BridgeHubDO @ ${nowStr()}`;
    left.append(sym, meta);

    const pr = document.createElement("div");
    pr.className = "quote-price";
    pr.textContent = `$${Number(price).toFixed(2)}`;
    card.append(left, pr);

    el.quoteFeed.prepend(card);
    el.kpiLatest.textContent = `${symbol} $${Number(price).toFixed(2)} (seq=${seq})`;
  }

  function renderCacheTable(quotes) {
    el.kpiCachedCount.textContent = String(quotes.length);
    el.cacheTableBody.innerHTML = "";
    if (quotes.length === 0) {
      el.cacheTableBody.innerHTML = '<tr><td colspan="4" class="muted">No rows in SQLite bridge_events yet.</td></tr>';
      return;
    }
    const sorted = [...quotes].sort((a, b) => b.seq - a.seq);
    for (const q of sorted) {
      const tr = document.createElement("tr");
      const ts = new Date(q.receivedAtMs).toLocaleTimeString([], { hour12: false });
      tr.innerHTML = `<td>${q.seq}</td><td>${q.symbol}</td><td>$${Number(q.price).toFixed(2)}</td><td>${ts}</td>`;
      el.cacheTableBody.appendChild(tr);
    }
    if (sorted.length > 0 && el.kpiLatest.textContent === "—") {
      const top = sorted[0];
      el.kpiLatest.textContent = `${top.symbol} $${Number(top.price).toFixed(2)} (seq=${top.seq})`;
    }
  }

  function renderStatus(status) {
    el.kpiBridgeStatus.textContent = status.status;
    el.bridgeBadge.textContent = `Bridge: ${status.status}`;
    el.kpiTicker.textContent = status.ticker;
    el.kpiCachedCount.textContent = String(status.cachedEventCount);
    el.kpiUpstream.textContent = status.upstreamUrl || "not set";
    el.statusJson.textContent = JSON.stringify(status, null, 2);
  }

  async function refreshBridgeAndCache() {
    if (!connection) return;
    const [status, quotes] = await Promise.all([
      connection.invoke("GetBridgeStatus"),
      connection.invoke("GetCachedQuotes"),
    ]);
    renderStatus(status);
    renderCacheTable(quotes);
  }

  async function connectDownstream() {
    setConnected("connecting");
    const conn = new signalR.HubConnectionBuilder()
      .withUrl("/hubs/edge", {
        transport: signalR.HttpTransportType.WebSockets,
      })
      .withAutomaticReconnect()
      .configureLogging(signalR.LogLevel.Warning)
      .build();

    conn.on("EdgeQuote", (symbol, price, seq) => {
      appendQuote(symbol, price, seq);
      refreshBridgeAndCache().catch(() => {});
    });

    conn.onclose(() => {
      setConnected("disconnected");
    });

    try {
      await conn.start();
      connection = conn;
      setConnected("connected");
      await refreshBridgeAndCache();
    } catch (err) {
      setConnected("disconnected");
      el.statusJson.textContent = `Failed to connect to /hubs/edge: ${err.message || err}`;
    }
  }

  el.bumpDownBtn.addEventListener("click", () => {
    const val = Math.max(0.05, (Number(el.pubPriceInput.value) || 145) - 0.5);
    el.pubPriceInput.value = val.toFixed(2);
  });

  el.bumpUpBtn.addEventListener("click", () => {
    const val = (Number(el.pubPriceInput.value) || 145) + 0.5;
    el.pubPriceInput.value = val.toFixed(2);
  });

  el.publishForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const symbol = (el.pubSymbolInput.value.trim() || "DXN").toUpperCase();
    const price = Number(el.pubPriceInput.value);
    if (!Number.isFinite(price)) return;

    el.publishBtn.disabled = true;
    try {
      const resp = await fetch("/api/upstream/publish", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ symbol, price }),
      });
      const text = await resp.text();
      el.publishResult.classList.remove("muted");
      el.publishResult.textContent = `HTTP ${resp.status} from upstream Tokio MarketFeedHub -> ${text}`;
    } catch (err) {
      el.publishResult.textContent = `Upstream publish failed: ${err.message || err}`;
    } finally {
      el.publishBtn.disabled = false;
    }
  });

  el.connectBridgeBtn.addEventListener("click", async () => {
    if (!connection) return;
    const ticker = (el.tickerInput.value.trim() || "DXN").toUpperCase();
    el.pubSymbolInput.value = ticker;
    try {
      const status = await connection.invoke("ConnectUpstream", null, ticker);
      renderStatus(status);
      await refreshBridgeAndCache();
    } catch (err) {
      el.statusJson.textContent = `ConnectUpstream failed: ${err.message || err}`;
    }
  });

  el.refreshCacheBtn.addEventListener("click", refreshBridgeAndCache);
  el.clearFeedBtn.addEventListener("click", () => { el.quoteFeed.innerHTML = ""; });

  connectDownstream();
})();
