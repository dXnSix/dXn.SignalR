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

  function fmtTime(ms) {
    return new Date(ms || Date.now()).toLocaleTimeString([], { hour12: false });
  }

  function prependQuote({ symbol, price, seq, timestampMs = null }) {
    const card = document.createElement("div");
    card.className = "quote-card";
    const left = document.createElement("div");
    const sym = document.createElement("div");
    sym.className = "quote-sym";
    sym.textContent = `${symbol} · seq=${seq}`;
    const meta = document.createElement("div");
    meta.className = "quote-meta";
    meta.textContent = `Relayed via BridgeHubDO -> Rust dxn-signalr-client @ ${fmtTime(timestampMs)}`;
    left.append(sym, meta);

    const pr = document.createElement("div");
    pr.className = "quote-price";
    pr.textContent = `$${Number(price).toFixed(2)}`;
    card.append(left, pr);

    el.quoteFeed.prepend(card);
    el.kpiLatest.textContent = `${symbol} $${Number(price).toFixed(2)} (seq=${seq})`;
  }

  function renderCacheTable(quotes) {
    const list = quotes || [];
    el.kpiCachedCount.textContent = String(list.length);
    el.cacheTableBody.innerHTML = "";
    if (list.length === 0) {
      el.cacheTableBody.innerHTML = '<tr><td colspan="4" class="muted">No rows in SQLite bridge_events yet.</td></tr>';
      return;
    }
    const sorted = [...list].sort((a, b) => b.seq - a.seq);
    for (const q of sorted) {
      const tr = document.createElement("tr");
      const ts = fmtTime(q.receivedAtMs);
      tr.innerHTML = `<td>${q.seq}</td><td>${q.symbol}</td><td>$${Number(q.price).toFixed(2)}</td><td>${ts}</td>`;
      el.cacheTableBody.appendChild(tr);
    }
    if (sorted.length > 0 && el.kpiLatest.textContent === "—") {
      const top = sorted[0];
      el.kpiLatest.textContent = `${top.symbol} $${Number(top.price).toFixed(2)} (seq=${top.seq})`;
    }
  }

  function renderStatus(status) {
    if (!status) return;
    el.kpiBridgeStatus.textContent = status.status;
    el.bridgeBadge.textContent = `Bridge: ${status.status}`;
    el.kpiTicker.textContent = status.ticker;
    el.kpiCachedCount.textContent = String(status.cachedEventCount);
    el.kpiUpstream.textContent = status.upstreamUrl || "not set";
    el.statusJson.textContent = JSON.stringify(status, null, 2);
  }

  function applyState(snap) {
    const ok = Boolean(snap.connected);
    el.connBadge.className = `status-pill status-${ok ? "connected" : "disconnected"}`;
    el.connText.textContent = ok ? "Connected" : "Disconnected";
    el.connectBridgeBtn.disabled = !ok;
    el.refreshCacheBtn.disabled = !ok;
    if (snap.bridgeStatus) renderStatus(snap.bridgeStatus);
    if (snap.cachedQuotes) renderCacheTable(snap.cachedQuotes);
  }

  async function apiPost(path, payload = {}) {
    const resp = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(data.error || `HTTP ${resp.status}`);
    return data;
  }

  async function loadInitialState() {
    const resp = await fetch("/api/state");
    if (!resp.ok) return;
    const snap = await resp.json();
    applyState(snap);
    el.quoteFeed.innerHTML = "";
    for (const q of [...(snap.liveQuotes || [])].reverse()) {
      prependQuote(q);
    }
  }

  function startSse() {
    const es = new EventSource("/events");
    es.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "state" && msg.snapshot) {
          applyState(msg.snapshot);
        } else if (msg.type === "quote" && msg.quote) {
          prependQuote(msg.quote);
        }
      } catch (_) {}
    };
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
      const res = await apiPost("/api/upstream/publish", { symbol, price });
      el.publishResult.classList.remove("muted");
      el.publishResult.textContent = `HTTP ${res.status} from upstream Tokio MarketFeedHub -> ${res.body}`;
    } catch (err) {
      el.publishResult.textContent = `Upstream publish failed: ${err.message || err}`;
    } finally {
      el.publishBtn.disabled = false;
    }
  });

  el.connectBridgeBtn.addEventListener("click", async () => {
    const ticker = (el.tickerInput.value.trim() || "DXN").toUpperCase();
    el.pubSymbolInput.value = ticker;
    try {
      const res = await apiPost("/api/bridge/connect", { ticker });
      renderStatus(res.bridgeStatus);
      renderCacheTable(res.cachedQuotes);
    } catch (err) {
      el.statusJson.textContent = `ConnectUpstream failed: ${err.message || err}`;
    }
  });

  el.refreshCacheBtn.addEventListener("click", async () => {
    const res = await apiPost("/api/bridge/refresh");
    renderStatus(res.bridgeStatus);
    renderCacheTable(res.cachedQuotes);
  });

  el.clearFeedBtn.addEventListener("click", () => { el.quoteFeed.innerHTML = ""; });

  startSse();
  loadInitialState();
})();
