use std::{
    collections::HashMap,
    convert::Infallible,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, PoisonError,
    },
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{get, post},
    Json, Router,
};
use dxn_signalr_client::{CallbackHandler, SignalRClient};
use futures::{
    stream::{self, Stream},
    StreamExt,
};
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{broadcast, oneshot, Mutex as AsyncMutex, Notify},
    task::JoinHandle,
};

const FEATURED_SYMBOLS: [&str; 4] = ["AAPL", "MSFT", "NVDA", "BTC"];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StockQuote {
    symbol: String,
    price: f64,
    sequence: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TickerStats {
    broadcast_ticks: u64,
    started_streams: u64,
    canceled_streams: u64,
    json_frame_bytes: usize,
    messagepack_frame_bytes: usize,
    cached_protocols: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct SymbolHistory {
    open: f64,
    last: f64,
    sequence: u64,
    history: Vec<f64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    Tick {
        quote: StockQuote,
    },
    StreamItem {
        quote: StockQuote,
    },
    StreamStatus {
        active: bool,
        status: String,
        symbol: Option<String>,
        message: Option<String>,
    },
    Stats {
        stats: TickerStats,
    },
    Protocol {
        protocol: String,
        connected: bool,
    },
    Log {
        text: String,
        level: String,
    },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    server_url: String,
    protocol: String,
    quotes: HashMap<String, SymbolHistory>,
    stats: Option<TickerStats>,
    stream_active: bool,
    stream_symbol: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SwitchProtocolRequest {
    protocol: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartStreamRequest {
    symbol: String,
    max_items: Option<u32>,
    interval_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShockRequest {
    symbol: String,
    delta_percent: f64,
}

struct ActiveStream {
    symbol: String,
    cancel_tx: Option<oneshot::Sender<()>>,
    handle: JoinHandle<()>,
}

struct ActiveConnection {
    client: SignalRClient,
    unregister_tick: Box<dyn FnOnce() + Send + Sync>,
}

struct SharedState {
    connected: bool,
    protocol: String,
    quotes: HashMap<String, SymbolHistory>,
    stats: Option<TickerStats>,
    stream_active: bool,
    stream_symbol: Option<String>,
}

#[derive(Clone)]
struct AppState {
    server_url: String,
    secure: bool,
    host: String,
    port: u16,
    conn: Arc<AsyncMutex<Option<ActiveConnection>>>,
    stream_slot: Arc<AsyncMutex<Option<ActiveStream>>>,
    shared: Arc<Mutex<SharedState>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    fn record_quote(&self, quote: &StockQuote) {
        let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard
            .quotes
            .entry(quote.symbol.clone())
            .or_insert_with(|| SymbolHistory {
                open: quote.price,
                last: quote.price,
                sequence: quote.sequence,
                history: Vec::new(),
            });
        entry.last = quote.price;
        entry.sequence = quote.sequence;
        entry.history.push(quote.price);
        if entry.history.len() > 32 {
            let excess = entry.history.len() - 32;
            entry.history.drain(0..excess);
        }
    }

    fn emit_log(&self, text: impl Into<String>, level: &str) {
        let _ = self.events_tx.send(UiEvent::Log {
            text: text.into(),
            level: level.to_string(),
        });
    }

    async fn stop_active_stream(&self, emit_cancel_notice: bool) {
        let existing = {
            let mut slot = self.stream_slot.lock().await;
            slot.take()
        };
        if let Some(mut active) = existing {
            let sym = active.symbol.clone();
            if let Some(tx) = active.cancel_tx.take() {
                let _ = tx.send(());
            }
            let _ = tokio::time::timeout(Duration::from_millis(500), active.handle).await;
            {
                let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
                guard.stream_active = false;
                guard.stream_symbol = None;
            }
            if emit_cancel_notice {
                let _ = self.events_tx.send(UiEvent::StreamStatus {
                    active: false,
                    status: "Canceled".to_string(),
                    symbol: Some(sym.clone()),
                    message: Some(format!(
                        "Dropped Rust ManualStream for {sym} -> sent CancelInvocation to server."
                    )),
                });
            }
        }
    }

    async fn connect_protocol(&self, protocol: &str) -> Result<(), String> {
        let proto = if protocol.eq_ignore_ascii_case("messagepack") {
            "messagepack"
        } else {
            "json"
        };
        self.stop_active_stream(false).await;

        let previous = {
            let mut lock = self.conn.lock().await;
            lock.take()
        };
        if let Some(prev) = previous {
            (prev.unregister_tick)();
            prev.client.stop().await;
        }

        let secure = self.secure;
        let port = self.port;
        let use_msgpack = proto == "messagepack";
        let mut client = SignalRClient::connect_with(&self.host, "hubs/ticker", move |c| {
            if secure {
                c.secure();
            } else {
                c.unsecure();
            }
            c.with_port(i32::from(port));
            if use_msgpack {
                c.with_messagepack_protocol();
            }
        })
        .await
        .map_err(|e| e.to_string())?;

        let st = self.clone();
        let tick_reg = client.register_typed("MarketTick", move |_ctx, (quote,): (StockQuote,)| {
            st.record_quote(&quote);
            let _ = st.events_tx.send(UiEvent::Tick { quote });
        });

        for symbol in FEATURED_SYMBOLS {
            if let Ok(quote) = client
                .invoke_with_args::<StockQuote, _>("GetQuote".to_string(), |args| {
                    args.argument(symbol);
                })
                .await
            {
                self.record_quote(&quote);
            }
        }
        let stats = client
            .invoke::<TickerStats>("GetStats".to_string())
            .await
            .ok();

        {
            let mut lock = self.conn.lock().await;
            *lock = Some(ActiveConnection {
                client,
                unregister_tick: Box::new(move || tick_reg.unregister()),
            });
        }
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.connected = true;
            guard.protocol = proto.to_string();
            if let Some(ref s) = stats {
                guard.stats = Some(s.clone());
            }
        }

        let _ = self.events_tx.send(UiEvent::Protocol {
            protocol: proto.to_string(),
            connected: true,
        });
        if let Some(s) = stats {
            let _ = self.events_tx.send(UiEvent::Stats { stats: s });
        }
        self.emit_log(
            format!(
                "Rust dxn-signalr-client connected to {}/hubs/ticker using {} protocol.",
                self.server_url,
                proto.to_uppercase()
            ),
            "up",
        );
        Ok(())
    }

    async fn fetch_stats(&self) -> Result<TickerStats, String> {
        let mut lock = self.conn.lock().await;
        let active = lock
            .as_mut()
            .ok_or_else(|| "client not connected".to_string())?;
        let stats: TickerStats = active
            .client
            .invoke("GetStats".to_string())
            .await
            .map_err(|e| e.to_string())?;
        drop(lock);
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.stats = Some(stats.clone());
        }
        let _ = self.events_tx.send(UiEvent::Stats {
            stats: stats.clone(),
        });
        Ok(stats)
    }

    fn snapshot(&self) -> StateSnapshot {
        let guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
        StateSnapshot {
            connected: guard.connected,
            server_url: self.server_url.clone(),
            protocol: guard.protocol.clone(),
            quotes: guard.quotes.clone(),
            stats: guard.stats.clone(),
            stream_active: guard.stream_active,
            stream_symbol: guard.stream_symbol.clone(),
        }
    }
}

fn client_port() -> u16 {
    for key in ["CLIENT_PORT", "PORT"] {
        if let Ok(raw) = std::env::var(key) {
            if let Ok(port) = raw.trim().parse::<u16>() {
                return port;
            }
        }
    }
    0
}

fn web_root() -> PathBuf {
    std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"))
}

async fn serve_file(path: PathBuf, content_type: &'static str) -> Response {
    match tokio::task::spawn_blocking(move || std::fs::read(&path)).await {
        Ok(Ok(bytes)) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, content_type),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        _ => (StatusCode::NOT_FOUND, "asset not found").into_response(),
    }
}

fn parse_endpoint(raw: &str) -> Result<(bool, String, u16), Box<dyn std::error::Error>> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(format!("SIGNALR_URL must start with http:// or https://, got '{raw}'").into());
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port_str) = authority
        .rsplit_once(':')
        .ok_or_else(|| format!("SIGNALR_URL must include an explicit port, got '{raw}'"))?;
    let port: u16 = port_str.parse()?;
    Ok((secure, host.to_string(), port))
}

async fn wait_for_count(
    counter: &Arc<AtomicUsize>,
    notify: &Arc<Notify>,
    min_count: usize,
) -> Result<usize, Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let cur = counter.load(Ordering::SeqCst);
        if cur >= min_count {
            return Ok(cur);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out waiting for {min_count} ticks (got {cur})").into());
        }
        let _ = tokio::time::timeout(Duration::from_millis(100), notify.notified()).await;
    }
}

async fn api_state(State(state): State<AppState>) -> Json<StateSnapshot> {
    let _ = state.fetch_stats().await;
    Json(state.snapshot())
}

async fn api_events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(event) => {
                    if let Ok(json) = serde_json::to_string(&event) {
                        return Some((Ok(Event::default().data(json)), rx));
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn api_stats(State(state): State<AppState>) -> Response {
    match state.fetch_stats().await {
        Ok(stats) => Json(stats).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn api_switch_protocol(
    State(state): State<AppState>,
    Json(req): Json<SwitchProtocolRequest>,
) -> Response {
    match state.connect_protocol(&req.protocol).await {
        Ok(()) => Json(state.snapshot()).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn api_start_stream(
    State(state): State<AppState>,
    Json(req): Json<StartStreamRequest>,
) -> Response {
    let symbol = req.symbol.trim().to_ascii_uppercase();
    if symbol.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "symbol cannot be empty" })),
        )
            .into_response();
    }
    let max_items = req.max_items.unwrap_or(500).clamp(1, 2_000);
    let interval_ms = req.interval_ms.unwrap_or(250).clamp(25, 2_000);

    state.stop_active_stream(false).await;

    let mut client_clone = {
        let lock = state.conn.lock().await;
        match lock.as_ref() {
            Some(active) => active.client.clone(),
            None => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": "client not connected" })),
                )
                    .into_response();
            }
        }
    };

    let sym_arg = symbol.clone();
    let mut quote_stream = client_clone
        .enumerate_with_args::<StockQuote, _>("StreamQuotes".to_string(), move |args| {
            args.argument(&sym_arg)
                .argument(max_items)
                .argument(interval_ms);
        })
        .await;

    let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
    let st = state.clone();
    let sym_task = symbol.clone();
    let handle = tokio::spawn(async move {
        let mut completed_normally = false;
        loop {
            tokio::select! {
                _ = &mut cancel_rx => {
                    drop(quote_stream);
                    break;
                }
                maybe_quote = quote_stream.next() => {
                    match maybe_quote {
                        Some(quote) => {
                            st.record_quote(&quote);
                            let _ = st.events_tx.send(UiEvent::StreamItem { quote });
                        }
                        None => {
                            completed_normally = true;
                            break;
                        }
                    }
                }
            }
        }
        if completed_normally {
            {
                let mut guard = st.shared.lock().unwrap_or_else(PoisonError::into_inner);
                guard.stream_active = false;
                guard.stream_symbol = None;
            }
            let _ = st.events_tx.send(UiEvent::StreamStatus {
                active: false,
                status: "Completed".to_string(),
                symbol: Some(sym_task.clone()),
                message: Some(format!("StreamQuotes(\"{sym_task}\") completed normally.")),
            });
            let _ = st.fetch_stats().await;
        }
    });

    {
        let mut slot = state.stream_slot.lock().await;
        *slot = Some(ActiveStream {
            symbol: symbol.clone(),
            cancel_tx: Some(cancel_tx),
            handle,
        });
    }
    {
        let mut guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
        guard.stream_active = true;
        guard.stream_symbol = Some(symbol.clone());
    }
    let _ = state.events_tx.send(UiEvent::StreamStatus {
        active: true,
        status: format!("Streaming {symbol}"),
        symbol: Some(symbol.clone()),
        message: Some(format!(
            "Rust dxn-signalr-client subscribed to StreamQuotes(\"{symbol}\", {max_items}, {interval_ms}ms)..."
        )),
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    let stats = state.fetch_stats().await.ok();
    Json(serde_json::json!({
        "streaming": true,
        "symbol": symbol,
        "stats": stats
    }))
    .into_response()
}

async fn api_cancel_stream(State(state): State<AppState>) -> Response {
    state.stop_active_stream(true).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    let stats = state.fetch_stats().await.ok();
    Json(serde_json::json!({
        "canceled": true,
        "stats": stats
    }))
    .into_response()
}

async fn api_shock(State(state): State<AppState>, Json(req): Json<ShockRequest>) -> Response {
    let symbol = req.symbol.trim().to_ascii_uppercase();
    let delta = req.delta_percent;
    let mut lock = state.conn.lock().await;
    let Some(active) = lock.as_mut() else {
        return (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": "client not connected" })),
        )
            .into_response();
    };
    let result = active
        .client
        .invoke_with_args::<StockQuote, _>("TriggerMarketShock".to_string(), |args| {
            args.argument(&symbol).argument(delta);
        })
        .await;
    drop(lock);

    match result {
        Ok(quote) => {
            state.record_quote(&quote);
            state.emit_log(
                format!(
                    "Rust TriggerMarketShock({}, {:+.2}%) -> {:.2} (seq={})",
                    quote.symbol, delta, quote.price, quote.sequence
                ),
                if delta >= 0.0 { "up" } else { "down" },
            );
            let stats = state.fetch_stats().await.ok();
            Json(serde_json::json!({ "quote": quote, "stats": stats })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let endpoint = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or set SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&endpoint)?;
    log::info!("connecting simultaneous JSON and MessagePack clients to {endpoint}/hubs/ticker");

    // Client 1: JSON hub protocol
    let mut json_client = SignalRClient::connect_with(&host, "hubs/ticker", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })
    .await?;

    // Client 2: MessagePack hub protocol
    let mut msgpack_client = SignalRClient::connect_with(&host, "hubs/ticker", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
        c.with_messagepack_protocol();
    })
    .await?;

    let json_ticks = Arc::new(AtomicUsize::new(0));
    let json_notify = Arc::new(Notify::new());
    let mp_ticks = Arc::new(AtomicUsize::new(0));
    let mp_notify = Arc::new(Notify::new());

    let jt = json_ticks.clone();
    let jn = json_notify.clone();
    let json_reg =
        json_client.register_typed("MarketTick", move |_ctx, (quote,): (StockQuote,)| {
            let n = jt.fetch_add(1, Ordering::SeqCst) + 1;
            if n <= 3 {
                log::info!(
                    "[json] MarketTick #{n}: {} @ {:.2} (seq={})",
                    quote.symbol,
                    quote.price,
                    quote.sequence
                );
            }
            jn.notify_waiters();
        });

    let mt = mp_ticks.clone();
    let mn = mp_notify.clone();
    let mp_reg =
        msgpack_client.register_typed("MarketTick", move |_ctx, (quote,): (StockQuote,)| {
            let n = mt.fetch_add(1, Ordering::SeqCst) + 1;
            if n <= 3 {
                log::info!(
                    "[messagepack] MarketTick #{n}: {} @ {:.2} (seq={})",
                    quote.symbol,
                    quote.price,
                    quote.sequence
                );
            }
            mn.notify_waiters();
        });

    // 1. Verify unary HubBuilder invocation over both JSON and MessagePack.
    let q_json: StockQuote = json_client
        .invoke_with_args("GetQuote".to_string(), |args| {
            args.argument("AAPL");
        })
        .await?;
    let q_mp: StockQuote = msgpack_client
        .invoke_with_args("GetQuote".to_string(), |args| {
            args.argument("NVDA");
        })
        .await?;
    log::info!(
        "unary quotes: {}={:.2} (json), {}={:.2} (messagepack)",
        q_json.symbol,
        q_json.price,
        q_mp.symbol,
        q_mp.price
    );

    // 2. Verify out-of-band HubContext broadcasts reach both JSON and MessagePack clients.
    let j_count = wait_for_count(&json_ticks, &json_notify, 3).await?;
    let m_count = wait_for_count(&mp_ticks, &mp_notify, 3).await?;
    log::info!("received out-of-band HubContext broadcasts: json={j_count}, messagepack={m_count}");

    // 3. Server-to-client ServerStream + early CancelInvocation via drop(stream).
    let mut stream = msgpack_client
        .enumerate_with_args::<StockQuote, _>("StreamQuotes".to_string(), |args| {
            args.argument("AAPL").argument(500u32);
        })
        .await;
    let mut received_stream_items = Vec::new();
    while let Some(item) = stream.next().await {
        log::info!(
            "[stream] {} @ {:.2} (seq={})",
            item.symbol,
            item.price,
            item.sequence
        );
        received_stream_items.push(item);
        if received_stream_items.len() == 4 {
            break;
        }
    }
    assert_eq!(received_stream_items.len(), 4);
    drop(stream);

    let mut canceled_observed = false;
    for _ in 0..20 {
        let stats: TickerStats = json_client.invoke("GetStats".to_string()).await?;
        if stats.canceled_streams >= 1 {
            log::info!(
                "server stats: broadcast_ticks={}, started_streams={}, canceled_streams={}, \
                 json_frame={}B, messagepack_frame={}B, cached_protocols={}",
                stats.broadcast_ticks,
                stats.started_streams,
                stats.canceled_streams,
                stats.json_frame_bytes,
                stats.messagepack_frame_bytes,
                stats.cached_protocols
            );
            assert_eq!(stats.cached_protocols, 2);
            assert!(stats.messagepack_frame_bytes < stats.json_frame_bytes);
            canceled_observed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        canceled_observed,
        "expected server to observe CancelInvocation on StreamQuotes"
    );

    log::info!("02-builder-stock-ticker live verification PASSED!");

    json_reg.unregister();
    json_client.stop().await;

    if once_mode {
        mp_reg.unregister();
        msgpack_client.stop().await;
        return Ok(());
    }

    // Keep msgpack_client connected as a live background MessagePack subscriber so
    // SerializedHubMessage deduplication stays active even when the interactive UI uses JSON.
    let (events_tx, _) = broadcast::channel::<UiEvent>(256);
    let app_state = AppState {
        server_url: endpoint.clone(),
        secure,
        host: host.clone(),
        port,
        conn: Arc::new(AsyncMutex::new(None)),
        stream_slot: Arc::new(AsyncMutex::new(None)),
        shared: Arc::new(Mutex::new(SharedState {
            connected: false,
            protocol: "json".to_string(),
            quotes: HashMap::new(),
            stats: None,
            stream_active: false,
            stream_symbol: None,
        })),
        events_tx,
    };

    app_state
        .connect_protocol("json")
        .await
        .map_err(|e| format!("failed to connect interactive ticker client: {e}"))?;

    // Periodic stats broadcast to keep dashboard counters live without browser polling.
    let stats_state = app_state.clone();
    let stats_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        interval.tick().await;
        loop {
            interval.tick().await;
            let _ = stats_state.fetch_stats().await;
        }
    });

    let root = web_root();
    let idx_path = root.join("index.html");
    let app_js_path = root.join("app.js");
    let css_path = root.join("style.css");

    let router = Router::new()
        .route("/health", get(|| async { (StatusCode::OK, "ok") }))
        .route(
            "/",
            get(move || serve_file(idx_path.clone(), "text/html; charset=utf-8")),
        )
        .route(
            "/app.js",
            get(move || serve_file(app_js_path.clone(), "application/javascript; charset=utf-8")),
        )
        .route(
            "/style.css",
            get(move || serve_file(css_path.clone(), "text/css; charset=utf-8")),
        )
        .route("/api/state", get(api_state))
        .route("/events", get(api_events))
        .route("/api/stats", get(api_stats))
        .route("/api/protocol", post(api_switch_protocol))
        .route("/api/stream/start", post(api_start_stream))
        .route("/api/stream/cancel", post(api_cancel_stream))
        .route("/api/shock", post(api_shock))
        .with_state(app_state.clone());

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!(
        "builder-stock-ticker-client UI listening on http://{local_addr} (connected via Rust dxn-signalr-client to {endpoint}/hubs/ticker)"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, disconnecting ticker clients...");
        })
        .await?;

    stats_task.abort();
    app_state.stop_active_stream(false).await;
    if let Some(active) = app_state.conn.lock().await.take() {
        (active.unregister_tick)();
        active.client.stop().await;
    }
    mp_reg.unregister();
    msgpack_client.stop().await;
    Ok(())
}
