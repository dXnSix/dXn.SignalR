use std::{
    collections::HashMap,
    future::Future,
    net::SocketAddr,
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, PoisonError,
    },
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_server::{
    protocol::BoxFuture, Clock, ConnectionHandler, ConnectionMachine, ConnectionSnapshot,
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, EncodedArg, HubBuilder,
    HubConnectionContext, HubContext, HubDescriptor, HubDispatcher, HubLifetimeManager, HubOptions,
    HubProtocolResolver, JsonHubProtocol, MessagePackHubProtocol, SerializedHubMessage,
    ServerAction, ServerError, ServerHubMessage, ServerStream, ServiceProvider, SystemClock,
    TransportConnectionContext, UserIdProvider,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use futures_core::Stream;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StockQuote {
    symbol: String,
    price: f64,
    sequence: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct TickerStats {
    broadcast_ticks: u64,
    started_streams: u64,
    canceled_streams: u64,
    json_frame_bytes: usize,
    messagepack_frame_bytes: usize,
    cached_protocols: usize,
}

#[derive(Clone)]
struct MarketState {
    prices: Arc<Mutex<HashMap<String, f64>>>,
    sequence: Arc<AtomicU64>,
    broadcast_ticks: Arc<AtomicU64>,
    started_streams: Arc<AtomicU64>,
    canceled_streams: Arc<AtomicU64>,
}

impl MarketState {
    fn new() -> Self {
        let mut initial = HashMap::new();
        initial.insert("AAPL".to_string(), 228.40);
        initial.insert("MSFT".to_string(), 442.15);
        initial.insert("NVDA".to_string(), 138.90);
        initial.insert("BTC".to_string(), 94_250.00);
        initial.insert("DXN".to_string(), 142.50);
        initial.insert("RUST".to_string(), 98.25);
        initial.insert("SIGR".to_string(), 64.10);
        Self {
            prices: Arc::new(Mutex::new(initial)),
            sequence: Arc::new(AtomicU64::new(0)),
            broadcast_ticks: Arc::new(AtomicU64::new(0)),
            started_streams: Arc::new(AtomicU64::new(0)),
            canceled_streams: Arc::new(AtomicU64::new(0)),
        }
    }

    fn next_quote(&self, symbol: &str) -> StockQuote {
        let upper = symbol.to_ascii_uppercase();
        let seq = self.sequence.fetch_add(1, Ordering::SeqCst) + 1;
        let mut guard = self.prices.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard.entry(upper.clone()).or_insert(100.0);
        // Deterministic lively movement proportional to asset price.
        let hash = seq.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let bucket = ((hash >> 33) % 11) as i64 - 5; // -5..=+5
        let pct_step = (bucket as f64) * 0.0009;
        let updated = (*entry * (1.0 + pct_step)).max(1.0);
        *entry = (updated * 100.0).round() / 100.0;
        StockQuote {
            symbol: upper,
            price: *entry,
            sequence: seq,
        }
    }

    fn apply_shock(&self, symbol: &str, delta_percent: f64) -> StockQuote {
        let upper = symbol.to_ascii_uppercase();
        let clamped = delta_percent.clamp(-50.0, 50.0);
        let seq = self.sequence.fetch_add(1, Ordering::SeqCst) + 1;
        let mut guard = self.prices.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard.entry(upper.clone()).or_insert(100.0);
        let updated = (*entry * (1.0 + clamped / 100.0)).max(1.0);
        *entry = (updated * 100.0).round() / 100.0;
        StockQuote {
            symbol: upper,
            price: *entry,
            sequence: seq,
        }
    }

    fn current_quote(&self, symbol: &str) -> StockQuote {
        let upper = symbol.to_ascii_uppercase();
        let guard = self.prices.lock().unwrap_or_else(PoisonError::into_inner);
        let price = guard.get(&upper).copied().unwrap_or(100.0);
        StockQuote {
            symbol: upper,
            price,
            sequence: self.sequence.load(Ordering::SeqCst),
        }
    }
}

/// Custom `ServerStream` that tracks server-side cleanup when a client sends `CancelInvocation`.
struct LiveQuoteStream {
    symbol: String,
    state: MarketState,
    interval: Duration,
    sleep: Pin<Box<tokio::time::Sleep>>,
    remaining: u32,
    completed_normally: bool,
}

impl LiveQuoteStream {
    fn new(symbol: String, state: MarketState, max_items: u32, interval: Duration) -> Self {
        state.started_streams.fetch_add(1, Ordering::SeqCst);
        Self {
            symbol,
            state,
            interval,
            sleep: Box::pin(tokio::time::sleep(Duration::from_millis(10))),
            remaining: max_items,
            completed_normally: false,
        }
    }
}

impl Stream for LiveQuoteStream {
    type Item = Result<EncodedArg, ServerError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.remaining == 0 {
            self.completed_normally = true;
            return Poll::Ready(None);
        }
        match self.sleep.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(()) => {
                self.remaining -= 1;
                let next_deadline = tokio::time::Instant::now() + self.interval;
                self.sleep.as_mut().reset(next_deadline);
                let quote = self.state.next_quote(&self.symbol);
                Poll::Ready(Some(EncodedArg::from_serialize(&quote)))
            }
        }
    }
}

impl Drop for LiveQuoteStream {
    fn drop(&mut self) {
        if !self.completed_normally {
            let total = self.state.canceled_streams.fetch_add(1, Ordering::SeqCst) + 1;
            log::info!(
                "StreamQuotes({}) canceled by client (CancelInvocation); total canceled={total}",
                self.symbol
            );
        }
    }
}

/// Builds the `TickerHub` descriptor without any procedural macros using `HubBuilder`.
fn build_ticker_hub(
    state: MarketState,
    hub_context: HubContext<DynamicHub>,
) -> Result<HubDescriptor, ServerError> {
    let quote_state = state.clone();
    let stats_state = state.clone();
    let shock_state = state.clone();
    let shock_ctx = hub_context;
    let stream_state = state;

    Ok(HubBuilder::new("TickerHub")
        .method("GetQuote", move |_ctx, args, _streams| {
            let st = quote_state.clone();
            Box::pin(async move {
                let symbol: String = args
                    .first()
                    .ok_or_else(|| ServerError::InvalidArguments("missing symbol".into()))?
                    .decode()?;
                let quote = st.current_quote(&symbol);
                Ok(Some(EncodedArg::from_serialize(&quote)?))
            })
        })?
        .method("TriggerMarketShock", move |_ctx, args, _streams| {
            let st = shock_state.clone();
            let ctx = shock_ctx.clone();
            Box::pin(async move {
                let symbol: String = args
                    .first()
                    .ok_or_else(|| ServerError::InvalidArguments("missing symbol".into()))?
                    .decode()?;
                let delta_percent: f64 = args
                    .get(1)
                    .map(EncodedArg::decode)
                    .transpose()?
                    .unwrap_or(5.0);
                let quote = st.apply_shock(&symbol, delta_percent);
                st.broadcast_ticks.fetch_add(1, Ordering::SeqCst);
                log::info!(
                    "TriggerMarketShock({}, {:+.2}%) => {:.2} (seq={})",
                    quote.symbol,
                    delta_percent,
                    quote.price,
                    quote.sequence
                );
                let arg = EncodedArg::from_serialize(&quote)?;
                let _ = ctx.clients().all().send_core("MarketTick", &[arg]).await;
                Ok(Some(EncodedArg::from_serialize(&quote)?))
            })
        })?
        .method("GetStats", move |_ctx, _args, _streams| {
            let st = stats_state.clone();
            Box::pin(async move {
                // Demonstrate `SerializedHubMessage` protocol-level broadcast deduplication:
                // one `ServerHubMessage` serialized lazily once for JSON and once for MessagePack.
                let sample = st.current_quote("DXN");
                let msg = ServerHubMessage::Invocation {
                    invocation_id: None,
                    target: "MarketTick".to_string(),
                    arguments: vec![EncodedArg::from_serialize(&sample)?],
                };
                let serialized = SerializedHubMessage::from_message(msg);
                let json_proto = JsonHubProtocol::new();
                let msgpack_proto = MessagePackHubProtocol::new();
                let json_bytes = serialized.get_serialized_message(&json_proto)?;
                let msgpack_bytes = serialized.get_serialized_message(&msgpack_proto)?;
                // Second lookup hits the cache without re-serializing:
                let _cached_json = serialized.get_serialized_message(&json_proto)?;

                let stats = TickerStats {
                    broadcast_ticks: st.broadcast_ticks.load(Ordering::SeqCst),
                    started_streams: st.started_streams.load(Ordering::SeqCst),
                    canceled_streams: st.canceled_streams.load(Ordering::SeqCst),
                    json_frame_bytes: json_bytes.len(),
                    messagepack_frame_bytes: msgpack_bytes.len(),
                    cached_protocols: serialized.get_all_serializations().len(),
                };
                Ok(Some(EncodedArg::from_serialize(&stats)?))
            })
        })?
        .stream_method("StreamQuotes", move |_ctx, args, _streams| {
            let st = stream_state.clone();
            Box::pin(async move {
                let symbol: String = args
                    .first()
                    .map(EncodedArg::decode)
                    .transpose()?
                    .unwrap_or_else(|| "AAPL".to_string());
                let max_items: u32 = args
                    .get(1)
                    .map(EncodedArg::decode)
                    .transpose()?
                    .unwrap_or(500);
                let interval_ms: u64 = args
                    .get(2)
                    .map(EncodedArg::decode)
                    .transpose()?
                    .unwrap_or(50)
                    .clamp(25, 2_000);
                log::info!(
                    "starting StreamQuotes({symbol}, max_items={max_items}, interval_ms={interval_ms})"
                );
                let stream: ServerStream = Box::pin(LiveQuoteStream::new(
                    symbol,
                    st,
                    max_items,
                    Duration::from_millis(interval_ms),
                ));
                Ok(stream)
            })
        })?
        .build())
}

/// Tokio `ConnectionHandler` that spawns `StartServerStream` via `dispatch_action_owned` so
/// incoming `CancelInvocation` frames cancel active streams immediately without blocking.
struct StreamingHubHandler {
    dispatcher: Arc<dyn HubDispatcher>,
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    protocol_resolver: Arc<dyn HubProtocolResolver>,
    user_id_provider: Arc<dyn UserIdProvider>,
    options: HubOptions,
}

impl ConnectionHandler for StreamingHubHandler {
    fn on_connected<'a>(
        &'a self,
        mut connection: TransportConnectionContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let clock = SystemClock;
            let hub_conn = Arc::new(
                HubConnectionContext::new(
                    connection.connection_id.clone(),
                    connection.sink.clone(),
                    self.options.to_connection_options(),
                )
                .with_features(connection.features.clone()),
            );
            hub_conn.set_user(connection.user.clone());
            hub_conn.set_user_identifier(self.user_id_provider.get_user_id(&hub_conn));

            let abort_target = hub_conn.clone();
            connection
                .connection_aborted
                .register(move || abort_target.abort());

            let mut machine = ConnectionMachine::new(
                ConnectionSnapshot::new(connection.connection_id, clock.now_epoch_ms()),
                self.options.clone(),
            );
            let mut lifetime_connected = false;
            let mut hub_connected = false;

            while !connection.connection_aborted.is_cancelled()
                && !hub_conn.connection_aborted().is_cancelled()
            {
                let Some(frame) = connection.inbound.next().await else {
                    break;
                };
                let was_handshaked = machine.snapshot().handshake_completed;
                let actions = machine.step_frame(frame, clock.now_epoch_ms())?;

                if !was_handshaked && machine.snapshot().handshake_completed {
                    if let Some(kind) = machine.snapshot().protocol {
                        let proto = self
                            .protocol_resolver
                            .get_protocol(
                                Some(kind.protocol_name()),
                                self.options.supported_protocols.as_deref(),
                            )?
                            .ok_or_else(|| {
                                ServerError::UnsupportedProtocol(kind.protocol_name().to_string())
                            })?;
                        log::info!(
                            "connection '{}' negotiated hub protocol '{}'",
                            hub_conn.connection_id(),
                            proto.name()
                        );
                        hub_conn.set_protocol(proto);
                    }
                }

                let mut should_break = false;
                for action in actions {
                    let is_post_handshake = matches!(action, ServerAction::PersistSnapshot)
                        && !lifetime_connected
                        && machine.snapshot().handshake_completed;

                    match action {
                        ServerAction::CloseConnection {
                            send_close_frame, ..
                        } => {
                            if let Some(frame) = send_close_frame {
                                let _ = hub_conn.sink().send_frame(frame).await;
                            }
                            should_break = true;
                            break;
                        }
                        ServerAction::StartServerStream { .. } => {
                            let fut = self
                                .dispatcher
                                .clone()
                                .dispatch_action_owned(hub_conn.clone(), action);
                            tokio::spawn(async move {
                                let _ = fut.await;
                            });
                        }
                        other => {
                            let _ = self
                                .dispatcher
                                .dispatch_action(hub_conn.clone(), other)
                                .await;
                        }
                    }

                    if is_post_handshake {
                        lifetime_connected = true;
                        self.lifetime_manager.on_connected(hub_conn.clone()).await?;
                        hub_connected = true;
                        self.dispatcher.on_connected(hub_conn.clone()).await?;
                    }
                }
                if should_break {
                    break;
                }
            }

            if hub_connected {
                let _ = self
                    .dispatcher
                    .on_disconnected(hub_conn.clone(), None)
                    .await;
            }
            if lifetime_connected {
                let _ = self
                    .lifetime_manager
                    .on_disconnected(hub_conn.clone())
                    .await;
            }
            Ok(())
        })
    }
}

#[derive(Clone)]
struct WebAssets {
    web_root: PathBuf,
    vendor_dir: PathBuf,
}

impl WebAssets {
    fn from_env() -> Self {
        let web_root = std::env::var("WEB_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("web"));
        let vendor_dir = std::env::var("SIGNALR_VENDOR_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("../../../tools-node/node_modules"));
        Self {
            web_root,
            vendor_dir,
        }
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
}

fn env_port() -> u16 {
    for key in ["PORT", "ASPNETCORE_HTTP_PORTS"] {
        if let Ok(raw) = std::env::var(key) {
            if let Ok(port) = raw.trim().parse::<u16>() {
                return port;
            }
        }
    }
    0
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let state = MarketState::new();
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub_context = HubContext::<DynamicHub>::new(lifetime.clone());
    let descriptor = Arc::new(build_ticker_hub(state.clone(), hub_context.clone())?);
    let services = Arc::new(ServiceProvider::new());
    let hub_options = HubOptions::new();

    let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        Arc::new(DefaultHubActivator::new(|| DynamicHub)),
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));

    // Out-of-band `HubContext` background price publisher.
    // `DefaultHubLifetimeManager` uses `SerializedHubMessage` internally so each broadcast is
    // encoded once per protocol (JSON + MessagePack) and shared across all matching recipients.
    let publisher_state = state.clone();
    tokio::spawn(async move {
        let symbols = ["AAPL", "MSFT", "NVDA", "BTC", "DXN", "RUST"];
        let mut idx = 0usize;
        let mut interval = tokio::time::interval(Duration::from_millis(200));
        loop {
            interval.tick().await;
            let symbol = symbols[idx % symbols.len()];
            idx = idx.wrapping_add(1);
            let quote = publisher_state.next_quote(symbol);
            publisher_state
                .broadcast_ticks
                .fetch_add(1, Ordering::SeqCst);
            if let Ok(arg) = EncodedArg::from_serialize(&quote) {
                let _ = hub_context
                    .clients()
                    .all()
                    .send_core("MarketTick", &[arg])
                    .await;
            }
        }
    });

    let handler = Arc::new(StreamingHubHandler {
        dispatcher: hub_dispatcher,
        lifetime_manager: lifetime,
        protocol_resolver: Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        user_id_provider: Arc::new(DefaultUserIdProvider),
        options: hub_options,
    });

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(SystemClock),
    ));
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager.clone()));

    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });

    let assets = WebAssets::from_env();
    let idx_path = assets.web_root.join("index.html");
    let app_js_path = assets.web_root.join("app.js");
    let css_path = assets.web_root.join("style.css");
    let signalr_js_path = assets
        .vendor_dir
        .join("@microsoft/signalr/dist/browser/signalr.min.js");
    let msgpack_js_path = assets
        .vendor_dir
        .join("@microsoft/signalr-protocol-msgpack/dist/browser/signalr-protocol-msgpack.min.js");

    let app = Router::new()
        .route(
            "/",
            get(move || WebAssets::serve_file(idx_path.clone(), "text/html; charset=utf-8")),
        )
        .route(
            "/app.js",
            get(move || {
                WebAssets::serve_file(app_js_path.clone(), "application/javascript; charset=utf-8")
            }),
        )
        .route(
            "/style.css",
            get(move || WebAssets::serve_file(css_path.clone(), "text/css; charset=utf-8")),
        )
        .route(
            "/vendor/signalr.min.js",
            get(move || {
                WebAssets::serve_file(
                    signalr_js_path.clone(),
                    "application/javascript; charset=utf-8",
                )
            }),
        )
        .route(
            "/vendor/signalr-protocol-msgpack.min.js",
            get(move || {
                WebAssets::serve_file(
                    msgpack_js_path.clone(),
                    "application/javascript; charset=utf-8",
                )
            }),
        )
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "example": "02-builder-stock-ticker",
                    "protocols": ["json", "messagepack"]
                }))
            }),
        )
        .map_connection_handler(
            "/hubs/ticker",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!(
        "builder-stock-ticker-server listening on http://{local_addr} (hub at /hubs/ticker)"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, draining connections...");
        })
        .await?;

    let _ = manager.close_connections().await;
    Ok(())
}
