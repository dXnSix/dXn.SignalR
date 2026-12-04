use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_macros::hub;
use dxn_signalr_protocol::BoxFuture;
use dxn_signalr_server::{
    CancellationToken, ClientStreamReceiver, Clock, ConnectionHandler, ConnectionMachine,
    ConnectionSnapshot, DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, Hub, HubCallerClients,
    HubCallerContext, HubConnectionContext, HubDispatcher, HubException, HubLifetimeManager,
    HubMethodContext, HubOptions, HubProtocolResolver, ServerAction, ServerError, ServerHubMessage,
    ServerStream, ServiceProvider, SingleClientProxyExt, SystemClock, TransportConnectionContext,
    UserIdProvider,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use futures_channel::mpsc;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PriceTick {
    pub symbol: String,
    pub sequence: u32,
    pub price: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SensorReading {
    pub sequence: u32,
    pub temperature_c: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadSummary {
    pub sensor_id: String,
    pub count: u32,
    pub min_c: f64,
    pub max_c: f64,
    pub average_c: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderProposal {
    pub order_id: String,
    pub symbol: String,
    pub quantity: u32,
    pub limit_price: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalDecision {
    pub order_id: String,
    pub approved: bool,
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HubActivity {
    pub kind: String,
    pub detail: String,
}

#[derive(Clone)]
struct StaticAssets {
    web_root: PathBuf,
    vendor_dir: PathBuf,
}

#[derive(Default)]
struct StreamState {
    canceled_streams: AtomicU32,
    rust_worker_conn_id: Mutex<Option<String>>,
}

impl StreamState {
    fn set_rust_worker(&self, conn_id: String) {
        *self.rust_worker_conn_id.lock().expect("worker lock") = Some(conn_id);
    }

    fn clear_if_worker(&self, conn_id: &str) {
        let mut guard = self.rust_worker_conn_id.lock().expect("worker lock");
        if guard.as_deref() == Some(conn_id) {
            *guard = None;
        }
    }

    fn rust_worker(&self) -> Option<String> {
        self.rust_worker_conn_id
            .lock()
            .expect("worker lock")
            .clone()
    }
}

pub struct StreamingHub {
    state: Arc<StreamState>,
}

impl StreamingHub {
    fn new(state: Arc<StreamState>) -> Self {
        Self { state }
    }
}

impl Hub for StreamingHub {
    fn on_disconnected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
        _error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.state.clear_if_worker(ctx.context.connection_id());
            Ok(())
        })
    }
}

fn stream_from_channel<F, Fut>(producer: F) -> ServerStream
where
    F: FnOnce(mpsc::Sender<Result<EncodedArg, ServerError>>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        producer(tx).await;
    });
    Box::pin(rx)
}

async fn emit_activity(clients: &Arc<dyn HubCallerClients>, kind: &str, detail: String) {
    let activity = HubActivity {
        kind: kind.to_string(),
        detail,
    };
    if let Ok(arg) = EncodedArg::from_serialize(&activity) {
        let _ = clients.all().send_core("HubActivity", &[arg]).await;
    }
}

#[hub]
impl StreamingHub {
    /// Server-to-client live price stream that honors early client cancellation.
    #[hub_method("StreamPrices")]
    pub fn stream_prices(
        &self,
        ctx: &HubCallerContext,
        symbol: String,
        max_ticks: u32,
    ) -> ServerStream {
        self.spawn_price_stream(ctx, symbol, max_ticks, 40)
    }

    /// Server-to-client price stream with configurable tick interval for interactive dashboards.
    #[hub_method("StreamLivePrices")]
    pub fn stream_live_prices(
        &self,
        ctx: &HubCallerContext,
        symbol: String,
        max_ticks: u32,
        interval_ms: u64,
    ) -> ServerStream {
        let clamped_ms = interval_ms.clamp(25, 2000);
        self.spawn_price_stream(ctx, symbol, max_ticks, clamped_ms)
    }

    #[hub_method("CanceledStreamCount")]
    pub fn canceled_stream_count(&self) -> u32 {
        self.state.canceled_streams.load(Ordering::SeqCst)
    }

    #[hub_method("RegisterRiskWorker")]
    pub async fn register_risk_worker(
        &self,
        ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
    ) -> Result<(), ServerError> {
        let conn_id = ctx.connection_id().to_string();
        self.state.set_rust_worker(conn_id.clone());
        log::info!("streaming-server: registered Rust ApproveOrder worker ({conn_id})");
        emit_activity(
            &clients,
            "worker",
            format!("Rust dxn-signalr-client risk worker online ({conn_id})"),
        )
        .await;
        Ok(())
    }

    #[hub_method("HasRustWorker")]
    pub fn has_rust_worker(&self) -> bool {
        self.state.rust_worker().is_some()
    }

    /// Client-to-server bounded upload stream returning aggregated statistics.
    #[hub_method("UploadReadings")]
    pub async fn upload_readings(
        &self,
        clients: Arc<dyn HubCallerClients>,
        sensor_id: String,
        readings: ClientStreamReceiver,
    ) -> Result<UploadSummary, ServerError> {
        let mut rx = readings.into_inner();
        let mut count = 0_u32;
        let mut min_c = f64::INFINITY;
        let mut max_c = f64::NEG_INFINITY;
        let mut sum_c = 0.0_f64;

        while let Some(item) = rx.next().await {
            let payload = item?;
            let reading: SensorReading = payload.decode().map_err(ServerError::Protocol)?;
            count += 1;
            min_c = min_c.min(reading.temperature_c);
            max_c = max_c.max(reading.temperature_c);
            sum_c += reading.temperature_c;
        }

        let summary = UploadSummary {
            sensor_id,
            count,
            min_c: if count > 0 { min_c } else { 0.0 },
            max_c: if count > 0 { max_c } else { 0.0 },
            average_c: if count > 0 {
                (sum_c / f64::from(count) * 100.0).round() / 100.0
            } else {
                0.0
            },
        };
        log::info!(
            "streaming-server: aggregated {} readings for '{}' (avg {:.2} C)",
            summary.count,
            summary.sensor_id,
            summary.average_c
        );
        emit_activity(
            &clients,
            "upload",
            format!(
                "UploadReadings('{}') -> {} chunks (min {:.1} C, max {:.1} C, avg {:.2} C)",
                summary.sensor_id, summary.count, summary.min_c, summary.max_c, summary.average_c
            ),
        )
        .await;
        Ok(summary)
    }

    /// Bidirectional RPC: invokes `"ApproveOrder"` on the calling client and awaits its typed result.
    #[hub_method("RequestOrderApproval")]
    pub async fn request_order_approval(
        &self,
        clients: Arc<dyn HubCallerClients>,
        proposal: OrderProposal,
    ) -> Result<ApprovalDecision, ServerError> {
        log::info!(
            "streaming-server: requesting caller approval for order {} ({} x {} @ {:.2})",
            proposal.order_id,
            proposal.quantity,
            proposal.symbol,
            proposal.limit_price
        );
        let arg = EncodedArg::from_serialize(&proposal)?;
        let decision: ApprovalDecision = clients.caller().invoke("ApproveOrder", &[arg]).await?;
        log::info!(
            "streaming-server: caller decided order {} -> approved={} ({})",
            decision.order_id,
            decision.approved,
            decision.reason
        );
        emit_activity(
            &clients,
            "approval",
            format!(
                "Caller ClientResult for {} -> {} ({})",
                decision.order_id,
                if decision.approved {
                    "APPROVED"
                } else {
                    "REJECTED"
                },
                decision.reason
            ),
        )
        .await;
        Ok(decision)
    }

    /// Bidirectional RPC routed to the live Rust `dxn-signalr-client` worker (`ApproveOrder`).
    #[hub_method("RequestRustOrderApproval")]
    pub async fn request_rust_order_approval(
        &self,
        clients: Arc<dyn HubCallerClients>,
        proposal: OrderProposal,
    ) -> Result<ApprovalDecision, ServerError> {
        let worker_id = self.state.rust_worker().ok_or_else(|| {
            ServerError::Hub(HubException::new(
                "No live Rust risk worker is currently connected.",
            ))
        })?;
        log::info!(
            "streaming-server: routing ApproveOrder for {} to Rust worker ({worker_id})",
            proposal.order_id
        );
        let arg = EncodedArg::from_serialize(&proposal)?;
        let decision: ApprovalDecision = clients
            .client(worker_id)
            .invoke("ApproveOrder", &[arg])
            .await?;
        emit_activity(
            &clients,
            "rust-approval",
            format!(
                "Rust client ClientResult for {} -> {} ({})",
                decision.order_id,
                if decision.approved {
                    "APPROVED"
                } else {
                    "REJECTED"
                },
                decision.reason
            ),
        )
        .await;
        Ok(decision)
    }
}

impl StreamingHub {
    fn spawn_price_stream(
        &self,
        ctx: &HubCallerContext,
        symbol: String,
        max_ticks: u32,
        interval_ms: u64,
    ) -> ServerStream {
        let aborted = ctx.connection_aborted();
        let state = self.state.clone();
        stream_from_channel(move |mut tx| async move {
            let mut price = match symbol.as_str() {
                "RUST" => 218.40_f64,
                "ASPR" => 89.75_f64,
                _ => 142.50_f64,
            };
            for seq in 1..=max_ticks {
                if aborted.is_cancelled() {
                    break;
                }
                price += match seq % 4 {
                    0 => 0.45,
                    1 => -0.18,
                    2 => 0.32,
                    _ => -0.11,
                };
                let tick = PriceTick {
                    symbol: symbol.clone(),
                    sequence: seq,
                    price: (price * 100.0).round() / 100.0,
                };
                let encoded = match EncodedArg::from_serialize(&tick) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                };
                if tx.send(Ok(encoded)).await.is_err() {
                    log::info!(
                        "streaming-server: client canceled StreamPrices({}) at tick #{seq}",
                        symbol
                    );
                    state.canceled_streams.fetch_add(1, Ordering::SeqCst);
                    return;
                }
                tokio::time::sleep(Duration::from_millis(interval_ms)).await;
            }
        })
    }
}

/// Concurrent Tokio `ConnectionHandler` so server streams, client upload streams, and server-to-client
/// `ClientResult` invocations never block the inbound frame loop.
struct ConcurrentHubHandler {
    dispatcher: Arc<dyn HubDispatcher>,
    lifetime: Arc<dyn HubLifetimeManager>,
    protocol_resolver: Arc<DefaultHubProtocolResolver>,
    user_id_provider: Arc<dyn UserIdProvider>,
    options: HubOptions,
}

impl ConnectionHandler for ConcurrentHubHandler {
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
            connection.connection_aborted.register(move || {
                abort_target.abort();
            });

            let mut machine = ConnectionMachine::new(
                ConnectionSnapshot::new(connection.connection_id, clock.now_epoch_ms()),
                self.options.clone(),
            );

            let (mut unary_tx, mut unary_rx) = mpsc::channel::<ServerAction>(64);
            let unary_dispatcher = self.dispatcher.clone();
            let unary_conn = hub_conn.clone();
            let unary_worker = tokio::spawn(async move {
                while let Some(action) = unary_rx.next().await {
                    let _ = unary_dispatcher
                        .dispatch_action(unary_conn.clone(), action)
                        .await;
                }
            });

            let mut lifetime_connected = false;
            let mut hub_connected = false;
            let mut disconnect_error: Option<ServerError> = None;

            while !connection.connection_aborted.is_cancelled()
                && !hub_conn.connection_aborted().is_cancelled()
            {
                let Some(frame) = connection.inbound.next().await else {
                    break;
                };
                let was_handshaked = machine.snapshot().handshake_completed;
                let actions = match machine.step_frame(frame, clock.now_epoch_ms()) {
                    Ok(actions) => actions,
                    Err(err) => {
                        disconnect_error = Some(err);
                        break;
                    }
                };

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
                        hub_conn.set_protocol(proto);
                    }
                }

                let mut should_break = false;
                for action in actions {
                    let is_persist_after_handshake =
                        matches!(action, ServerAction::PersistSnapshot)
                            && !lifetime_connected
                            && machine.snapshot().handshake_completed;

                    match action {
                        ServerAction::CloseConnection {
                            error,
                            send_close_frame,
                            ..
                        } => {
                            if let Some(close_frame) = send_close_frame {
                                let _ = hub_conn.sink().send_frame(close_frame).await;
                            }
                            if let Some(err_text) = error {
                                disconnect_error = Some(ServerError::Internal(err_text));
                            }
                            should_break = true;
                            break;
                        }
                        ServerAction::SendFrame(out_frame) => {
                            let _ = hub_conn.sink().send_frame(out_frame).await;
                        }
                        ServerAction::PersistSnapshot => {
                            if is_persist_after_handshake {
                                lifetime_connected = true;
                                if let Err(err) = self.lifetime.on_connected(hub_conn.clone()).await
                                {
                                    disconnect_error = Some(err);
                                    should_break = true;
                                    break;
                                }
                                hub_connected = true;
                                if let Err(err) =
                                    self.dispatcher.on_connected(hub_conn.clone()).await
                                {
                                    let close_msg = ServerHubMessage::Close {
                                        error: Some(err.wire_message(true)),
                                        allow_reconnect: false,
                                    };
                                    let _ = hub_conn
                                        .write_message(&close_msg, &CancellationToken::none())
                                        .await;
                                    disconnect_error = Some(err);
                                    should_break = true;
                                    break;
                                }
                            }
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
                        ServerAction::InvokeHub { ref stream_ids, .. }
                            if !stream_ids.is_empty() =>
                        {
                            let fut = self
                                .dispatcher
                                .clone()
                                .dispatch_action_owned(hub_conn.clone(), action);
                            tokio::spawn(async move {
                                let _ = fut.await;
                            });
                        }
                        ServerAction::InvokeHub { .. } => {
                            if unary_tx.send(action).await.is_err() {
                                break;
                            }
                        }
                        other => {
                            let _ = self
                                .dispatcher
                                .dispatch_action(hub_conn.clone(), other)
                                .await;
                        }
                    }
                }

                if should_break {
                    break;
                }
            }

            drop(unary_tx);
            let _ = unary_worker.await;

            if hub_connected {
                let _ = self
                    .dispatcher
                    .on_disconnected(hub_conn.clone(), disconnect_error)
                    .await;
            }
            if lifetime_connected {
                let _ = self.lifetime.on_disconnected(hub_conn).await;
            }
            Ok(())
        })
    }
}

fn content_type_for(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json") => "application/json; charset=utf-8",
        _ => "application/octet-stream",
    }
}

async fn serve_file(path: PathBuf) -> Response {
    match tokio::task::spawn_blocking(move || std::fs::read(&path).map(|bytes| (path, bytes))).await
    {
        Ok(Ok((path, bytes))) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type_for(&path))
            .header(header::CACHE_CONTROL, "no-store")
            .body(axum::body::Body::from(bytes))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        _ => (StatusCode::NOT_FOUND, "File not found").into_response(),
    }
}

async fn serve_index(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("index.html")).await
}

async fn serve_app_js(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("app.js")).await
}

async fn serve_style_css(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("style.css")).await
}

async fn serve_signalr_vendor(State(assets): State<StaticAssets>) -> Response {
    serve_file(
        assets
            .vendor_dir
            .join("@microsoft")
            .join("signalr")
            .join("dist")
            .join("browser")
            .join("signalr.min.js"),
    )
    .await
}

async fn serve_msgpack_vendor(State(assets): State<StaticAssets>) -> Response {
    serve_file(
        assets
            .vendor_dir
            .join("@microsoft")
            .join("signalr-protocol-msgpack")
            .join("dist")
            .join("browser")
            .join("signalr-protocol-msgpack.min.js"),
    )
    .await
}

fn env_port() -> u16 {
    std::env::var("PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let vendor_dir = std::env::var("SIGNALR_VENDOR_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("../../../tools-node/node_modules"));
    let assets = StaticAssets {
        web_root,
        vendor_dir,
    };

    let state = Arc::new(StreamState::default());
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub = Arc::new(StreamingHub::new(state.clone()));
    let descriptor = Arc::new(StreamingHub::build_hub_descriptor(
        "StreamingHub",
        hub.clone(),
    )?);

    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub);

    let activator_state = state.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        StreamingHub::new(activator_state.clone())
    }));

    let mut hub_options = HubOptions::new();
    hub_options.enable_detailed_errors = Some(true);

    let dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));

    let handler: Arc<dyn ConnectionHandler> = Arc::new(ConcurrentHubHandler {
        dispatcher,
        lifetime,
        protocol_resolver: Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        user_id_provider: Arc::new(DefaultUserIdProvider),
        options: hub_options,
    });

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(SystemClock),
    ));
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));

    let static_router = Router::new()
        .route("/", get(serve_index))
        .route("/app.js", get(serve_app_js))
        .route("/style.css", get(serve_style_css))
        .route("/vendor/signalr.min.js", get(serve_signalr_vendor))
        .route(
            "/vendor/signalr-protocol-msgpack.min.js",
            get(serve_msgpack_vendor),
        )
        .with_state(assets);

    let app = Router::new()
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "hub": "/streaming",
                    "ui": "/"
                }))
            }),
        )
        .merge(static_router)
        .map_connection_handler(
            "/streaming",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!("streaming-server listening on http://{bound} (UI: /, hub: /streaming)");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    Ok(())
}
