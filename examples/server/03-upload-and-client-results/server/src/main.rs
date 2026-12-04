use std::{
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_server::{
    hub, protocol::BoxFuture, ClientStreamReceiver, Clock, ConnectionHandler, ConnectionMachine,
    ConnectionSnapshot, DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, Hub, HubCallerClients,
    HubCallerContext, HubConnectionContext, HubContext, HubDispatcher, HubLifetimeManager,
    HubMethodContext, HubOptions, HubProtocolResolver, ServerAction, ServerError, ServiceProvider,
    SystemClock, TransportConnectionContext, UserIdProvider,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetrySample {
    pub sensor_id: String,
    pub celsius: f64,
    pub seq: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestReport {
    pub sample_count: usize,
    pub min_celsius: f64,
    pub max_celsius: f64,
    pub avg_celsius: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadSummary {
    pub file_name: String,
    pub chunk_count: usize,
    pub total_bytes: usize,
    pub checksum: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerAck {
    pub batch_id: String,
    pub worker_name: String,
    pub accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerHealth {
    pub worker_name: String,
    pub healthy: bool,
    pub queue_depth: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerInfo {
    pub connection_id: String,
    pub worker_name: String,
    pub kind: String,
}

#[derive(Clone, Default)]
struct WorkerDirectory {
    workers: Arc<Mutex<HashMap<String, WorkerInfo>>>,
}

impl WorkerDirectory {
    fn register(&self, info: WorkerInfo) {
        let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        guard.insert(info.connection_id.clone(), info);
    }

    fn remove(&self, connection_id: &str) -> bool {
        let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        guard.remove(connection_id).is_some()
    }

    fn list(&self) -> Vec<WorkerInfo> {
        let guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        let mut list: Vec<WorkerInfo> = guard.values().cloned().collect();
        list.sort_by(|a, b| a.worker_name.cmp(&b.worker_name));
        list
    }
}

pub struct TelemetryHub {
    hub_context: HubContext<TelemetryHub>,
    workers: WorkerDirectory,
}

impl TelemetryHub {
    fn new(hub_context: HubContext<TelemetryHub>, workers: WorkerDirectory) -> Self {
        Self {
            hub_context,
            workers,
        }
    }
}

impl Hub for TelemetryHub {
    fn on_disconnected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
        _error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if self.workers.remove(ctx.context.connection_id()) {
                let _ = self
                    .hub_context
                    .clients()
                    .all()
                    .send_core("WorkersUpdated", &[])
                    .await;
            }
            Ok(())
        })
    }
}

#[hub]
impl TelemetryHub {
    /// Consumes a client-to-server telemetry stream (`ClientStreamReceiver`).
    #[hub_method("IngestReadings")]
    pub async fn ingest_readings(
        &self,
        ctx: &HubCallerContext,
        samples: ClientStreamReceiver,
    ) -> Result<IngestReport, ServerError> {
        let mut rx = samples.into_inner();
        let mut count = 0usize;
        let mut sum = 0.0f64;
        let mut min_val = f64::INFINITY;
        let mut max_val = f64::NEG_INFINITY;

        while let Some(item) = rx.next().await {
            let payload = item?;
            let sample: TelemetrySample = payload.decode()?;
            count += 1;
            sum += sample.celsius;
            min_val = min_val.min(sample.celsius);
            max_val = max_val.max(sample.celsius);
        }

        let report = IngestReport {
            sample_count: count,
            min_celsius: if count > 0 { min_val } else { 0.0 },
            max_celsius: if count > 0 { max_val } else { 0.0 },
            avg_celsius: if count > 0 {
                ((sum / count as f64) * 100.0).round() / 100.0
            } else {
                0.0
            },
        };
        log::info!(
            "connection '{}' ingested {} telemetry samples (min={:.2}, max={:.2}, avg={:.2})",
            ctx.connection_id(),
            report.sample_count,
            report.min_celsius,
            report.max_celsius,
            report.avg_celsius
        );
        let summary_line = format!(
            "IngestReadings ({}) — {} samples (min {:.2}°C / avg {:.2}°C / max {:.2}°C)",
            ctx.connection_id(),
            report.sample_count,
            report.min_celsius,
            report.avg_celsius,
            report.max_celsius
        );
        let _ = self
            .hub_context
            .clients()
            .all()
            .send_core("UploadActivity", &[EncodedArg::from(summary_line)])
            .await;
        Ok(report)
    }

    /// Consumes a positional filename argument alongside an uploaded chunk stream.
    #[hub_method("UploadChunks")]
    pub async fn upload_chunks(
        &self,
        file_name: String,
        chunks: ClientStreamReceiver,
    ) -> Result<UploadSummary, ServerError> {
        let mut rx = chunks.into_inner();
        let mut chunk_count = 0usize;
        let mut total_bytes = 0usize;
        let mut checksum = 0u32;

        while let Some(item) = rx.next().await {
            let payload = item?;
            let text_chunk: String = payload.decode()?;
            chunk_count += 1;
            total_bytes += text_chunk.len();
            for byte in text_chunk.bytes() {
                checksum = checksum.wrapping_add(u32::from(byte));
            }
        }

        let summary = UploadSummary {
            file_name,
            chunk_count,
            total_bytes,
            checksum,
        };
        log::info!(
            "uploaded '{}' ({} chunks, {} bytes, checksum={})",
            summary.file_name,
            summary.chunk_count,
            summary.total_bytes,
            summary.checksum
        );
        let summary_line = format!(
            "UploadChunks '{}' — {} chunks, {} bytes (checksum={})",
            summary.file_name, summary.chunk_count, summary.total_bytes, summary.checksum
        );
        let _ = self
            .hub_context
            .clients()
            .all()
            .send_core("UploadActivity", &[EncodedArg::from(summary_line)])
            .await;
        Ok(summary)
    }

    #[hub_method("RegisterWorker")]
    pub async fn register_worker(
        &self,
        ctx: &HubCallerContext,
        worker_name: String,
        kind: String,
    ) -> Result<WorkerInfo, ServerError> {
        let info = WorkerInfo {
            connection_id: ctx.connection_id().to_string(),
            worker_name,
            kind,
        };
        self.workers.register(info.clone());
        let _ = self
            .hub_context
            .clients()
            .all()
            .send_core("WorkersUpdated", &[])
            .await;
        Ok(info)
    }

    #[hub_method("ListWorkers")]
    pub fn list_workers(&self) -> Vec<WorkerInfo> {
        self.workers.list()
    }

    /// Server-initiated RPC using `SingleClientProxy::invoke_core` to request live confirmation
    /// from the calling worker client.
    #[hub_method("DispatchWorkWithConfirmation")]
    pub async fn dispatch_work_with_confirmation(
        &self,
        clients: Arc<dyn HubCallerClients>,
        batch_id: String,
        item_count: u32,
    ) -> Result<WorkerAck, ServerError> {
        let args = [
            EncodedArg::from(batch_id.clone()),
            EncodedArg::from(i64::from(item_count)),
        ];
        log::info!("requesting client result ConfirmBatch({batch_id}, {item_count})");
        let payload = clients.caller().invoke_core("ConfirmBatch", &args).await?;
        let ack: WorkerAck = payload.decode()?;
        log::info!(
            "received WorkerAck from '{}': batch={} accepted={}",
            ack.worker_name,
            ack.batch_id,
            ack.accepted
        );
        Ok(ack)
    }

    /// Demonstrates invoking a specific client via out-of-band `HubContext::clients().client(id)`.
    #[hub_method("ProbeWorkerHealth")]
    pub async fn probe_worker_health(
        &self,
        ctx: &HubCallerContext,
    ) -> Result<WorkerHealth, ServerError> {
        let target_id = ctx.connection_id().to_string();
        self.probe_specific_worker_health(target_id).await
    }

    /// Server-initiated `ConfirmBatch` RPC targeting any connected worker by `connection_id`.
    #[hub_method("DispatchWorkToWorker")]
    pub async fn dispatch_work_to_worker(
        &self,
        target_connection_id: String,
        batch_id: String,
        item_count: u32,
    ) -> Result<WorkerAck, ServerError> {
        let args = [
            EncodedArg::from(batch_id.clone()),
            EncodedArg::from(i64::from(item_count)),
        ];
        log::info!(
            "requesting client result ConfirmBatch({batch_id}, {item_count}) from '{target_connection_id}'"
        );
        let payload = self
            .hub_context
            .clients()
            .client(target_connection_id)
            .invoke_core("ConfirmBatch", &args)
            .await?;
        let ack: WorkerAck = payload.decode()?;
        log::info!(
            "received WorkerAck from '{}': batch={} accepted={}",
            ack.worker_name,
            ack.batch_id,
            ack.accepted
        );
        Ok(ack)
    }

    /// Server-initiated `HealthCheck` RPC targeting any connected worker by `connection_id`.
    #[hub_method("ProbeSpecificWorkerHealth")]
    pub async fn probe_specific_worker_health(
        &self,
        target_connection_id: String,
    ) -> Result<WorkerHealth, ServerError> {
        let payload = self
            .hub_context
            .clients()
            .client(target_connection_id)
            .invoke_core("HealthCheck", &[])
            .await?;
        let health: WorkerHealth = payload.decode()?;
        log::info!(
            "worker '{}' health: healthy={}, queue_depth={}",
            health.worker_name,
            health.healthy,
            health.queue_depth
        );
        Ok(health)
    }
}

/// Tokio `ConnectionHandler` that:
/// 1. Uses `dispatch_action_owned` for upload-streaming invocations so `StreamTracker` registers
///    every `stream_id` synchronously before the spawned task polls — preventing races with
///    coalesced `StreamItem` frames.
/// 2. Runs ordinary unary calls on a dedicated worker task so incoming `Completion` frames for
///    server-to-client `invoke_core` calls (`ResolveClientResult`) are processed immediately.
struct UploadAndRpcHubHandler {
    dispatcher: Arc<dyn HubDispatcher>,
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    protocol_resolver: Arc<dyn HubProtocolResolver>,
    user_id_provider: Arc<dyn UserIdProvider>,
    options: HubOptions,
}

impl ConnectionHandler for UploadAndRpcHubHandler {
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
            let mut keep_alive_tick = tokio::time::interval(Duration::from_secs(5));
            keep_alive_tick.tick().await;

            while !connection.connection_aborted.is_cancelled()
                && !hub_conn.connection_aborted().is_cancelled()
            {
                let frame = tokio::select! {
                    maybe_frame = connection.inbound.next() => {
                        let Some(f) = maybe_frame else { break; };
                        f
                    }
                    _ = keep_alive_tick.tick() => {
                        if let Ok(tick_actions) = machine.step_tick(clock.now_epoch_ms()) {
                            for action in tick_actions {
                                if let ServerAction::SendFrame(frame) = action {
                                    let _ = hub_conn.sink().send_frame(frame).await;
                                }
                            }
                        }
                        continue;
                    }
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
                        ServerAction::InvokeHub { .. } => {
                            // Race-free upload stream registration and non-blocking client RPCs:
                            // `dispatch_action_owned` registers every `stream_id` synchronously
                            // before returning the spawned future, while allowing incoming
                            // `Completion` frames (`ResolveClientResult`) to be processed immediately.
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

    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub_context = HubContext::<TelemetryHub>::new(lifetime.clone());
    let workers = WorkerDirectory::default();
    let hub = Arc::new(TelemetryHub::new(hub_context.clone(), workers.clone()));
    let descriptor = Arc::new(TelemetryHub::build_hub_descriptor("TelemetryHub", hub)?);
    let services = Arc::new(ServiceProvider::new());

    let mut hub_options = HubOptions::new();
    hub_options.maximum_parallel_invocations_per_client = 8;
    hub_options.stream_buffer_capacity = Some(64);

    let ctx_for_activator = hub_context;
    let workers_for_activator = workers;
    let activator = Arc::new(DefaultHubActivator::new(move || {
        TelemetryHub::new(ctx_for_activator.clone(), workers_for_activator.clone())
    }));

    let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));

    let handler = Arc::new(UploadAndRpcHubHandler {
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
                    "example": "03-upload-and-client-results"
                }))
            }),
        )
        .map_connection_handler(
            "/hubs/telemetry",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!(
        "upload-and-client-results-server listening on http://{local_addr} (hub at /hubs/telemetry)"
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
