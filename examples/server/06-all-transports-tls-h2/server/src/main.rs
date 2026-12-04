use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_protocol::{
    BoxFuture, HubProtocolKind, MessageType, OutboundMessage, SerializedFrame,
    StatefulMessageBuffer, TransferFormat, TransportKind, Transports,
};
use dxn_signalr_server::{
    hub, Clock, ConnectionHandler, ConnectionMachine, ConnectionSnapshot, DefaultHubActivator,
    DefaultHubDispatcher, DefaultHubLifetimeManager, DefaultHubProtocolResolver,
    DefaultUserIdProvider, EncodedArg, FrameSink, Hub, HubCallerClients, HubCallerContext,
    HubConnectionContext, HubDispatcher, HubLifetimeManager, HubOptions, HubProtocolResolver,
    InherentKeepAliveFeature, RawFrame, ServerAction, ServerError, ServiceProvider,
    StatefulReconnectFeature, SystemClock, TransportConnectionContext, UserIdProvider,
};
use dxn_signalr_server_tokio::{
    axum::tls::build_tls_acceptor, ConnectionOptions, HttpConnectionDispatcher,
    HttpConnectionDispatcherOptions, HttpConnectionManager, SignalRRouterExt,
};
use futures_util::StreamExt;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use rustls_pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use serde::Serialize;
use tokio::{
    net::TcpListener,
    sync::{watch, Mutex as AsyncMutex},
};
use tokio_rustls::TlsAcceptor;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionDetails {
    pub connection_id: String,
    pub transport: String,
    pub transfer_format: String,
    pub stateful_reconnect: bool,
}

pub struct TransportHub {
    manager: Arc<HttpConnectionManager>,
}

impl TransportHub {
    fn new(manager: Arc<HttpConnectionManager>) -> Self {
        Self { manager }
    }
}

impl Hub for TransportHub {}

#[hub]
impl TransportHub {
    #[hub_method("Echo")]
    pub fn echo(&self, message: String) -> String {
        message
    }

    #[hub_method("InspectConnection")]
    pub fn inspect_connection(&self, ctx: &HubCallerContext) -> ConnectionDetails {
        let cid = ctx.connection_id().to_string();
        let token = ctx
            .get_http_context()
            .and_then(|h| h.query.get("id").cloned())
            .unwrap_or_else(|| cid.clone());

        let (transport, transfer_format) =
            if let Some(http_conn) = self.manager.try_get_connection(&token) {
                let transport_name = match http_conn.transport_type() {
                    Some(TransportKind::WebSockets) => "WebSockets",
                    Some(TransportKind::ServerSentEvents) => "ServerSentEvents",
                    Some(TransportKind::LongPolling) => "LongPolling",
                    _ => "WebSockets",
                };
                let format = match http_conn.transfer_format() {
                    TransferFormat::Text => "Text",
                    TransferFormat::Binary => "Binary",
                };
                (transport_name.to_string(), format.to_string())
            } else {
                ("WebSockets".to_string(), "Text".to_string())
            };

        let stateful_reconnect = ctx
            .features()
            .get::<StatefulReconnectFeature>()
            .is_some_and(|f| f.enabled.load(std::sync::atomic::Ordering::SeqCst));

        ConnectionDetails {
            connection_id: cid,
            transport,
            transfer_format,
            stateful_reconnect,
        }
    }

    #[hub_method("IncrementCounter")]
    pub fn increment_counter(&self, ctx: &HubCallerContext) -> i64 {
        let next = ctx
            .get_item("counter")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            + 1;
        ctx.set_item("counter", serde_json::json!(next));
        next
    }

    #[hub_method("BroadcastMessage")]
    pub async fn broadcast_message(
        &self,
        clients: Arc<dyn HubCallerClients>,
        sender: String,
        text: String,
    ) -> Result<(), ServerError> {
        clients
            .all()
            .send_core(
                "Broadcast",
                &[EncodedArg::from(sender), EncodedArg::from(text)],
            )
            .await
    }
}

struct StatefulBufferState {
    protocol: Option<HubProtocolKind>,
    buffer: StatefulMessageBuffer,
    received_count: u64,
    last_acked_received: u64,
}

/// Outbound `FrameSink` wrapper supporting Stateful Reconnect `Sequence`/`Ack` replay.
struct StatefulFrameSink {
    inner: Arc<dyn FrameSink>,
    state: Arc<AsyncMutex<StatefulBufferState>>,
}

impl StatefulFrameSink {
    fn new(inner: Arc<dyn FrameSink>, buffer_size: usize) -> Self {
        let buffer = StatefulMessageBuffer::new(buffer_size.max(1024))
            .unwrap_or_else(|_| StatefulMessageBuffer::new(100_000).expect("valid buffer size"));
        Self {
            inner,
            state: Arc::new(AsyncMutex::new(StatefulBufferState {
                protocol: None,
                buffer,
                received_count: 0,
                last_acked_received: 0,
            })),
        }
    }

    async fn set_protocol(&self, protocol: HubProtocolKind) {
        self.state.lock().await.protocol = Some(protocol);
    }

    async fn on_ack(&self, sequence_id: u64) {
        let _ = self.state.lock().await.buffer.acknowledge(sequence_id);
    }

    async fn on_sequence(&self, sequence_id: u64) -> Result<(), ServerError> {
        let mut guard = self.state.lock().await;
        let protocol = guard.protocol.unwrap_or(HubProtocolKind::Json);
        let _ = guard.buffer.disconnected();
        let _ = guard.buffer.reset_incoming_sequence(sequence_id);
        let (start_seq, buffered) = guard.buffer.begin_resend().map_err(ServerError::Protocol)?;
        let mut frames = Vec::with_capacity(buffered.len() + 1);
        if let Ok(seq_msg) = OutboundMessage::sequence(protocol, start_seq) {
            frames.push(serialized_to_raw(seq_msg.frame));
        }
        for item in buffered {
            frames.push(serialized_to_raw(item.payload));
        }
        let _ = guard.buffer.finish_resend(true);
        drop(guard);
        for frame in frames {
            self.inner.send_frame(frame).await?;
        }
        Ok(())
    }

    async fn maybe_send_ack(&self) {
        let ack_frame = {
            let mut guard = self.state.lock().await;
            if guard.received_count <= guard.last_acked_received {
                return;
            }
            let seq = guard.received_count;
            let protocol = guard.protocol.unwrap_or(HubProtocolKind::Json);
            guard.last_acked_received = seq;
            OutboundMessage::ack(protocol, seq)
                .ok()
                .map(|m| serialized_to_raw(m.frame))
        };
        if let Some(frame) = ack_frame {
            let _ = self.inner.send_frame(frame).await;
        }
    }
}

impl FrameSink for StatefulFrameSink {
    fn send_frame<'a>(&'a self, frame: RawFrame) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let mut guard = self.state.lock().await;
            if let Some(protocol) = guard.protocol {
                if let Some(msg_type) = inspect_message_type(&frame, protocol) {
                    if matches!(
                        msg_type,
                        MessageType::Invocation
                            | MessageType::StreamItem
                            | MessageType::Completion
                            | MessageType::StreamInvocation
                            | MessageType::CancelInvocation
                    ) {
                        let serialized = match &frame {
                            RawFrame::Text(t) => SerializedFrame::text(t.clone()),
                            RawFrame::Binary(b) => SerializedFrame::binary(b.clone()),
                        };
                        let _ = guard.buffer.track(msg_type, serialized);
                    }
                }
            }
            drop(guard);
            self.inner.send_frame(frame).await
        })
    }

    fn close<'a>(&'a self, code: u16, reason: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.close(code, reason)
    }
}

fn serialized_to_raw(frame: SerializedFrame) -> RawFrame {
    match frame {
        SerializedFrame::Text(bytes) => {
            RawFrame::Text(String::from_utf8_lossy(&bytes).into_owned())
        }
        SerializedFrame::Binary(bytes) => RawFrame::Binary(bytes.to_vec()),
    }
}

fn inspect_message_type(frame: &RawFrame, protocol: HubProtocolKind) -> Option<MessageType> {
    if protocol == HubProtocolKind::Json {
        if let RawFrame::Text(text) = frame {
            let trimmed = text.trim_end_matches('\x1e');
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed) {
                if let Some(code) = val.get("type").and_then(serde_json::Value::as_u64) {
                    return match code {
                        1 => Some(MessageType::Invocation),
                        2 => Some(MessageType::StreamItem),
                        3 => Some(MessageType::Completion),
                        4 => Some(MessageType::StreamInvocation),
                        5 => Some(MessageType::CancelInvocation),
                        6 => Some(MessageType::Ping),
                        7 => Some(MessageType::Close),
                        8 => Some(MessageType::Ack),
                        9 => Some(MessageType::Sequence),
                        _ => None,
                    };
                }
            }
        }
    }
    None
}

struct FullTransportHubHandler {
    dispatcher: Arc<dyn HubDispatcher>,
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    protocol_resolver: Arc<dyn HubProtocolResolver>,
    user_id_provider: Arc<dyn UserIdProvider>,
    options: HubOptions,
}

impl ConnectionHandler for FullTransportHubHandler {
    fn on_connected<'a>(
        &'a self,
        mut connection: TransportConnectionContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let clock = SystemClock;
            let stateful_sink = if connection.use_stateful_reconnect {
                Some(Arc::new(StatefulFrameSink::new(
                    connection.sink.clone(),
                    self.options.stateful_reconnect_buffer_size,
                )))
            } else {
                None
            };
            let effective_sink: Arc<dyn FrameSink> = match &stateful_sink {
                Some(s) => s.clone(),
                None => connection.sink.clone(),
            };

            let hub_conn = Arc::new(
                HubConnectionContext::new(
                    connection.connection_id.clone(),
                    effective_sink,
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

            let mut machine_opts = self.options.clone();
            if connection
                .features
                .get::<InherentKeepAliveFeature>()
                .is_some_and(|f| f.has_inherent_keep_alive)
            {
                machine_opts.client_timeout_interval = None;
                machine_opts.keep_alive_interval = None;
            }

            let mut machine = ConnectionMachine::new(
                ConnectionSnapshot::new(connection.connection_id, clock.now_epoch_ms()),
                machine_opts,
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
                        if let Some(ref s) = stateful_sink {
                            s.set_protocol(kind).await;
                        }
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
                        ServerAction::AckReceived { sequence_id } => {
                            if let Some(ref s) = stateful_sink {
                                s.on_ack(sequence_id).await;
                            }
                        }
                        ServerAction::SequenceReceived { sequence_id } => {
                            if let Some(ref s) = stateful_sink {
                                let _ = s.on_sequence(sequence_id).await;
                            }
                        }
                        other => {
                            if let Some(ref s) = stateful_sink {
                                if matches!(
                                    other,
                                    ServerAction::InvokeHub { .. }
                                        | ServerAction::StartServerStream { .. }
                                ) {
                                    let mut guard = s.state.lock().await;
                                    guard.received_count = guard.received_count.saturating_add(1);
                                }
                            }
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

                if let Some(ref s) = stateful_sink {
                    s.maybe_send_ack().await;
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

fn load_tls_materials(
    cert_path: &str,
    key_path: &str,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| format!("failed to read certificate {cert_path}: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("failed to parse certificate {cert_path}: {e}"))?;
    let key = PrivateKeyDer::from_pem_file(key_path)
        .map_err(|e| format!("failed to read key {key_path}: {e}"))?;
    Ok((certs, key))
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

fn env_port(names: &[&str]) -> Option<u16> {
    for name in names {
        if let Ok(raw) = std::env::var(name) {
            if let Ok(port) = raw.trim().parse::<u16>() {
                return Some(port);
            }
        }
    }
    None
}

async fn serve_tls_listener(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    router: Router,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, _peer)) = accepted else {
                    break;
                };
                let acceptor = acceptor.clone();
                let router = router.clone();
                tokio::spawn(async move {
                    let Ok(tls_stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    let is_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
                    let svc = TowerToHyperService::new(router);
                    let io = TokioIo::new(tls_stream);
                    if is_h2 {
                        // HTTP/2 with RFC 8441 Extended CONNECT WebSockets enabled.
                        let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                            .enable_connect_protocol()
                            .serve_connection(io, svc)
                            .await;
                    } else {
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, svc)
                            .with_upgrades()
                            .await;
                    }
                });
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(SystemClock),
    ));
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager.clone()));

    let hub = Arc::new(TransportHub::new(manager.clone()));
    let descriptor = Arc::new(TransportHub::build_hub_descriptor("TransportHub", hub)?);
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let services = Arc::new(ServiceProvider::new());
    let hub_options = HubOptions::new();

    let mgr_for_activator = manager.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        TransportHub::new(mgr_for_activator.clone())
    }));
    let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));

    let handler = Arc::new(FullTransportHubHandler {
        dispatcher: hub_dispatcher,
        lifetime_manager: lifetime,
        protocol_resolver: Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        user_id_provider: Arc::new(DefaultUserIdProvider),
        options: hub_options,
    });

    let mut transport_options = HttpConnectionDispatcherOptions::new();
    transport_options.transports = Transports::all();
    transport_options.allow_stateful_reconnects = true;
    transport_options.long_polling.poll_timeout = Duration::from_secs(10);

    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });

    // Bind listeners first so `/api/info` reports exact bound HTTP and HTTPS ports.
    let http_port = env_port(&["PORT", "ASPNETCORE_HTTP_PORTS"]).unwrap_or(0);
    let http_listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], http_port))).await?;
    let bound_http = http_listener.local_addr()?;

    let mut tls_ready: Option<(TcpListener, TlsAcceptor, SocketAddr)> = None;
    if let (Some(https_port), Ok(cert_path), Ok(key_path)) = (
        env_port(&["HTTPS_PORT"]),
        std::env::var("TLS_CERT_PATH"),
        std::env::var("TLS_KEY_PATH"),
    ) {
        let (certs, key) = load_tls_materials(&cert_path, &key_path)?;
        let acceptor = build_tls_acceptor(certs, key, true)?;
        let https_listener =
            TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], https_port))).await?;
        let bound_https = https_listener.local_addr()?;
        tls_ready = Some((https_listener, acceptor, bound_https));
    }

    let bound_https_port = tls_ready.as_ref().map(|(_, _, addr)| addr.port());
    let ca_path = std::env::var("TLS_CA_PATH").ok();
    let info_manager = manager.clone();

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
            "/api/info",
            get(move || {
                let mgr = info_manager.clone();
                let ca = ca_path.clone();
                async move {
                    let m = mgr.metrics();
                    Json(serde_json::json!({
                        "example": "06-all-transports-tls-h2",
                        "httpUrl": format!("http://127.0.0.1:{}", bound_http.port()),
                        "httpsUrl": bound_https_port.map(|p| format!("https://127.0.0.1:{p}")),
                        "tlsEnabled": bound_https_port.is_some(),
                        "alpn": ["h2", "http/1.1"],
                        "http2ExtendedConnect": true,
                        "caPath": ca,
                        "transports": ["WebSockets", "ServerSentEvents", "LongPolling"],
                        "statefulReconnect": true,
                        "metrics": {
                            "currentConnections": m.current_connections,
                            "totalStarted": m.total_started,
                            "totalStopped": m.total_stopped
                        }
                    }))
                }
            }),
        )
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "example": "06-all-transports-tls-h2",
                    "transports": ["WebSockets", "ServerSentEvents", "LongPolling"],
                    "statefulReconnect": true
                }))
            }),
        )
        .map_connection_handler(
            "/hubs/transport",
            http_dispatcher,
            handler,
            transport_options,
        );

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // Optional HTTPS + HTTP/2 (ALPN h2 + http/1.1) listener when TLS cert & key are provided.
    let tls_task = tls_ready.map(|(https_listener, acceptor, bound_https)| {
        log::info!(
            "all-transports-tls-h2-server HTTPS (ALPN h2 + http/1.1) listening on https://{bound_https}"
        );
        tokio::spawn(serve_tls_listener(
            https_listener,
            acceptor,
            app.clone(),
            shutdown_rx.clone(),
        ))
    });

    // Primary HTTP/1.1 listener (with WebSocket Upgrade, SSE, and Long Polling).
    log::info!(
        "all-transports-tls-h2-server HTTP listening on http://{bound_http} (hub at /hubs/transport)"
    );

    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                log::info!("graceful shutdown initiated...");
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = http_listener.accept() => {
                let Ok((stream, _peer)) = accepted else {
                    break;
                };
                let router = app.clone();
                tokio::spawn(async move {
                    let svc = TowerToHyperService::new(router);
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .with_upgrades()
                        .await;
                });
            }
        }
    }

    if let Some(handle) = tls_task {
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    }

    let _ = manager.close_connections().await;
    let metrics = manager.metrics();
    log::info!(
        "graceful shutdown complete (started={}, stopped={}, remaining={})",
        metrics.total_started,
        metrics.total_stopped,
        metrics.current_connections
    );
    Ok(())
}
