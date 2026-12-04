use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    extract::{Request, State},
    http::{header, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_macros::hub;
use dxn_signalr_protocol::{
    decode_json, BoxFuture, HubProtocolKind, InboundMessage, MessageType, OutboundMessage,
    SerializedFrame, StatefulMessageBuffer,
};
use dxn_signalr_server::{
    CancellationToken, Clock, ConnectionHandler, ConnectionMachine, ConnectionSnapshot,
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, FrameSink, HttpContextFeature,
    Hub, HubCallerContext, HubConnectionContext, HubContext, HubDispatcher, HubLifetimeManager,
    HubOptions, HubProtocolResolver, RawFrame, ServerAction, ServerError, ServerHubMessage,
    ServiceProvider, SystemClock, TransportConnectionContext, UserIdProvider,
};
use dxn_signalr_server_tokio::{
    is_websocket_upgrade_headers, ConnectionOptions, HttpConnectionDispatcher,
    HttpConnectionDispatcherOptions, HttpConnectionManager, SignalRRouterExt,
};
use futures_channel::mpsc;
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{Mutex as AsyncMutex, Notify},
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerEvent {
    pub batch: String,
    pub sequence: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RustCycleEvent {
    pub phase: String,
    pub connection_id: String,
    pub detail: String,
    pub timestamp_ms: u64,
}

#[derive(Clone)]
struct StaticAssets {
    web_root: PathBuf,
    vendor_dir: PathBuf,
}

#[derive(Clone, Copy)]
struct TcpSocketId(u64);

struct TcpAbortHandle {
    aborted: AtomicBool,
    notify: Notify,
}

impl TcpAbortHandle {
    fn new() -> Self {
        Self {
            aborted: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn abort(&self) {
        self.aborted.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::SeqCst)
    }
}

struct AbortableTcpStream {
    inner: Option<TcpStream>,
    handle: Arc<TcpAbortHandle>,
    abort_fut: Pin<Box<tokio::sync::futures::OwnedNotified>>,
    socket_id: u64,
    state: Arc<ResilientState>,
}

impl AbortableTcpStream {
    fn new(
        stream: TcpStream,
        socket_id: u64,
        handle: Arc<TcpAbortHandle>,
        state: Arc<ResilientState>,
    ) -> Self {
        let notify_ref = Arc::new(Notify::new());
        let h_clone = handle.clone();
        let n_clone = notify_ref.clone();
        tokio::spawn(async move {
            h_clone.notify.notified().await;
            n_clone.notify_waiters();
        });
        Self {
            inner: Some(stream),
            handle,
            abort_fut: Box::pin(notify_ref.notified_owned()),
            socket_id,
            state,
        }
    }

    fn check_aborted(&mut self, cx: &mut Context<'_>) -> bool {
        if self.handle.is_aborted() || Pin::new(&mut self.abort_fut).poll(cx).is_ready() {
            self.inner = None;
            return true;
        }
        false
    }
}

impl Drop for AbortableTcpStream {
    fn drop(&mut self) {
        self.state.unregister_socket(self.socket_id);
    }
}

impl AsyncRead for AbortableTcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.check_aborted(cx) {
            return Poll::Ready(Ok(()));
        }
        match self.inner.as_mut() {
            Some(stream) => Pin::new(stream).poll_read(cx, buf),
            None => Poll::Ready(Ok(())),
        }
    }
}

impl AsyncWrite for AbortableTcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.check_aborted(cx) {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "simulated network drop",
            )));
        }
        match self.inner.as_mut() {
            Some(stream) => Pin::new(stream).poll_write(cx, buf),
            None => Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "simulated network drop",
            ))),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if self.check_aborted(cx) {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "simulated network drop",
            )));
        }
        match self.inner.as_mut() {
            Some(stream) => Pin::new(stream).poll_flush(cx),
            None => Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if self.check_aborted(cx) {
            return Poll::Ready(Ok(()));
        }
        match self.inner.as_mut() {
            Some(stream) => Pin::new(stream).poll_shutdown(cx),
            None => Poll::Ready(Ok(())),
        }
    }
}

struct StatefulBufferInner {
    protocol: Option<HubProtocolKind>,
    buffer: StatefulMessageBuffer,
    received_count: u64,
    last_acked: u64,
    paused: bool,
}

struct StatefulFrameSink {
    inner: Arc<dyn FrameSink>,
    state: Arc<AsyncMutex<StatefulBufferInner>>,
}

impl StatefulFrameSink {
    fn new(inner: Arc<dyn FrameSink>, buffer_limit: usize) -> Self {
        let buffer = StatefulMessageBuffer::new(buffer_limit.max(4096))
            .expect("stateful replay buffer size is valid");
        Self {
            inner,
            state: Arc::new(AsyncMutex::new(StatefulBufferInner {
                protocol: None,
                buffer,
                received_count: 0,
                last_acked: 0,
                paused: false,
            })),
        }
    }

    async fn pause_for_resume(&self) {
        self.state.lock().await.paused = true;
    }

    async fn set_protocol(&self, protocol: HubProtocolKind) {
        self.state.lock().await.protocol = Some(protocol);
    }

    async fn should_process_inbound(&self, msg_type: MessageType) -> bool {
        let mut guard = self.state.lock().await;
        let process = guard.buffer.should_process(msg_type).unwrap_or(true);
        if process && is_trackable(msg_type) {
            guard.received_count = guard.received_count.saturating_add(1);
        }
        process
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

        let mut failed = false;
        for frame in frames {
            if self.inner.send_frame(frame).await.is_err() {
                failed = true;
                break;
            }
        }
        guard.paused = failed;
        Ok(())
    }

    async fn maybe_send_ack(&self) {
        let mut guard = self.state.lock().await;
        if guard.paused {
            return;
        }
        if guard.received_count > guard.last_acked {
            let seq = guard.received_count;
            let proto = guard.protocol.unwrap_or(HubProtocolKind::Json);
            if let Ok(msg) = OutboundMessage::ack(proto, seq) {
                if self
                    .inner
                    .send_frame(serialized_to_raw(msg.frame))
                    .await
                    .is_ok()
                {
                    guard.last_acked = seq;
                } else {
                    guard.paused = true;
                }
            }
        }
    }
}

fn is_trackable(msg_type: MessageType) -> bool {
    matches!(
        msg_type,
        MessageType::Invocation
            | MessageType::StreamItem
            | MessageType::Completion
            | MessageType::StreamInvocation
            | MessageType::CancelInvocation
    )
}

fn serialized_to_raw(frame: SerializedFrame) -> RawFrame {
    match frame {
        SerializedFrame::Text(b) => match String::from_utf8(b.to_vec()) {
            Ok(s) => RawFrame::Text(s),
            Err(e) => RawFrame::Binary(e.into_bytes()),
        },
    }
}

fn classify_json_outbound(frame: &RawFrame) -> MessageType {
    let bytes = frame.as_bytes();
    let trimmed = bytes.strip_suffix(&[0x1e]).unwrap_or(bytes);
    if let Ok(text) = std::str::from_utf8(trimmed) {
        if let Ok(msg) = decode_json(text) {
            return match msg {
                InboundMessage::Invocation(_) => MessageType::Invocation,
                InboundMessage::StreamItem { .. } => MessageType::StreamItem,
                InboundMessage::Completion { .. } => MessageType::Completion,
                InboundMessage::StreamInvocation(_) => MessageType::StreamInvocation,
                InboundMessage::CancelInvocation { .. } => MessageType::CancelInvocation,
                InboundMessage::Ping => MessageType::Ping,
                InboundMessage::Close { .. } => MessageType::Close,
                InboundMessage::Ack { .. } => MessageType::Ack,
                InboundMessage::Sequence { .. } => MessageType::Sequence,
                InboundMessage::Other(_) => MessageType::Ping,
            };
        }
    }
    MessageType::Ping
}

impl FrameSink for StatefulFrameSink {
    fn send_frame<'a>(&'a self, frame: RawFrame) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let mut guard = self.state.lock().await;
            if guard.protocol.is_some() {
                let msg_type = classify_json_outbound(&frame);
                if is_trackable(msg_type) {
                    let serialized = match &frame {
                        RawFrame::Text(s) => SerializedFrame::Text(bytes::Bytes::from(s.clone())),
                        RawFrame::Binary(b) => SerializedFrame::Text(bytes::Bytes::from(b.clone())),
                    };
                    let _ = guard.buffer.track(msg_type, serialized);
                }
            }
            if guard.paused {
                return Ok(());
            }
            if self.inner.send_frame(frame).await.is_err() {
                guard.paused = true;
            }
            Ok(())
        })
    }

    fn close<'a>(&'a self, code: u16, reason: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.close(code, reason)
    }
}

#[derive(Default)]
struct ResilientState {
    sockets: Mutex<HashMap<u64, Arc<TcpAbortHandle>>>,
    token_sockets: Mutex<HashMap<String, u64>>,
    conn_tokens: Mutex<HashMap<String, String>>,
    stateful_sinks: Mutex<HashMap<String, Arc<StatefulFrameSink>>>,
    rust_cycles: Mutex<VecDeque<RustCycleEvent>>,
    note_seq: AtomicU32,
}

impl ResilientState {
    fn next_note_seq(&self) -> u32 {
        self.note_seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn record_rust_cycle(&self, ev: RustCycleEvent) {
        let mut guard = self.rust_cycles.lock().expect("rust_cycles");
        guard.push_front(ev);
        while guard.len() > 30 {
            guard.pop_back();
        }
    }

    fn rust_cycles(&self) -> Vec<RustCycleEvent> {
        self.rust_cycles
            .lock()
            .expect("rust_cycles")
            .iter()
            .cloned()
            .collect()
    }
    fn register_socket(&self, id: u64, handle: Arc<TcpAbortHandle>) {
        self.sockets.lock().expect("sockets").insert(id, handle);
    }

    fn unregister_socket(&self, id: u64) {
        self.sockets.lock().expect("sockets").remove(&id);
    }

    fn bind_token_socket(&self, token: &str, socket_id: u64) {
        self.token_sockets
            .lock()
            .expect("token_sockets")
            .insert(token.to_string(), socket_id);
    }

    fn remember_conn_token(&self, conn_id: &str, token: String) {
        self.conn_tokens
            .lock()
            .expect("conn_tokens")
            .insert(conn_id.to_string(), token);
    }

    fn register_stateful_sink(&self, token: &str, sink: Arc<StatefulFrameSink>) {
        self.stateful_sinks
            .lock()
            .expect("stateful_sinks")
            .insert(token.to_string(), sink);
    }

    async fn pause_stateful_sink(&self, token: &str) {
        let sink = self
            .stateful_sinks
            .lock()
            .expect("stateful_sinks")
            .get(token)
            .cloned();
        if let Some(sink) = sink {
            sink.pause_for_resume().await;
        }
    }

    fn abort_connection_socket(&self, conn_id: &str) {
        let token = self
            .conn_tokens
            .lock()
            .expect("conn_tokens")
            .get(conn_id)
            .cloned();
        let socket_id = token.as_deref().and_then(|t| {
            self.token_sockets
                .lock()
                .expect("token_sockets")
                .get(t)
                .copied()
        });
        if let Some(id) = socket_id {
            if let Some(handle) = self.sockets.lock().expect("sockets").get(&id).cloned() {
                log::info!(
                    "resilient-server: severing TCP socket #{id} for connection '{conn_id}'"
                );
                handle.abort();
            }
        }
    }
}

pub struct ResilientHub {
    state: Arc<ResilientState>,
    hub_context: HubContext<ResilientHub>,
}

impl ResilientHub {
    fn new(state: Arc<ResilientState>, hub_context: HubContext<ResilientHub>) -> Self {
        Self { state, hub_context }
    }
}

impl Hub for ResilientHub {}

#[hub]
impl ResilientHub {
    #[hub_method("ConnectionInfo")]
    pub fn connection_info(&self, ctx: &HubCallerContext) -> String {
        ctx.connection_id().to_string()
    }

    #[hub_method("Ping")]
    pub fn ping(&self, seq: u32) -> u32 {
        seq
    }

    #[hub_method("ScheduleNotifications")]
    pub fn schedule_notifications(
        &self,
        ctx: &HubCallerContext,
        batch: String,
        count: u32,
        delay_ms: u64,
    ) {
        let conn_id = ctx.connection_id().to_string();
        let hub_context = self.hub_context.clone();
        tokio::spawn(async move {
            for sequence in 1..=count {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                let event = ServerEvent {
                    batch: batch.clone(),
                    sequence,
                };
                if let Ok(arg) = EncodedArg::from_serialize(&event) {
                    let _ = hub_context
                        .clients()
                        .client(conn_id.clone())
                        .send_core("ServerEvent", &[arg])
                        .await;
                }
            }
        });
    }

    #[hub_method("SimulateNetworkDrop")]
    pub fn simulate_network_drop(&self, ctx: &HubCallerContext) {
        let conn_id = ctx.connection_id().to_string();
        let state = self.state.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            state.abort_connection_socket(&conn_id);
        });
    }

    #[hub_method("SendMessage")]
    pub async fn send_message(
        &self,
        ctx: &HubCallerContext,
        text: String,
    ) -> Result<ServerEvent, ServerError> {
        let seq = self.state.next_note_seq();
        let event = ServerEvent {
            batch: format!("msg: {text}"),
            sequence: seq,
        };
        let arg = EncodedArg::from_serialize(&event)?;
        let _ = self
            .hub_context
            .clients()
            .client(ctx.connection_id().to_string())
            .send_core("ServerEvent", &[arg])
            .await;
        Ok(event)
    }

    #[hub_method("ReportRustCycle")]
    pub async fn report_rust_cycle(
        &self,
        phase: String,
        connection_id: String,
        detail: String,
    ) -> Result<(), ServerError> {
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let ev = RustCycleEvent {
            phase,
            connection_id,
            detail,
            timestamp_ms,
        };
        self.state.record_rust_cycle(ev.clone());
        let arg = EncodedArg::from_serialize(&ev)?;
        let _ = self
            .hub_context
            .clients()
            .all()
            .send_core("RustClientLog", &[arg])
            .await;
        Ok(())
    }

    #[hub_method("GetRustHistory")]
    pub fn get_rust_history(&self) -> Vec<RustCycleEvent> {
        self.state.rust_cycles()
    }
}

fn action_message_type(action: &ServerAction) -> Option<MessageType> {
    match action {
        ServerAction::InvokeHub { .. } => Some(MessageType::Invocation),
        ServerAction::StartServerStream { .. } => Some(MessageType::StreamInvocation),
        ServerAction::PushClientStreamItem { .. } => Some(MessageType::StreamItem),
        ServerAction::CompleteClientStream { .. } | ServerAction::ResolveClientResult { .. } => {
            Some(MessageType::Completion)
        }
        ServerAction::CancelInvocation { .. } => Some(MessageType::CancelInvocation),
        _ => None,
    }
}

struct StatefulHubHandler {
    dispatcher: Arc<dyn HubDispatcher>,
    lifetime: Arc<dyn HubLifetimeManager>,
    protocol_resolver: Arc<DefaultHubProtocolResolver>,
    user_id_provider: Arc<dyn UserIdProvider>,
    options: HubOptions,
    state: Arc<ResilientState>,
}

impl ConnectionHandler for StatefulHubHandler {
    fn on_connected<'a>(
        &'a self,
        mut connection: TransportConnectionContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let clock = SystemClock;
            let conn_id = connection.connection_id.clone();
            let conn_token = connection
                .features
                .get::<HttpContextFeature>()
                .and_then(|http| http.query.get("id").cloned());
            if let Some(ref token) = conn_token {
                self.state.remember_conn_token(&conn_id, token.clone());
            }

            let stateful_sink = if connection.use_stateful_reconnect {
                let sink = Arc::new(StatefulFrameSink::new(
                    connection.sink.clone(),
                    self.options.stateful_reconnect_buffer_size,
                ));
                if let Some(ref token) = conn_token {
                    self.state.register_stateful_sink(token, sink.clone());
                }
                Some(sink)
            } else {
                None
            };
            let effective_sink: Arc<dyn FrameSink> = match &stateful_sink {
                Some(s) => s.clone(),
                None => connection.sink.clone(),
            };

            let hub_conn = Arc::new(
                HubConnectionContext::new(
                    conn_id.clone(),
                    effective_sink,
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
                ConnectionSnapshot::new(conn_id, clock.now_epoch_ms()),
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
                    if let (Some(ref s), Some(msg_type)) =
                        (&stateful_sink, action_message_type(&action))
                    {
                        if !s.should_process_inbound(msg_type).await {
                            continue;
                        }
                    }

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

                if let Some(ref s) = stateful_sink {
                    s.maybe_send_ack().await;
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

fn parse_query_id(query: Option<&str>) -> Option<String> {
    let raw = query?;
    for pair in raw.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k.eq_ignore_ascii_case("id") {
                return Some(v.to_string());
            }
        }
    }
    None
}

async fn socket_tracking_middleware(
    axum::extract::State(state): axum::extract::State<Arc<ResilientState>>,
    req: Request,
    next: Next,
) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_ascii_lowercase();
    let is_ws = is_websocket_upgrade_headers(method.as_str(), req.headers(), None);
    if is_ws {
        if let Some(token) = parse_query_id(req.uri().query()) {
            state.pause_stateful_sink(&token).await;
            if let Some(sock) = req.extensions().get::<TcpSocketId>() {
                state.bind_token_socket(&token, sock.0);
            }
        }
    }

    let mut resp = next.run(req).await;

    if method == Method::POST && path.ends_with("/negotiate") && resp.status() == StatusCode::OK {
        let (parts, body) = resp.into_parts();
        if let Ok(collected) = body.collect().await {
            let bytes = collected.to_bytes();
            if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                if let (Some(cid), Some(tok)) = (
                    val.get("connectionId").and_then(|v| v.as_str()),
                    val.get("connectionToken").and_then(|v| v.as_str()),
                ) {
                    state.remember_conn_token(cid, tok.to_string());
                }
            }
            resp = Response::from_parts(parts, Body::from(bytes));
        } else {
            resp = Response::from_parts(parts, Body::empty());
        }
    }

    resp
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
            .body(Body::from(bytes))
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

    let state = Arc::new(ResilientState::default());
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub_context = HubContext::<ResilientHub>::new(lifetime.clone());
    let hub = Arc::new(ResilientHub::new(state.clone(), hub_context));
    let descriptor = Arc::new(ResilientHub::build_hub_descriptor(
        "ResilientHub",
        hub.clone(),
    )?);

    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub);

    let activator_state = state.clone();
    let activator_lifetime = lifetime.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        ResilientHub::new(
            activator_state.clone(),
            HubContext::<ResilientHub>::new(activator_lifetime.clone()),
        )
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

    let handler: Arc<dyn ConnectionHandler> = Arc::new(StatefulHubHandler {
        dispatcher,
        lifetime,
        protocol_resolver: Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        user_id_provider: Arc::new(DefaultUserIdProvider),
        options: hub_options,
        state: state.clone(),
    });

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(SystemClock),
    ));
    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });

    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));

    let mut stateful_opts = HttpConnectionDispatcherOptions::new();
    stateful_opts.allow_stateful_reconnects = true;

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
                    "hubs": ["/resilient", "/standard"],
                    "ui": "/"
                }))
            }),
        )
        .merge(static_router)
        .map_connection_handler(
            "/resilient",
            http_dispatcher.clone(),
            handler.clone(),
            stateful_opts,
        )
        .map_connection_handler(
            "/standard",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            socket_tracking_middleware,
        ));

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!("resilient-server listening on http://{bound} (UI: /, hubs: /resilient, /standard)");

    let next_socket_id = Arc::new(AtomicU64::new(1));
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            _ = &mut ctrl_c => break,
            accept = listener.accept() => {
                let Ok((stream, _peer)) = accept else {
                    break;
                };
                let socket_id = next_socket_id.fetch_add(1, Ordering::SeqCst);
                let abort_handle = Arc::new(TcpAbortHandle::new());
                state.register_socket(socket_id, abort_handle.clone());
                let abortable = AbortableTcpStream::new(stream, socket_id, abort_handle, state.clone());
                let conn_app = app.clone().layer(middleware::from_fn(move |mut req: Request, next: Next| async move {
                    req.extensions_mut().insert(TcpSocketId(socket_id));
                    next.run(req).await
                }));
                let svc = TowerToHyperService::new(conn_app);
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(abortable), svc)
                        .with_upgrades()
                        .await;
                });
            }
        }
    }

    Ok(())
}
