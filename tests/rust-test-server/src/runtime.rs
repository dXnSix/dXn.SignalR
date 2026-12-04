use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use dxn_signalr_protocol::{
    decode_json, decode_messagepack, decode_varint, BoxFuture, HubProtocolKind, InboundMessage,
    MessageType, OutboundMessage, OwnedCompletionOutcome, OwnedPayload, SerializedFrame,
    StatefulMessageBuffer, TransferFormat,
};
use dxn_signalr_server::{
    CancellationToken, Clock, ConnectionHandler, ConnectionMachine, ConnectionSnapshot,
    DefaultHubLifetimeManager, DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg,
    FrameSink, HubConnectionContext, HubDispatcher, HubLifetimeManager, HubOptions,
    HubProtocolResolver, InherentKeepAliveFeature, RawFrame, ReturnTypeDescriptor, ServerAction,
    ServerError, ServerHubMessage, SystemClock, TransportConnectionContext, UserIdProvider,
};
use futures_channel::mpsc;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::Mutex as AsyncMutex;

use crate::state::TestState;

/// Lifetime manager wrapper that delegates to [`DefaultHubLifetimeManager`] while recording
/// tracked connections and disconnect counts into [`TestState`].
pub struct TrackingLifetimeManager {
    inner: Arc<DefaultHubLifetimeManager>,
    state: TestState,
}

impl TrackingLifetimeManager {
    pub fn new(state: TestState) -> Self {
        Self {
            inner: Arc::new(DefaultHubLifetimeManager::new()),
            state,
        }
    }
}

impl HubLifetimeManager for TrackingLifetimeManager {
    fn on_connected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.state.track_connected(conn.clone());
        self.inner.on_connected(conn)
    }

    fn on_disconnected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.on_disconnected(conn)
    }

    fn send_all<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.send_all(method, args)
    }

    fn send_all_except<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.send_all_except(method, args, excluded)
    }

    fn send_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.send_connection(conn_id, method, args)
    }

    fn send_connections<'a>(
        &'a self,
        conn_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.send_connections(conn_ids, method, args)
    }

    fn send_group<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.send_group(group, method, args)
    }

    fn send_group_except<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.send_group_except(group, method, args, excluded)
    }

    fn send_groups<'a>(
        &'a self,
        groups: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.send_groups(groups, method, args)
    }

    fn send_user<'a>(
        &'a self,
        user_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.send_user(user_id, method, args)
    }

    fn send_users<'a>(
        &'a self,
        user_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.send_users(user_ids, method, args)
    }

    fn add_to_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.add_to_group(conn_id, group)
    }

    fn remove_from_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner.remove_from_group(conn_id, group)
    }

    fn invoke_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        self.inner.invoke_connection(conn_id, method, args)
    }

    fn set_connection_result<'a>(
        &'a self,
        conn_id: &'a str,
        invocation_id: &'a str,
        outcome: OwnedCompletionOutcome,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        self.inner
            .set_connection_result(conn_id, invocation_id, outcome)
    }

    fn try_get_return_type(&self, invocation_id: &str) -> Option<ReturnTypeDescriptor> {
        self.inner.try_get_return_type(invocation_id)
    }
}

struct StatefulBufferState {
    protocol: Option<HubProtocolKind>,
    buffer: StatefulMessageBuffer,
    received_count: u64,
    last_acked_received: u64,
    paused: bool,
}

/// Outbound [`FrameSink`] wrapper that buffers trackable frames for Stateful Reconnect replay and
/// emits `Sequence` / `Ack` messages on resume.
pub struct StatefulFrameSink {
    inner: Arc<dyn FrameSink>,
    state: Arc<AsyncMutex<StatefulBufferState>>,
}

impl StatefulFrameSink {
    fn new(inner: Arc<dyn FrameSink>, buffer_limit: usize) -> Self {
        let buffer = StatefulMessageBuffer::new(buffer_limit.max(1024))
            .unwrap_or_else(|_| StatefulMessageBuffer::new(100_000).expect("valid buffer size"));
        Self {
            inner,
            state: Arc::new(AsyncMutex::new(StatefulBufferState {
                protocol: None,
                buffer,
                received_count: 0,
                last_acked_received: 0,
                paused: false,
            })),
        }
    }

    /// Pauses live outbound writes until the resumed transport delivers the peer's `Sequence`
    /// frame and [`Self::on_sequence`] flushes the server's `Sequence` + buffered replay frames.
    pub async fn pause_for_resume(&self) {
        let mut guard = self.state.lock().await;
        guard.paused = true;
    }

    async fn set_protocol(&self, protocol: HubProtocolKind) {
        let mut guard = self.state.lock().await;
        guard.protocol = Some(protocol);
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
        let mut guard = self.state.lock().await;
        let _ = guard.buffer.acknowledge(sequence_id);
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

        let mut send_failed = false;
        for frame in frames {
            if self.inner.send_frame(frame).await.is_err() {
                send_failed = true;
                break;
            }
        }
        guard.paused = send_failed;
        Ok(())
    }

    async fn maybe_send_ack(&self) {
        let mut guard = self.state.lock().await;
        if guard.paused {
            return;
        }
        if guard.received_count > guard.last_acked_received {
            let seq = guard.received_count;
            let proto = guard.protocol.unwrap_or(HubProtocolKind::Json);
            if let Ok(m) = OutboundMessage::ack(proto, seq) {
                if self
                    .inner
                    .send_frame(serialized_to_raw(m.frame))
                    .await
                    .is_ok()
                {
                    guard.last_acked_received = seq;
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
        SerializedFrame::Binary(b) => RawFrame::Binary(b.to_vec()),
    }
}

fn classify_outbound_message_type(protocol: HubProtocolKind, frame: &RawFrame) -> MessageType {
    match protocol {
        HubProtocolKind::Json => {
            let bytes = frame.as_bytes();
            let trimmed = bytes.strip_suffix(&[0x1e]).unwrap_or(bytes);
            if let Ok(text) = std::str::from_utf8(trimmed) {
                if let Ok(msg) = decode_json(text) {
                    return inbound_to_message_type(&msg);
                }
            }
            MessageType::Ping
        }
        HubProtocolKind::MessagePack => {
            let bytes = frame.as_bytes();
            if let Ok((len, prefix)) = decode_varint(bytes) {
                if let Some(payload) = bytes.get(prefix..prefix.saturating_add(len)) {
                    if let Ok(msg) = decode_messagepack(payload) {
                        return inbound_to_message_type(&msg);
                    }
                }
            }
            MessageType::Ping
        }
    }
}

fn inbound_to_message_type(msg: &InboundMessage<'_>) -> MessageType {
    match msg {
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
    }
}

impl FrameSink for StatefulFrameSink {
    fn send_frame<'a>(&'a self, frame: RawFrame) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let mut guard = self.state.lock().await;
            if let Some(proto) = guard.protocol {
                let msg_type = classify_outbound_message_type(proto, &frame);
                if is_trackable(msg_type) {
                    let serialized = match &frame {
                        RawFrame::Text(s) => SerializedFrame::Text(bytes::Bytes::from(s.clone())),
                        RawFrame::Binary(b) => {
                            SerializedFrame::Binary(bytes::Bytes::from(b.clone()))
                        }
                    };
                    let _ = guard.buffer.track(msg_type, serialized);
                }
            }
            if guard.paused {
                return Ok(());
            }
            // If the underlying transport sink fails while swapping during stateful reconnect,
            // pause live writes until `on_sequence` replays Sequence + buffered frames.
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

/// Tokio-concurrent [`ConnectionHandler`] wrapping [`ConnectionMachine`], [`HubDispatcher`],
/// [`HubLifetimeManager`], keep-alive / timeout ticks, and stateful reconnect replay.
pub struct TokioHubHandler {
    dispatcher: Arc<dyn HubDispatcher>,
    lifetime_manager: Arc<dyn HubLifetimeManager>,
    protocol_resolver: Arc<DefaultHubProtocolResolver>,
    user_id_provider: Arc<dyn UserIdProvider>,
    options: HubOptions,
    state: TestState,
}

impl TokioHubHandler {
    pub fn new(
        dispatcher: Arc<dyn HubDispatcher>,
        lifetime_manager: Arc<dyn HubLifetimeManager>,
        options: HubOptions,
        state: TestState,
    ) -> Self {
        Self {
            dispatcher,
            lifetime_manager,
            protocol_resolver: Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            user_id_provider: Arc::new(DefaultUserIdProvider),
            options,
            state,
        }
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

impl ConnectionHandler for TokioHubHandler {
    fn on_connected<'a>(
        &'a self,
        mut connection: TransportConnectionContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let clock = SystemClock;
            let now_ms = clock.now_epoch_ms();
            let connection_id = connection.connection_id.clone();

            let connection_token = connection
                .features
                .get::<dxn_signalr_server::HttpContextFeature>()
                .and_then(|http| http.query.get("id").cloned());
            if let Some(ref token) = connection_token {
                self.state
                    .remember_connection_token(&connection_id, token.clone());
            }

            let stateful_sink = if connection.use_stateful_reconnect {
                let sink = Arc::new(StatefulFrameSink::new(
                    connection.sink.clone(),
                    self.options.stateful_reconnect_buffer_size,
                ));
                self.state.register_stateful_sink(
                    &connection_id,
                    connection_token.as_deref(),
                    sink.clone(),
                );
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
                    connection_id.clone(),
                    effective_sink.clone(),
                    self.options.to_connection_options(),
                )
                .with_features(connection.features.clone()),
            );
            hub_conn.set_user(connection.user.clone());
            let user_id = self.user_id_provider.get_user_id(&hub_conn);
            hub_conn.set_user_identifier(user_id);

            let abort_target = hub_conn.clone();
            connection.connection_aborted.register(move || {
                abort_target.abort();
            });

            // Long Polling has inherent keep-alive: disable client_timeout_interval on the machine.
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
                ConnectionSnapshot::new(connection_id.clone(), now_ms),
                machine_opts,
            );

            // Dedicated sequential worker for ordinary unary calls so FIFO ordering is preserved
            // while inbound frames (client results, upload stream items, cancels, acks) never block.
            let (mut unary_tx, mut unary_rx) = mpsc::channel::<ServerAction>(128);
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
            let closed_cleanly = Arc::new(AtomicBool::new(false));

            let mut tick_interval = tokio::time::interval(Duration::from_millis(200));
            tick_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            while !connection.connection_aborted.is_cancelled()
                && !hub_conn.connection_aborted().is_cancelled()
            {
                tokio::select! {
                    biased;
                    maybe_frame = connection.inbound.next() => {
                        let Some(frame) = maybe_frame else {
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
                                        ServerError::UnsupportedProtocol(
                                            kind.protocol_name().to_string(),
                                        )
                                    })?;
                                hub_conn.set_protocol(proto);
                            }
                        }

                        let mut should_break = false;
                        for action in actions {
                            // Deduplicate replayed inbound messages on stateful reconnect.
                            if let (Some(ref s), Some(msg_type)) =
                                (&stateful_sink, action_message_type(&action))
                            {
                                if !s.should_process_inbound(msg_type).await {
                                    continue;
                                }
                            }

                            let is_persist_after_handshake = matches!(action, ServerAction::PersistSnapshot)
                                && !lifetime_connected
                                && machine.snapshot().handshake_completed;

                            match action {
                                ServerAction::CloseConnection {
                                    error,
                                    send_close_frame,
                                    ..
                                } => {
                                    if error.is_none() {
                                        self.state.count_client_close();
                                    }
                                    if let Some(frame) = send_close_frame {
                                        let _ = hub_conn.sink().send_frame(frame).await;
                                    }
                                    if let Some(err_text) = error {
                                        disconnect_error = Some(ServerError::Internal(err_text));
                                    }
                                    closed_cleanly.store(true, Ordering::SeqCst);
                                    should_break = true;
                                    break;
                                }
                                ServerAction::SendFrame(frame) => {
                                    let _ = hub_conn.sink().send_frame(frame).await;
                                }
                                ServerAction::PersistSnapshot => {
                                    if is_persist_after_handshake {
                                        lifetime_connected = true;
                                        if let Err(err) =
                                            self.lifetime_manager.on_connected(hub_conn.clone()).await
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
                                                error: Some(err.wire_message(
                                                    self.options.detailed_errors_enabled(),
                                                )),
                                                allow_reconnect: false,
                                            };
                                            let _ = hub_conn
                                                .write_message(&close_msg, &CancellationToken::none())
                                                .await;
                                            hub_conn.abort();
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
                                ServerAction::StartServerStream { .. } => {
                                    // Register any upload stream_ids and active server-stream
                                    // cancellation tracking synchronously before spawning so
                                    // coalesced PushClientStreamItem / CancelInvocation actions
                                    // never race ahead of registration.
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
                                    let _ = unary_tx.send(action).await;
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
                    _ = tick_interval.tick() => {
                        if let Some(ref s) = stateful_sink {
                            s.maybe_send_ack().await;
                        }
                        if let Ok(tick_actions) = machine.step_tick(clock.now_epoch_ms()) {
                            let mut timed_out = false;
                            for action in tick_actions {
                                match action {
                                    ServerAction::SendFrame(frame) => {
                                        let _ = hub_conn.sink().send_frame(frame).await;
                                    }
                                    ServerAction::CloseConnection {
                                        error,
                                        send_close_frame,
                                        ..
                                    } => {
                                        if let Some(frame) = send_close_frame {
                                            let _ = hub_conn.sink().send_frame(frame).await;
                                        }
                                        if let Some(err_text) = error {
                                            disconnect_error = Some(ServerError::Internal(err_text));
                                        }
                                        hub_conn.abort();
                                        timed_out = true;
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                            if timed_out {
                                break;
                            }
                        }
                    }
                }
            }

            drop(unary_tx);
            let _ = tokio::time::timeout(Duration::from_millis(250), unary_worker).await;

            if !closed_cleanly.load(Ordering::SeqCst) {
                if let Ok(eof_actions) = machine.step_disconnect(clock.now_epoch_ms()) {
                    for action in eof_actions {
                        if let ServerAction::CloseConnection {
                            error,
                            send_close_frame,
                            ..
                        } = action
                        {
                            if let Some(frame) = send_close_frame {
                                let _ = hub_conn.sink().send_frame(frame).await;
                            }
                            if disconnect_error.is_none() {
                                if let Some(err_text) = error {
                                    disconnect_error = Some(ServerError::Internal(err_text));
                                }
                            }
                        }
                    }
                }
            }

            self.state
                .unregister_stateful_sink(&connection_id, connection_token.as_deref());
            let err_text = disconnect_error.as_ref().map(ToString::to_string);
            self.state
                .track_disconnected(&connection_id, err_text.as_deref());

            if hub_connected {
                let _ = self
                    .dispatcher
                    .on_disconnected(hub_conn.clone(), disconnect_error)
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

pub fn format_transfer_format(format: TransferFormat) -> &'static str {
    match format {
        TransferFormat::Text => "Text",
        TransferFormat::Binary => "Binary",
    }
}
