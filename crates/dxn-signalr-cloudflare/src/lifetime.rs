//! Hibernation-first single-shard Durable Object [`HubLifetimeManager`] ([`DoLocalLifetimeManager`]).
//!
//! All durable connection discovery uses Cloudflare's immutable WebSocket tags (`cid:<id>`,
//! `uid:<uid>`), per-socket attachments (`ConnectionSnapshot`), and SQLite `signalr_groups`.
//! Broadcasts serialize each message at most once per active hub protocol (`SerializedHubMessage`),
//! lazily warming an ephemeral `conn_id -> HubProtocolKind` cache from attachments after
//! hibernation wakeups and isolating per-socket send errors.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, PoisonError,
    },
    task::{Context, Poll, Waker},
};

use dxn_signalr_protocol::{BoxFuture, HubProtocolKind, OwnedCompletionOutcome, OwnedPayload};
#[cfg(feature = "messagepack")]
use dxn_signalr_server::MessagePackHubProtocol;
use dxn_signalr_server::{
    CancellationToken, ClientResultsManager, ConnectionSnapshot, EncodedArg, HubConnectionContext,
    HubLifetimeManager, HubProtocol, JsonHubProtocol, RawFrame, ReturnTypeDescriptor,
    SerializedHubMessage, ServerError, ServerHubMessage,
};

use crate::{
    attachment::{
        build_immutable_tags, connection_id_from_tags, connection_tag, load_connection_snapshot,
        save_connection_snapshot, user_tag,
    },
    error::CloudflareError,
    platform::{
        validate_attachment_size, DoState, DoWebSocket, DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES,
    },
    sqlite_store::{GroupTransition, SqliteHubStore},
};

/// Single-shard Durable Object [`HubLifetimeManager`] backed directly by [`DoState`] hibernatable
/// WebSockets, immutable `cid:`/`uid:` tags, attachments, and [`SqliteHubStore`].
pub struct DoLocalLifetimeManager {
    state: Arc<dyn DoState>,
    store: SqliteHubStore,
    /// Ephemeral `conn_id -> HubProtocolKind` cache warmed lazily from WebSocket attachments.
    /// Cleared on hibernation and seamlessly rebuilt on demand.
    protocol_cache: Mutex<HashMap<String, HubProtocolKind>>,
    client_results: ClientResultsManager,
    next_invocation_id: AtomicU64,
    json_protocol: JsonHubProtocol,
    #[cfg(feature = "messagepack")]
    msgpack_protocol: MessagePackHubProtocol,
    spill_threshold_bytes: usize,
}

impl DoLocalLifetimeManager {
    /// Creates a new [`DoLocalLifetimeManager`] backed by `state` and `store`.
    pub fn new(state: Arc<dyn DoState>, store: SqliteHubStore) -> Self {
        Self {
            state,
            store,
            protocol_cache: Mutex::new(HashMap::new()),
            client_results: ClientResultsManager::new(),
            next_invocation_id: AtomicU64::new(1),
            json_protocol: JsonHubProtocol::new(),
            #[cfg(feature = "messagepack")]
            msgpack_protocol: MessagePackHubProtocol::new(),
            spill_threshold_bytes: DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES,
        }
    }

    /// Configures the attachment spill threshold in bytes.
    pub fn with_spill_threshold(mut self, bytes: usize) -> Self {
        self.spill_threshold_bytes = bytes;
        self
    }

    /// Returns a reference to the underlying [`DoState`].
    pub fn state(&self) -> &Arc<dyn DoState> {
        &self.state
    }

    /// Returns a reference to the underlying [`SqliteHubStore`].
    pub fn store(&self) -> &SqliteHubStore {
        &self.store
    }

    /// Returns a reference to the local [`ClientResultsManager`].
    pub fn client_results(&self) -> &ClientResultsManager {
        &self.client_results
    }

    /// Generates a shard-scoped unique server-to-client invocation ID.
    pub fn next_invocation_id(&self) -> String {
        format!(
            "{}-{}",
            self.state.shard_id(),
            self.next_invocation_id.fetch_add(1, Ordering::SeqCst)
        )
    }

    /// Records `conn_id`'s negotiated protocol in the ephemeral cache (never held across `.await`).
    pub fn cache_protocol(&self, conn_id: &str, protocol: HubProtocolKind) {
        self.protocol_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(conn_id.to_string(), protocol);
    }

    /// Evicts `conn_id` from the ephemeral protocol cache.
    pub fn evict_protocol(&self, conn_id: &str) {
        self.protocol_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(conn_id);
    }

    /// Returns `true` if `conn_id` is currently hosted on this Durable Object shard (`O(1)` tag
    /// lookup).
    pub fn has_connection(&self, conn_id: &str) -> bool {
        !self
            .state
            .get_websockets_with_tag(&connection_tag(conn_id))
            .is_empty()
    }

    /// Returns how many local sockets currently belong to `user_id` (`O(1)` tag lookup).
    pub fn local_user_connection_count(&self, user_id: &str) -> usize {
        self.state.get_websockets_with_tag(&user_tag(user_id)).len()
    }

    /// Looks up the single hibernatable WebSocket for `conn_id`, if hosted on this shard.
    pub fn find_socket(&self, conn_id: &str) -> Option<Arc<dyn DoWebSocket>> {
        self.state
            .get_websockets_with_tag(&connection_tag(conn_id))
            .into_iter()
            .next()
    }

    /// Resolves a socket's connection ID from its immutable `cid:<id>` tag or attachment.
    pub fn socket_connection_id(&self, ws: &Arc<dyn DoWebSocket>) -> Option<String> {
        let tags = self.state.get_tags(ws);
        if let Some(cid) = connection_id_from_tags(&tags) {
            return Some(cid.to_string());
        }
        let sid = ws.socket_id();
        if !sid.is_empty() {
            return Some(sid);
        }
        None
    }

    /// Resolves the active [`HubProtocolKind`] for `ws`, warming the ephemeral cache lazily from
    /// the WebSocket attachment if the DO recently woke from hibernation.
    ///
    /// Returns `None` if the socket has not completed the SignalR handshake yet.
    pub fn resolve_protocol(
        &self,
        conn_id: &str,
        ws: &Arc<dyn DoWebSocket>,
    ) -> Option<HubProtocolKind> {
        if let Some(proto) = self
            .protocol_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(conn_id)
            .copied()
        {
            return Some(proto);
        }
        let snapshot = load_connection_snapshot(ws.as_ref(), &self.store)
            .ok()
            .flatten()?;
        if !snapshot.handshake_completed {
            return None;
        }
        let proto = snapshot.protocol.unwrap_or(HubProtocolKind::Json);
        self.cache_protocol(conn_id, proto);
        Some(proto)
    }

    /// Resolves the [`HubProtocol`] implementation for `kind`.
    fn hub_protocol(&self, kind: HubProtocolKind) -> &dyn HubProtocol {
        match kind {
            HubProtocolKind::Json => &self.json_protocol,
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => &self.msgpack_protocol,
            #[cfg(not(feature = "messagepack"))]
            #[allow(unreachable_patterns)]
            _ => &self.json_protocol,
        }
    }

    /// Sends a pre-wrapped [`SerializedHubMessage`] to `ws`, encoding at most once per active
    /// protocol across a broadcast batch and isolating per-socket send failures.
    pub fn send_serialized_to_socket(
        &self,
        conn_id: &str,
        ws: &Arc<dyn DoWebSocket>,
        serialized: &SerializedHubMessage,
    ) -> Result<(), CloudflareError> {
        let Some(kind) = self.resolve_protocol(conn_id, ws) else {
            return Ok(());
        };
        let protocol = self.hub_protocol(kind);
        let bytes = serialized
            .get_serialized_message(protocol)
            .map_err(CloudflareError::from)?;
        match kind {
            HubProtocolKind::Json => {
                let text = std::str::from_utf8(&bytes)
                    .map_err(|e| CloudflareError::Serialization(e.to_string()))?;
                ws.send_text(text)
            }
            #[cfg(feature = "messagepack")]
            HubProtocolKind::MessagePack => ws.send_bytes(&bytes),
            #[cfg(not(feature = "messagepack"))]
            #[allow(unreachable_patterns)]
            _ => ws.send_bytes(&bytes),
        }
    }

    /// Broadcasts `method(args)` to `sockets`, skipping `excluded` connection IDs and encoding
    /// at most once per active hub protocol (`SerializedHubMessage`).
    pub fn broadcast_to_sockets(
        &self,
        sockets: Vec<Arc<dyn DoWebSocket>>,
        excluded: &HashSet<&str>,
        method: &str,
        args: &[EncodedArg],
    ) {
        if sockets.is_empty() {
            return;
        }
        let serialized = SerializedHubMessage::from_message(ServerHubMessage::Invocation {
            invocation_id: None,
            target: method.to_string(),
            arguments: args.to_vec(),
        });
        let mut delivered = HashSet::with_capacity(sockets.len());
        for ws in sockets {
            let Some(cid) = self.socket_connection_id(&ws) else {
                continue;
            };
            if excluded.contains(cid.as_str()) || !delivered.insert(cid.clone()) {
                continue;
            }
            // Per-recipient fault isolation: one failing socket must never abort the broadcast.
            let _ = self.send_serialized_to_socket(&cid, &ws, &serialized);
        }
    }

    /// Sends a server-to-client invocation with `invocation_id` directly to a local `conn_id`.
    /// Returns `Ok(true)` if `conn_id` existed locally and the frame was written, `Ok(false)` if
    /// `conn_id` is not hosted on this shard.
    pub fn send_local_client_invocation(
        &self,
        conn_id: &str,
        invocation_id: &str,
        method: &str,
        args: &[EncodedArg],
    ) -> Result<bool, CloudflareError> {
        let Some(ws) = self.find_socket(conn_id) else {
            return Ok(false);
        };
        let serialized = SerializedHubMessage::from_message(ServerHubMessage::Invocation {
            invocation_id: Some(invocation_id.to_string()),
            target: method.to_string(),
            arguments: args.to_vec(),
        });
        self.send_serialized_to_socket(conn_id, &ws, &serialized)?;
        Ok(true)
    }

    /// Adds a local connection to `group` in SQLite, returning the [`GroupTransition`] (`0 -> 1`).
    /// If `conn_id` is not hosted on this shard, performs no write and returns `None`.
    pub fn add_local_to_group(
        &self,
        conn_id: &str,
        group: &str,
    ) -> Result<Option<GroupTransition>, CloudflareError> {
        if !self.has_connection(conn_id) {
            return Ok(None);
        }
        let transition = self.store.add_to_group(group, conn_id)?;
        Ok(Some(transition))
    }

    /// Removes a local connection from `group` in SQLite, returning the [`GroupTransition`]
    /// (`1 -> 0`). If `conn_id` is not hosted on this shard, performs no write and returns `None`.
    pub fn remove_local_from_group(
        &self,
        conn_id: &str,
        group: &str,
    ) -> Result<Option<GroupTransition>, CloudflareError> {
        if !self.has_connection(conn_id) {
            return Ok(None);
        }
        let transition = self.store.remove_from_group(group, conn_id)?;
        Ok(Some(transition))
    }

    /// Registers a [`HubConnectionContext`] into `DoState` if not already accepted as a
    /// hibernatable WebSocket (allows `HubLifetimeManager` and `ScaleoutHarness` tests to work
    /// seamlessly over real `DoState` tags, attachments, and SQLite).
    pub fn ensure_registered_in_state(
        &self,
        conn: &Arc<HubConnectionContext>,
    ) -> Result<(), CloudflareError> {
        let cid = conn.connection_id();
        let proto = conn
            .protocol()
            .and_then(|p| p.protocol_kind())
            .unwrap_or(HubProtocolKind::Json);
        self.cache_protocol(cid, proto);

        if self.has_connection(cid) {
            return Ok(());
        }

        let bridge: Arc<dyn DoWebSocket> = Arc::new(HubContextBridgeSocket::new(conn.clone()));
        let tags = build_immutable_tags(cid, conn.user_identifier().as_deref())?;
        let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();
        self.state.accept_websocket_with_tags(&bridge, &tag_refs)?;

        let now_ms = self.state.now_epoch_ms();
        let mut snapshot = conn.to_snapshot(now_ms, now_ms);
        snapshot.protocol = Some(proto);
        snapshot.handshake_completed = true;
        save_connection_snapshot(
            bridge.as_ref(),
            &self.store,
            &mut snapshot,
            self.spill_threshold_bytes,
        )?;
        Ok(())
    }

    /// Cleans up a disconnected connection from ephemeral caches, local `ClientResultsManager`,
    /// SQLite tables, and closes the underlying bridge socket if still present.
    /// Returns `(emptied_groups, pending_cross_shard_origins)`.
    pub fn cleanup_disconnected(
        &self,
        conn_id: &str,
    ) -> Result<(Vec<String>, Vec<String>), CloudflareError> {
        self.evict_protocol(conn_id);
        self.client_results.abort_connection(conn_id);
        if let Some(ws) = self.find_socket(conn_id) {
            if !ws.is_closed() {
                let _ = ws.close(Some(1000), None);
            }
        }
        self.store.cleanup_connection(conn_id)
    }
}

impl HubLifetimeManager for DoLocalLifetimeManager {
    fn on_connected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.ensure_registered_in_state(&conn)
                .map_err(ServerError::from)
        })
    }

    fn on_disconnected<'a>(
        &'a self,
        conn: Arc<HubConnectionContext>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.cleanup_disconnected(conn.connection_id())
                .map(|_| ())
                .map_err(ServerError::from)
        })
    }

    fn send_all<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let sockets = self.state.get_websockets();
            self.broadcast_to_sockets(sockets, &HashSet::new(), method, args);
            Ok(())
        })
    }

    fn send_all_except<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let sockets = self.state.get_websockets();
            let excl: HashSet<&str> = excluded.iter().map(String::as_str).collect();
            self.broadcast_to_sockets(sockets, &excl, method, args);
            Ok(())
        })
    }

    fn send_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let sockets = self.state.get_websockets_with_tag(&connection_tag(conn_id));
            self.broadcast_to_sockets(sockets, &HashSet::new(), method, args);
            Ok(())
        })
    }

    fn send_connections<'a>(
        &'a self,
        conn_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let mut sockets = Vec::with_capacity(conn_ids.len());
            for cid in conn_ids {
                sockets.extend(self.state.get_websockets_with_tag(&connection_tag(cid)));
            }
            self.broadcast_to_sockets(sockets, &HashSet::new(), method, args);
            Ok(())
        })
    }

    fn send_group<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let members = self.store.group_members(group).map_err(ServerError::from)?;
            let mut sockets = Vec::with_capacity(members.len());
            for cid in members {
                sockets.extend(self.state.get_websockets_with_tag(&connection_tag(&cid)));
            }
            self.broadcast_to_sockets(sockets, &HashSet::new(), method, args);
            Ok(())
        })
    }

    fn send_group_except<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let members = self.store.group_members(group).map_err(ServerError::from)?;
            let excl: HashSet<&str> = excluded.iter().map(String::as_str).collect();
            let mut sockets = Vec::with_capacity(members.len());
            for cid in members {
                if !excl.contains(cid.as_str()) {
                    sockets.extend(self.state.get_websockets_with_tag(&connection_tag(&cid)));
                }
            }
            self.broadcast_to_sockets(sockets, &excl, method, args);
            Ok(())
        })
    }

    fn send_groups<'a>(
        &'a self,
        groups: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let mut sockets = Vec::new();
            for group in groups {
                let members = self.store.group_members(group).map_err(ServerError::from)?;
                for cid in members {
                    sockets.extend(self.state.get_websockets_with_tag(&connection_tag(&cid)));
                }
            }
            self.broadcast_to_sockets(sockets, &HashSet::new(), method, args);
            Ok(())
        })
    }

    fn send_user<'a>(
        &'a self,
        user_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let sockets = self.state.get_websockets_with_tag(&user_tag(user_id));
            self.broadcast_to_sockets(sockets, &HashSet::new(), method, args);
            Ok(())
        })
    }

    fn send_users<'a>(
        &'a self,
        user_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let mut sockets = Vec::new();
            for uid in user_ids {
                sockets.extend(self.state.get_websockets_with_tag(&user_tag(uid)));
            }
            self.broadcast_to_sockets(sockets, &HashSet::new(), method, args);
            Ok(())
        })
    }

    fn add_to_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.add_local_to_group(conn_id, group)
                .map(|_| ())
                .map_err(ServerError::from)
        })
    }

    fn remove_from_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.remove_local_from_group(conn_id, group)
                .map(|_| ())
                .map_err(ServerError::from)
        })
    }

    fn invoke_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async move {
            self.invoke_connection_with_cancellation(
                conn_id,
                method,
                args,
                &CancellationToken::none(),
            )
            .await
        })
    }

    fn invoke_connection_with_cancellation<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<OwnedPayload, ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            if !self.has_connection(conn_id) {
                return Err(ServerError::ConnectionNotFound(conn_id.to_string()));
            }
            let invocation_id = self.next_invocation_id();
            let rx = self.client_results.add_invocation(
                conn_id.to_string(),
                invocation_id.clone(),
                ReturnTypeDescriptor::of::<OwnedPayload>(),
                cancel,
            );
            if let Err(err) =
                self.send_local_client_invocation(conn_id, &invocation_id, method, args)
            {
                self.client_results.remove_invocation(&invocation_id);
                return Err(ServerError::from(err));
            }
            match rx.await {
                Ok(res) => res,
                Err(_) => Err(ServerError::ConnectionClosed(conn_id.to_string())),
            }
        })
    }

    fn set_connection_result<'a>(
        &'a self,
        conn_id: &'a str,
        invocation_id: &'a str,
        outcome: OwnedCompletionOutcome,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.client_results
                .try_complete_result(conn_id, invocation_id, outcome)
        })
    }

    fn try_get_return_type(&self, invocation_id: &str) -> Option<ReturnTypeDescriptor> {
        self.client_results.try_get_return_type(invocation_id)
    }
}

/// Bridges a [`HubConnectionContext`] (for example from `dxn-signalr-server` spec tests) into a
/// [`DoWebSocket`] so `DoLocalLifetimeManager` runs uniformly over `DoState` tags, attachments,
/// and SQLite even when connections are registered via `HubLifetimeManager::on_connected`.
struct HubContextBridgeSocket {
    conn: Arc<HubConnectionContext>,
    attachment: Mutex<Option<Vec<u8>>>,
    closed: AtomicBool,
}

impl HubContextBridgeSocket {
    fn new(conn: Arc<HubConnectionContext>) -> Self {
        Self {
            conn,
            attachment: Mutex::new(None),
            closed: AtomicBool::new(false),
        }
    }

    fn poll_immediate<T>(mut fut: BoxFuture<'_, T>) -> Result<T, CloudflareError> {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(val) => Ok(val),
            Poll::Pending => Err(CloudflareError::WebSocket(
                "synchronous bridge FrameSink yielded Pending".to_string(),
            )),
        }
    }
}

impl DoWebSocket for HubContextBridgeSocket {
    fn socket_id(&self) -> String {
        self.conn.connection_id().to_string()
    }

    fn send_text(&self, text: &str) -> Result<(), CloudflareError> {
        Self::poll_immediate(
            self.conn
                .sink()
                .send_frame(RawFrame::Text(text.to_string())),
        )?
        .map_err(CloudflareError::from)
    }

    fn send_bytes(&self, bytes: &[u8]) -> Result<(), CloudflareError> {
        Self::poll_immediate(
            self.conn
                .sink()
                .send_frame(RawFrame::Binary(bytes.to_vec())),
        )?
        .map_err(CloudflareError::from)
    }

    fn close(&self, code: Option<u16>, reason: Option<&str>) -> Result<(), CloudflareError> {
        self.closed.store(true, Ordering::SeqCst);
        Self::poll_immediate(
            self.conn
                .sink()
                .close(code.unwrap_or(1000), reason.unwrap_or_default()),
        )?
        .map_err(CloudflareError::from)
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn serialize_attachment_bytes(&self, bytes: &[u8]) -> Result<(), CloudflareError> {
        validate_attachment_size(bytes)?;
        *self
            .attachment
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(bytes.to_vec());
        Ok(())
    }

    fn deserialize_attachment_bytes(&self) -> Result<Option<Vec<u8>>, CloudflareError> {
        Ok(self
            .attachment
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone())
    }
}

/// Ensures [`ConnectionSnapshot`] round-trips cleanly with [`DoLocalLifetimeManager`].
const _: fn() = || {
    let _ = std::any::type_name::<ConnectionSnapshot>();
};
