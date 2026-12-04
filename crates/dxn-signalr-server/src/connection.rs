//! Connection context, cancellation tokens, typed feature collection, connection store, and
//! concurrent group list.

use std::{
    any::{Any, TypeId},
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, RwLock,
    },
};

use dxn_signalr_protocol::{BoxFuture, MaybeSend, MaybeSendSync, TransferFormat};

use crate::{
    auth::{AuthenticationRefreshCallback, AuthenticationRefreshedCallback, ClaimsPrincipal},
    error::ServerError,
    machine::{ConnectionSnapshot, FrameSink, RawFrame},
    options::HubConnectionContextOptions,
    serialized::{HubProtocol, SerializedHubMessage, ServerHubMessage},
};

/// Lightweight, runtime-agnostic cancellation token usable on both native Tokio and `wasm32`.
#[derive(Clone, Debug, Default)]
pub struct CancellationToken {
    inner: Arc<CancellationInner>,
}

#[cfg(not(target_arch = "wasm32"))]
type CancelCallback = Box<dyn FnOnce() + Send>;
#[cfg(target_arch = "wasm32")]
type CancelCallback = Box<dyn FnOnce()>;

#[derive(Default)]
struct CancellationInner {
    cancelled: AtomicBool,
    callbacks: Mutex<Vec<CancelCallback>>,
}

impl std::fmt::Debug for CancellationInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancellationInner")
            .field("cancelled", &self.cancelled.load(Ordering::SeqCst))
            .finish()
    }
}

impl CancellationToken {
    /// Returns a token that is never cancelled.
    pub fn none() -> Self {
        Self::default()
    }

    /// Returns `true` if cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    /// Registers a callback invoked immediately if already cancelled, or upon cancellation.
    pub fn register<F: FnOnce() + MaybeSend + 'static>(&self, callback: F) {
        if self.is_cancelled() {
            callback();
            return;
        }
        if let Ok(mut guard) = self.inner.callbacks.lock() {
            if self.is_cancelled() {
                drop(guard);
                callback();
            } else {
                guard.push(Box::new(callback));
            }
        }
    }
}

/// Source that owns and triggers a [`CancellationToken`].
#[derive(Clone, Debug, Default)]
pub struct CancellationTokenSource {
    token: CancellationToken,
}

impl CancellationTokenSource {
    /// Creates a new uncancelled [`CancellationTokenSource`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a cloneable [`CancellationToken`] linked to this source.
    pub fn token(&self) -> CancellationToken {
        self.token.clone()
    }

    /// Triggers cancellation and runs all registered callbacks.
    pub fn cancel(&self) {
        if !self.token.inner.cancelled.swap(true, Ordering::SeqCst) {
            let callbacks = self
                .token
                .inner
                .callbacks
                .lock()
                .map(|mut g| std::mem::take(&mut *g))
                .unwrap_or_default();
            for cb in callbacks {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(cb));
            }
        }
    }
}

/// Typed heterogeneous feature bag matching ASP.NET Core's `IFeatureCollection`.
#[derive(Default)]
pub struct FeatureCollection {
    map: RwLock<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>,
}

impl std::fmt::Debug for FeatureCollection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeatureCollection").finish()
    }
}

impl FeatureCollection {
    /// Creates an empty feature collection.
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or replaces a feature value of type `T`.
    pub fn set<T: Send + Sync + 'static>(&self, value: T) {
        if let Ok(mut guard) = self.map.write() {
            guard.insert(TypeId::of::<T>(), Arc::new(value));
        }
    }

    /// Retrieves a shared reference to the feature of type `T`, if present.
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.map
            .read()
            .ok()
            .and_then(|guard| guard.get(&TypeId::of::<T>()).cloned())
            .and_then(|any| any.downcast::<T>().ok())
    }

    /// Removes a feature of type `T`, returning it if it existed.
    pub fn remove<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.map
            .write()
            .ok()
            .and_then(|mut guard| guard.remove(&TypeId::of::<T>()))
            .and_then(|any| any.downcast::<T>().ok())
    }
}

/// Feature indicating the transport natively keeps the connection alive (e.g. Long Polling).
#[derive(Debug, Clone, Copy)]
pub struct InherentKeepAliveFeature {
    /// Whether the transport has inherent keep-alive semantics.
    pub has_inherent_keep_alive: bool,
}

/// HTTP metadata feature exposed via `HubConnectionContext::features` / `get_http_context()`.
#[derive(Debug, Clone, Default)]
pub struct HttpContextFeature {
    /// Request path.
    pub path: String,
    /// Query string parameters.
    pub query: BTreeMap<String, String>,
    /// HTTP request headers.
    pub headers: BTreeMap<String, String>,
    /// Remote peer address string, if available.
    pub remote_addr: Option<String>,
    /// Whether the request originated from an HTTP/HTTPS endpoint.
    pub scheme: Option<String>,
}

/// Feature exposing authentication refresh registration on a connection.
#[derive(Clone, Default)]
pub struct ConnectionAuthenticationRefreshFeature {
    inner: Arc<Mutex<AuthRefreshFeatureState>>,
}

#[derive(Default)]
struct AuthRefreshFeatureState {
    next_id: u64,
    refresh_validator: Option<AuthenticationRefreshCallback>,
    refreshed_callbacks: Vec<(u64, AuthenticationRefreshedCallback)>,
}

/// Registration handle that unregisters an `on_authentication_refreshed` callback on drop.
pub struct AuthRefreshRegistration {
    id: u64,
    feature: ConnectionAuthenticationRefreshFeature,
}

impl Drop for AuthRefreshRegistration {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.feature.inner.lock() {
            guard.refreshed_callbacks.retain(|(id, _)| *id != self.id);
        }
    }
}

impl ConnectionAuthenticationRefreshFeature {
    /// Creates a new authentication refresh feature.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets or clears the pre-swap `OnAuthenticationRefresh` validation callback.
    pub fn set_refresh_callback(&self, callback: Option<AuthenticationRefreshCallback>) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.refresh_validator = callback;
        }
    }

    /// Returns the currently configured pre-swap validation callback, if any.
    pub fn refresh_callback(&self) -> Option<AuthenticationRefreshCallback> {
        self.inner
            .lock()
            .ok()
            .and_then(|g| g.refresh_validator.clone())
    }

    /// Registers a post-swap `OnAuthenticationRefreshed` callback; drop the returned guard to
    /// unregister.
    pub fn register_refreshed_callback(
        &self,
        callback: AuthenticationRefreshedCallback,
    ) -> AuthRefreshRegistration {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let id = guard.next_id;
        guard.next_id = guard.next_id.saturating_add(1);
        guard.refreshed_callbacks.push((id, callback));
        AuthRefreshRegistration {
            id,
            feature: self.clone(),
        }
    }

    /// Returns a snapshot of currently registered post-swap callbacks.
    pub fn refreshed_callbacks(&self) -> Vec<AuthenticationRefreshedCallback> {
        self.inner
            .lock()
            .map(|g| {
                g.refreshed_callbacks
                    .iter()
                    .map(|(_, cb)| cb.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Feature indicating stateful reconnect support on a connection.
#[derive(Debug, Clone)]
pub struct StatefulReconnectFeature {
    /// Configured buffer size in bytes.
    pub buffer_size: usize,
    /// Whether stateful reconnect is still enabled (disabled on graceful close).
    pub enabled: Arc<AtomicBool>,
}

/// Active server-side SignalR hub connection context (ASP.NET Core `HubConnectionContext`).
pub struct HubConnectionContext {
    connection_id: String,
    user_identifier: RwLock<Option<String>>,
    user: RwLock<ClaimsPrincipal>,
    auth_refresh_generation: AtomicU64,
    protocol: RwLock<Option<Arc<dyn HubProtocol>>>,
    items: RwLock<BTreeMap<String, serde_json::Value>>,
    features: Arc<FeatureCollection>,
    aborted: CancellationTokenSource,
    sink: Arc<dyn FrameSink>,
    options: HubConnectionContextOptions,
}

impl std::fmt::Debug for HubConnectionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HubConnectionContext")
            .field("connection_id", &self.connection_id)
            .finish()
    }
}

impl HubConnectionContext {
    /// Creates a new [`HubConnectionContext`] backed by `sink`.
    pub fn new(
        connection_id: impl Into<String>,
        sink: Arc<dyn FrameSink>,
        options: HubConnectionContextOptions,
    ) -> Self {
        Self {
            connection_id: connection_id.into(),
            user_identifier: RwLock::new(None),
            user: RwLock::new(ClaimsPrincipal::anonymous()),
            auth_refresh_generation: AtomicU64::new(0),
            protocol: RwLock::new(None),
            items: RwLock::new(BTreeMap::new()),
            features: Arc::new(FeatureCollection::new()),
            aborted: CancellationTokenSource::new(),
            sink,
            options,
        }
    }

    /// Replaces the connection's [`FeatureCollection`] (e.g. sharing transport features from
    /// [`crate::TransportConnectionContext`]).
    pub fn with_features(mut self, features: Arc<FeatureCollection>) -> Self {
        self.features = features;
        self
    }

    /// Returns the connection identifier.
    pub fn connection_id(&self) -> &str {
        &self.connection_id
    }

    /// Returns the resolved user identifier (`UserIdProvider`).
    pub fn user_identifier(&self) -> Option<String> {
        self.user_identifier.read().ok().and_then(|g| g.clone())
    }

    /// Sets the resolved user identifier.
    pub fn set_user_identifier(&self, user_id: Option<String>) {
        if let Ok(mut guard) = self.user_identifier.write() {
            *guard = user_id;
        }
    }

    /// Returns the current [`ClaimsPrincipal`] bound to this connection.
    pub fn user(&self) -> ClaimsPrincipal {
        self.user
            .read()
            .map(|g| g.clone())
            .unwrap_or_else(|_| ClaimsPrincipal::anonymous())
    }

    /// Updates the [`ClaimsPrincipal`] bound to this connection.
    pub fn set_user(&self, principal: ClaimsPrincipal) {
        if let Ok(mut guard) = self.user.write() {
            *guard = principal;
        }
    }

    /// Applies an authentication refresh notification with a monotonic `generation` sequence,
    /// ignoring stale out-of-order notifications (`generation <= current`). Returns `true` if the
    /// principal was updated.
    pub fn try_update_user_with_generation(
        &self,
        principal: ClaimsPrincipal,
        generation: u64,
    ) -> bool {
        let mut current = self.auth_refresh_generation.load(Ordering::SeqCst);
        loop {
            if generation <= current {
                return false;
            }
            match self.auth_refresh_generation.compare_exchange(
                current,
                generation,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    self.set_user(principal);
                    return true;
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// Returns the negotiated [`HubProtocol`], if the handshake has completed.
    pub fn protocol(&self) -> Option<Arc<dyn HubProtocol>> {
        self.protocol.read().ok().and_then(|g| g.clone())
    }

    /// Sets the negotiated [`HubProtocol`].
    pub fn set_protocol(&self, protocol: Arc<dyn HubProtocol>) {
        if let Ok(mut guard) = self.protocol.write() {
            *guard = Some(protocol);
        }
    }

    /// Returns a cloned snapshot of per-connection key-value items.
    pub fn items_snapshot(&self) -> BTreeMap<String, serde_json::Value> {
        self.items.read().map(|g| g.clone()).unwrap_or_default()
    }

    /// Inserts a key-value entry into connection items.
    pub fn set_item(&self, key: impl Into<String>, value: serde_json::Value) {
        if let Ok(mut guard) = self.items.write() {
            guard.insert(key.into(), value);
        }
    }

    /// Reads a key-value entry from connection items.
    pub fn get_item(&self, key: &str) -> Option<serde_json::Value> {
        self.items.read().ok().and_then(|g| g.get(key).cloned())
    }

    /// Returns the connection's [`FeatureCollection`].
    pub fn features(&self) -> &Arc<FeatureCollection> {
        &self.features
    }

    /// Returns the [`HttpContextFeature`] attached to this connection, if any
    /// (ASP.NET Core `GetHttpContext()`).
    pub fn get_http_context(&self) -> Option<Arc<HttpContextFeature>> {
        self.features.get::<HttpContextFeature>()
    }

    /// Returns the connection's [`CancellationToken`] triggered when aborted or disconnected.
    pub fn connection_aborted(&self) -> CancellationToken {
        self.aborted.token()
    }

    /// Aborts the connection immediately.
    pub fn abort(&self) {
        self.aborted.cancel();
    }

    /// Returns the resolved [`HubConnectionContextOptions`].
    pub fn options(&self) -> &HubConnectionContextOptions {
        &self.options
    }

    /// Returns the underlying [`FrameSink`].
    pub fn sink(&self) -> &Arc<dyn FrameSink> {
        &self.sink
    }

    /// Writes a [`ServerHubMessage`] using the connection's negotiated protocol.
    pub fn write_message<'a>(
        &'a self,
        message: &'a ServerHubMessage,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            let protocol = self.protocol().ok_or_else(|| {
                ServerError::InvalidOperation(
                    "No hub protocol negotiated for this connection.".to_string(),
                )
            })?;
            let bytes = protocol.get_message_bytes(message)?;
            let frame = bytes_to_raw_frame(bytes.to_vec(), protocol.transfer_format())?;
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.sink.send_frame(frame).await
        })
    }

    /// Writes a cached [`SerializedHubMessage`] using the connection's negotiated protocol.
    pub fn write_serialized<'a>(
        &'a self,
        message: &'a SerializedHubMessage,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            let protocol = self.protocol().ok_or_else(|| {
                ServerError::InvalidOperation(
                    "No hub protocol negotiated for this connection.".to_string(),
                )
            })?;
            let bytes = message.get_serialized_message(protocol.as_ref())?;
            let frame = bytes_to_raw_frame(bytes.to_vec(), protocol.transfer_format())?;
            if cancel.is_cancelled() {
                return Err(ServerError::Cancelled);
            }
            self.sink.send_frame(frame).await
        })
    }

    /// Exports the current connection state as a serializable [`ConnectionSnapshot`].
    pub fn to_snapshot(&self, connected_at_ms: i64, last_activity_ms: i64) -> ConnectionSnapshot {
        let mut snap = ConnectionSnapshot::new(self.connection_id.clone(), connected_at_ms);
        snap.last_activity_ms = last_activity_ms;
        snap.user_id = self.user_identifier();
        snap.items = self.items_snapshot();
        if let Some(proto) = self.protocol() {
            snap.protocol = proto.protocol_kind();
            snap.protocol_version = proto.version();
            snap.handshake_completed = true;
        }
        snap
    }
}

/// Thread-safe registry of active [`HubConnectionContext`]s (ASP.NET Core `HubConnectionStore`).
#[derive(Default)]
pub struct HubConnectionStore {
    connections: RwLock<HashMap<String, Arc<HubConnectionContext>>>,
}

impl HubConnectionStore {
    /// Creates an empty [`HubConnectionStore`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a connection to the store.
    pub fn add(&self, connection: Arc<HubConnectionContext>) {
        let mut guard = self
            .connections
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(connection.connection_id().to_string(), connection);
    }

    /// Removes a connection from the store.
    pub fn remove(&self, connection_id: &str) -> Option<Arc<HubConnectionContext>> {
        let mut guard = self
            .connections
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(connection_id)
    }

    /// Looks up a connection by ID.
    pub fn get(&self, connection_id: &str) -> Option<Arc<HubConnectionContext>> {
        self.connections
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(connection_id)
            .cloned()
    }

    /// Returns the number of active connections.
    pub fn len(&self) -> usize {
        self.connections
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Returns `true` if no connections are registered.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns a snapshot vector of all active connections.
    pub fn all(&self) -> Vec<Arc<HubConnectionContext>> {
        self.connections
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

/// Concurrent group-to-connection index matching ASP.NET Core's `HubGroupList`.
#[derive(Default)]
pub struct HubGroupList {
    groups: RwLock<HashMap<String, HashMap<String, Arc<HubConnectionContext>>>>,
}

impl HubGroupList {
    /// Creates an empty [`HubGroupList`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `connection` to `group_name`, creating the group if needed.
    pub fn add(&self, connection: Arc<HubConnectionContext>, group_name: &str) {
        let mut guard = self
            .groups
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .entry(group_name.to_string())
            .or_default()
            .insert(connection.connection_id().to_string(), connection);
    }

    /// Removes `connection_id` from `group_name`, deleting the group when its last member leaves.
    pub fn remove(&self, connection_id: &str, group_name: &str) {
        let mut guard = self
            .groups
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(members) = guard.get_mut(group_name) {
            members.remove(connection_id);
            if members.is_empty() {
                guard.remove(group_name);
            }
        }
    }

    /// Removes `connection_id` from every group it belongs to.
    pub fn remove_disconnected_connection(&self, connection_id: &str) {
        let mut guard = self
            .groups
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.retain(|_, members| {
            members.remove(connection_id);
            !members.is_empty()
        });
    }

    /// Returns the connections currently in `group_name`, or `None` if the group does not exist.
    pub fn get(&self, group_name: &str) -> Option<HashMap<String, Arc<HubConnectionContext>>> {
        self.groups
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(group_name)
            .cloned()
    }

    /// Returns the number of non-empty groups.
    pub fn len(&self) -> usize {
        self.groups
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Returns `true` if no groups exist.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

pub(crate) fn bytes_to_raw_frame(
    bytes: Vec<u8>,
    transfer_format: TransferFormat,
) -> Result<RawFrame, ServerError> {
    match transfer_format {
        TransferFormat::Text => String::from_utf8(bytes)
            .map(RawFrame::Text)
            .map_err(|e| ServerError::Internal(format!("protocol emitted non-UTF8 text: {e}"))),
        TransferFormat::Binary => Ok(RawFrame::Binary(bytes)),
    }
}

/// Ensures `HubConnectionContext` satisfies `MaybeSendSync`.
const _: fn() = || {
    fn assert_maybe_send_sync<T: MaybeSendSync>() {}
    assert_maybe_send_sync::<HubConnectionContext>();
    assert_maybe_send_sync::<HubConnectionStore>();
    assert_maybe_send_sync::<HubGroupList>();
};
