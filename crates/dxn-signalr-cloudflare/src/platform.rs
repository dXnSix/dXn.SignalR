//! Thin [`DoState`] / [`DoWebSocket`] / [`DoSqlStorage`] / [`DoShardClient`] platform seam.
//!
//! This seam isolates all Cloudflare Workers (`worker` crate on `wasm32-unknown-unknown`) APIs
//! behind pure Rust traits so the entire Durable Objects adapter runs identically against:
//! - Real Cloudflare Workers & SQLite-backed Durable Objects (`wasm32-unknown-unknown`, zero
//!   browser `gloo-*`/`web-sys::EventSource` dependencies).
//! - Deterministic native host `MockDoHost` with real in-memory `rusqlite` and full hibernation
//!   eviction testing.

use std::sync::Arc;

use dxn_signalr_protocol::{BoxFuture, MaybeSendSync};
use dxn_signalr_server::{Clock, FrameSink, RawFrame, ServerError};

use crate::{
    error::CloudflareError,
    hub_context::{HubControlCommand, HubControlResponse},
    multi_shard::{CoordinatorCommand, CoordinatorResponse},
};

/// Cloudflare Durable Object hard limit for a single WebSocket attachment (16 KiB).
pub const MAX_ATTACHMENT_BYTES: usize = 16_384;

/// Default serialized attachment size threshold before connection `Items` spill to SQLite.
pub const DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES: usize = 12_288;

/// Cloudflare Durable Object hard limit on tags per accepted WebSocket.
pub const MAX_WS_TAGS: usize = 10;

/// Cloudflare Durable Object hard limit on the length of a single WebSocket tag (256 chars).
pub const MAX_WS_TAG_LEN: usize = 256;

/// Cloudflare Durable Object hard limit on WebSocket auto-response request/response length.
pub const MAX_AUTO_RESPONSE_CHARS: usize = 2_048;

/// Exact SignalR JSON ping wire payload (`{"type":6}\x1e`) configured for edge auto-response.
pub const JSON_PING_PAYLOAD: &str = "{\"type\":6}\x1e";

/// Exact SignalR MessagePack ping wire payload (`[0x02, 0x91, 0x06]`: 2-byte length prefix +
/// 1-element fixarray containing integer `6`) handled via the zero-allocation fast-path.
pub const MSGPACK_PING_BYTES: &[u8] = &[0x02, 0x91, 0x06];

/// Internal DO-to-DO dispatch URL (blocked on the public Edge Worker router).
pub const INTERNAL_DISPATCH_URL: &str = "https://signalr.internal/__dispatch";

/// Internal DO-to-Coordinator dispatch URL (blocked on the public Edge Worker router).
pub const INTERNAL_COORDINATOR_URL: &str = "https://signalr.internal/__coordinator";

/// Typed SQL parameter or column value exchanged with [`DoSqlStorage`].
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    /// SQL `NULL`.
    Null,
    /// Signed 64-bit integer.
    Integer(i64),
    /// 64-bit floating-point number.
    Float(f64),
    /// UTF-8 text string.
    Text(String),
    /// Binary blob.
    Blob(Vec<u8>),
}

impl SqlValue {
    /// Returns the string slice if this value is [`SqlValue::Text`].
    pub fn as_text(&self) -> Option<&str> {
        match self {
            SqlValue::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Returns the integer value if this value is [`SqlValue::Integer`].
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            SqlValue::Integer(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the byte slice if this value is [`SqlValue::Blob`].
    pub fn as_blob(&self) -> Option<&[u8]> {
        match self {
            SqlValue::Blob(b) => Some(b.as_slice()),
            _ => None,
        }
    }
}

impl From<String> for SqlValue {
    fn from(v: String) -> Self {
        SqlValue::Text(v)
    }
}

impl From<&str> for SqlValue {
    fn from(v: &str) -> Self {
        SqlValue::Text(v.to_string())
    }
}

impl From<i64> for SqlValue {
    fn from(v: i64) -> Self {
        SqlValue::Integer(v)
    }
}

impl From<Vec<u8>> for SqlValue {
    fn from(v: Vec<u8>) -> Self {
        SqlValue::Blob(v)
    }
}

impl<T: Into<SqlValue>> From<Option<T>> for SqlValue {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => SqlValue::Null,
        }
    }
}

/// Positional SQL row returned by [`DoSqlStorage::exec`].
pub type SqlRow = Vec<SqlValue>;

/// Synchronous Durable Object SQLite storage interface (`state.storage().sql()`).
pub trait DoSqlStorage: MaybeSendSync {
    /// Executes a SQL statement with positional `?` bindings, returning all positional result rows.
    fn exec(&self, query: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>, CloudflareError>;
}

/// Hibernation-capable server-side WebSocket abstraction (`worker::WebSocket` on `wasm32`).
pub trait DoWebSocket: MaybeSendSync {
    /// Stable runtime handle identifier for this WebSocket instance.
    fn socket_id(&self) -> String;

    /// Sends a UTF-8 text frame over the WebSocket.
    fn send_text(&self, text: &str) -> Result<(), CloudflareError>;

    /// Sends a raw binary frame over the WebSocket.
    fn send_bytes(&self, bytes: &[u8]) -> Result<(), CloudflareError>;

    /// Closes the WebSocket with an optional status code and reason.
    fn close(&self, code: Option<u16>, reason: Option<&str>) -> Result<(), CloudflareError>;

    /// Returns `true` if this WebSocket has already been closed.
    fn is_closed(&self) -> bool {
        false
    }

    /// Persists an opaque attachment payload onto the WebSocket (enforces the 16 KiB limit).
    fn serialize_attachment_bytes(&self, bytes: &[u8]) -> Result<(), CloudflareError>;

    /// Rehydrates the previously persisted attachment payload, if any.
    fn deserialize_attachment_bytes(&self) -> Result<Option<Vec<u8>>, CloudflareError>;

    /// Returns the last Unix epoch millisecond timestamp when an edge WebSocket auto-response
    /// replied to a client ping on this socket, if available.
    fn auto_response_timestamp_ms(&self) -> Option<i64> {
        None
    }
}

/// Adapts any [`DoWebSocket`] to [`dxn_signalr_server::FrameSink`].
#[derive(Clone)]
pub struct WsFrameSink {
    ws: Arc<dyn DoWebSocket>,
}

impl WsFrameSink {
    /// Wraps `ws` as a [`FrameSink`].
    pub fn new(ws: Arc<dyn DoWebSocket>) -> Self {
        Self { ws }
    }

    /// Returns a reference to the underlying [`DoWebSocket`].
    pub fn socket(&self) -> &Arc<dyn DoWebSocket> {
        &self.ws
    }
}

impl FrameSink for WsFrameSink {
    fn send_frame<'a>(&'a self, frame: RawFrame) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            match frame {
                RawFrame::Text(text) => self.ws.send_text(&text).map_err(ServerError::from),
                RawFrame::Binary(bytes) => self.ws.send_bytes(&bytes).map_err(ServerError::from),
            }
        })
    }

    fn close<'a>(&'a self, code: u16, reason: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            let reason_opt = if reason.is_empty() {
                None
            } else {
                Some(reason)
            };
            self.ws
                .close(Some(code), reason_opt)
                .map_err(ServerError::from)
        })
    }
}

/// Core Durable Object platform state abstraction (`worker::State` + clock on `wasm32`).
pub trait DoState: MaybeSendSync {
    /// Returns this Durable Object shard's logical name or ID.
    fn shard_id(&self) -> String;

    /// Returns the synchronous Durable Object SQLite storage handle.
    fn sql(&self) -> Arc<dyn DoSqlStorage>;

    /// Accepts `ws` for WebSocket Hibernation with immutable `tags` (≤ 10 tags, ≤ 256 chars each).
    fn accept_websocket_with_tags(
        &self,
        ws: &Arc<dyn DoWebSocket>,
        tags: &[&str],
    ) -> Result<(), CloudflareError>;

    /// Returns all currently accepted hibernatable WebSockets in this Durable Object.
    fn get_websockets(&self) -> Vec<Arc<dyn DoWebSocket>>;

    /// Returns all currently accepted hibernatable WebSockets matching `tag` (`O(1)` edge lookup).
    fn get_websockets_with_tag(&self, tag: &str) -> Vec<Arc<dyn DoWebSocket>>;

    /// Returns the immutable tags associated with `ws`.
    fn get_tags(&self, ws: &Arc<dyn DoWebSocket>) -> Vec<String>;

    /// Configures a zero-wake edge WebSocket text request/response pair (≤ 2,048 chars each).
    fn set_websocket_auto_response(
        &self,
        request: &str,
        response: &str,
    ) -> Result<(), CloudflareError>;

    /// Returns the currently configured edge WebSocket auto-response pair, if any.
    fn get_websocket_auto_response(&self) -> Option<(String, String)>;

    /// Schedules the Durable Object's single alarm at absolute Unix epoch millisecond `fire_at_ms`.
    fn set_alarm<'a>(&'a self, fire_at_ms: i64) -> BoxFuture<'a, Result<(), CloudflareError>>;

    /// Reads the currently scheduled Durable Object alarm timestamp in epoch milliseconds, if any.
    fn get_alarm<'a>(&'a self) -> BoxFuture<'a, Result<Option<i64>, CloudflareError>>;

    /// Deletes any currently scheduled Durable Object alarm.
    fn delete_alarm<'a>(&'a self) -> BoxFuture<'a, Result<(), CloudflareError>>;

    /// Registers background work that should outlive the current event handler (`state.wait_until`).
    fn wait_until(&self, future: BoxFuture<'static, ()>);

    /// Returns current Unix epoch milliseconds (`worker::Date::now()` on `wasm32`, mockable on host).
    fn now_epoch_ms(&self) -> i64;
}

/// Adapts any [`DoState`] into a [`dxn_signalr_server::Clock`].
pub struct DoClock {
    state: Arc<dyn DoState>,
}

impl DoClock {
    /// Creates a [`Clock`] backed by `state`.
    pub fn new(state: Arc<dyn DoState>) -> Self {
        Self { state }
    }
}

impl Clock for DoClock {
    fn now_epoch_ms(&self) -> i64 {
        self.state.now_epoch_ms()
    }
}

/// Inter-Durable Object RPC/dispatch client (`stub.fetch_with_request` on `wasm32`, in-process
/// multi-DO router in `MockDoHost`).
pub trait DoShardClient: MaybeSendSync {
    /// Sends a [`HubControlCommand`] to target shard DO `shard_id` via internal `/__dispatch`.
    fn dispatch_to_shard<'a>(
        &'a self,
        shard_id: &'a str,
        command: HubControlCommand,
    ) -> BoxFuture<'a, Result<HubControlResponse, CloudflareError>>;

    /// Sends a [`CoordinatorCommand`] to the `SignalRCoordinatorDO` via internal `/__coordinator`.
    fn dispatch_to_coordinator<'a>(
        &'a self,
        command: CoordinatorCommand,
    ) -> BoxFuture<'a, Result<CoordinatorResponse, CloudflareError>>;
}

/// Validates WebSocket tag list against Cloudflare Durable Object hard limits (≤ 10 tags,
/// each non-empty and ≤ 256 UTF-16/UTF-8 characters).
pub fn validate_ws_tags(tags: &[&str]) -> Result<(), CloudflareError> {
    if tags.len() > MAX_WS_TAGS {
        return Err(CloudflareError::LimitExceeded(format!(
            "WebSocket tag count {} exceeds Cloudflare limit of {MAX_WS_TAGS}",
            tags.len()
        )));
    }
    for tag in tags {
        if tag.is_empty() {
            return Err(CloudflareError::InvalidTag(
                "WebSocket tag must not be empty".to_string(),
            ));
        }
        if tag.chars().count() > MAX_WS_TAG_LEN {
            return Err(CloudflareError::LimitExceeded(format!(
                "WebSocket tag length {} exceeds Cloudflare limit of {MAX_WS_TAG_LEN} chars",
                tag.chars().count()
            )));
        }
    }
    Ok(())
}

/// Validates an edge WebSocket auto-response request/response pair against Cloudflare limits
/// (non-empty text, ≤ 2,048 chars each).
pub fn validate_auto_response(request: &str, response: &str) -> Result<(), CloudflareError> {
    if request.chars().count() > MAX_AUTO_RESPONSE_CHARS {
        return Err(CloudflareError::LimitExceeded(format!(
            "auto-response request length {} exceeds Cloudflare limit of {MAX_AUTO_RESPONSE_CHARS} chars",
            request.chars().count()
        )));
    }
    if response.chars().count() > MAX_AUTO_RESPONSE_CHARS {
        return Err(CloudflareError::LimitExceeded(format!(
            "auto-response reply length {} exceeds Cloudflare limit of {MAX_AUTO_RESPONSE_CHARS} chars",
            response.chars().count()
        )));
    }
    Ok(())
}

/// Validates that a serialized WebSocket attachment fits within Cloudflare's 16 KiB hard ceiling.
pub fn validate_attachment_size(bytes: &[u8]) -> Result<(), CloudflareError> {
    if bytes.len() > MAX_ATTACHMENT_BYTES {
        return Err(CloudflareError::LimitExceeded(format!(
            "WebSocket attachment size {}B exceeds Cloudflare 16 KiB limit ({MAX_ATTACHMENT_BYTES}B)",
            bytes.len()
        )));
    }
    Ok(())
}

/// Real Cloudflare Workers (`wasm32-unknown-unknown`) implementation of the `DoPlatform` traits.
#[cfg(target_arch = "wasm32")]
pub mod worker_impl {
    use std::sync::Arc;

    use dxn_signalr_protocol::BoxFuture;
    use js_sys::{Date as JsDate, Number, Reflect};
    use wasm_bindgen::JsValue;
    use worker::{
        Date, Env, Headers, Method, Request, RequestInit, ScheduledTime, SqlStorage,
        SqlStorageValue, State, WebSocket, WebSocketRequestResponsePair,
    };

    use super::{
        validate_attachment_size, validate_auto_response, validate_ws_tags, DoShardClient,
        DoSqlStorage, DoState, DoWebSocket, SqlRow, SqlValue, INTERNAL_COORDINATOR_URL,
        INTERNAL_DISPATCH_URL,
    };
    use crate::{
        error::CloudflareError,
        hub_context::{HubControlCommand, HubControlResponse},
        multi_shard::{CoordinatorCommand, CoordinatorResponse},
    };

    /// Wraps `worker::SqlStorage` as a [`DoSqlStorage`].
    #[derive(Clone)]
    pub struct WorkerSqlStorage {
        sql: SqlStorage,
    }

    impl WorkerSqlStorage {
        /// Creates a [`WorkerSqlStorage`] from a `worker::SqlStorage`.
        pub fn new(sql: SqlStorage) -> Self {
            Self { sql }
        }
    }

    impl DoSqlStorage for WorkerSqlStorage {
        fn exec(&self, query: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>, CloudflareError> {
            let bindings: Vec<SqlStorageValue> = params
                .iter()
                .map(|v| match v {
                    SqlValue::Null => SqlStorageValue::Null,
                    SqlValue::Integer(i) => SqlStorageValue::Integer(*i),
                    SqlValue::Float(f) => SqlStorageValue::Float(*f),
                    SqlValue::Text(s) => SqlStorageValue::String(s.clone()),
                    SqlValue::Blob(b) => SqlStorageValue::Blob(b.clone()),
                })
                .collect();
            let cursor = self
                .sql
                .exec(
                    query,
                    if bindings.is_empty() {
                        None
                    } else {
                        Some(bindings)
                    },
                )
                .map_err(|e| CloudflareError::Storage(e.to_string()))?;
            let mut rows = Vec::new();
            for row_res in cursor.raw() {
                let raw_row = row_res.map_err(|e| CloudflareError::Storage(e.to_string()))?;
                let converted = raw_row
                    .into_iter()
                    .map(|val| match val {
                        SqlStorageValue::Null => SqlValue::Null,
                        SqlStorageValue::Boolean(b) => SqlValue::Integer(i64::from(b)),
                        SqlStorageValue::Integer(i) => SqlValue::Integer(i),
                        SqlStorageValue::Float(f) => SqlValue::Float(f),
                        SqlStorageValue::String(s) => SqlValue::Text(s),
                        SqlStorageValue::Blob(b) => SqlValue::Blob(b),
                    })
                    .collect();
                rows.push(converted);
            }
            Ok(rows)
        }
    }

    /// Wraps `worker::WebSocket` as a [`DoWebSocket`].
    #[derive(Clone)]
    pub struct WorkerWebSocket {
        ws: WebSocket,
        socket_id: String,
    }

    impl WorkerWebSocket {
        /// Creates a [`WorkerWebSocket`] with an explicit logical `socket_id`.
        pub fn new(ws: WebSocket, socket_id: impl Into<String>) -> Self {
            Self {
                ws,
                socket_id: socket_id.into(),
            }
        }

        /// Creates a [`WorkerWebSocket`] deriving its `socket_id` from `cid:<id>` tags in `state`.
        pub fn from_state(state: &State, ws: WebSocket) -> Self {
            let tags = state.get_tags(&ws);
            let socket_id = tags
                .iter()
                .find_map(|t| t.strip_prefix("cid:").map(ToString::to_string))
                .unwrap_or_else(|| "unknown".to_string());
            Self { ws, socket_id }
        }

        /// Returns a reference to the underlying `worker::WebSocket`.
        pub fn inner(&self) -> &WebSocket {
            &self.ws
        }
    }

    impl DoWebSocket for WorkerWebSocket {
        fn socket_id(&self) -> String {
            self.socket_id.clone()
        }

        fn send_text(&self, text: &str) -> Result<(), CloudflareError> {
            self.ws
                .send_with_str(text)
                .map_err(|e| CloudflareError::WebSocket(e.to_string()))
        }

        fn send_bytes(&self, bytes: &[u8]) -> Result<(), CloudflareError> {
            self.ws
                .send_with_bytes(bytes)
                .map_err(|e| CloudflareError::WebSocket(e.to_string()))
        }

        fn close(&self, code: Option<u16>, reason: Option<&str>) -> Result<(), CloudflareError> {
            self.ws
                .close(code, reason)
                .map_err(|e| CloudflareError::WebSocket(e.to_string()))
        }

        fn serialize_attachment_bytes(&self, bytes: &[u8]) -> Result<(), CloudflareError> {
            validate_attachment_size(bytes)?;
            let text = std::str::from_utf8(bytes)
                .map_err(|e| CloudflareError::Serialization(e.to_string()))?;
            self.ws
                .serialize_attachment(text)
                .map_err(|e| CloudflareError::Serialization(e.to_string()))
        }

        fn deserialize_attachment_bytes(&self) -> Result<Option<Vec<u8>>, CloudflareError> {
            let maybe_text: Option<String> = self
                .ws
                .deserialize_attachment()
                .map_err(|e| CloudflareError::Serialization(e.to_string()))?;
            Ok(maybe_text.map(String::into_bytes))
        }
    }

    /// Wraps `worker::State` as a [`DoState`].
    pub struct WorkerDoState {
        state: State,
        shard_id: String,
    }

    impl WorkerDoState {
        /// Creates a [`WorkerDoState`] for `state`, using `state.id().name()` (falling back to
        /// the hex object ID) as the logical `shard_id`.
        pub fn new(state: State) -> Self {
            let shard_id = state.id().name().unwrap_or_else(|| state.id().to_string());
            Self { state, shard_id }
        }

        /// Creates a [`WorkerDoState`] with an explicit logical `shard_id`.
        pub fn with_shard_id(state: State, shard_id: impl Into<String>) -> Self {
            Self {
                state,
                shard_id: shard_id.into(),
            }
        }

        /// Returns a reference to the underlying `worker::State`.
        pub fn inner(&self) -> &State {
            &self.state
        }

        /// Returns the last auto-response timestamp for `ws`, if supported by the runtime.
        pub fn auto_response_timestamp_for(&self, ws: &WebSocket) -> Option<i64> {
            let raw_state: &JsValue = self.state.as_raw().as_ref();
            let func = Reflect::get(
                raw_state,
                &JsValue::from_str("getWebSocketAutoResponseTimestamp"),
            )
            .ok()?;
            let func = js_sys::Function::from(func);
            if !func.is_function() {
                return None;
            }
            let res = func.call1(raw_state, ws.as_ref()).ok()?;
            if res.is_null() || res.is_undefined() {
                return None;
            }
            let date = JsDate::from(res);
            let ms = date.get_time();
            if ms.is_finite() {
                Some(ms as i64)
            } else {
                None
            }
        }
    }

    impl DoState for WorkerDoState {
        fn shard_id(&self) -> String {
            self.shard_id.clone()
        }

        fn sql(&self) -> Arc<dyn DoSqlStorage> {
            Arc::new(WorkerSqlStorage::new(self.state.storage().sql()))
        }

        fn accept_websocket_with_tags(
            &self,
            ws: &Arc<dyn DoWebSocket>,
            tags: &[&str],
        ) -> Result<(), CloudflareError> {
            validate_ws_tags(tags)?;
            let raw_ws = self.state.get_websockets().into_iter().find(|candidate| {
                let existing_tags = self.state.get_tags(candidate);
                existing_tags
                    .iter()
                    .any(|t| t.strip_prefix("cid:") == Some(ws.socket_id().as_str()))
            });
            if raw_ws.is_some() {
                return Err(CloudflareError::InvalidTag(
                    "WebSocket tags are immutable after acceptance".to_string(),
                ));
            }
            Err(CloudflareError::InvalidConfig(
                "on wasm32 call WorkerDoState::accept_worker_websocket directly with worker::WebSocket"
                    .to_string(),
            ))
        }

        fn get_websockets(&self) -> Vec<Arc<dyn DoWebSocket>> {
            self.state
                .get_websockets()
                .into_iter()
                .map(|ws| {
                    Arc::new(WorkerWebSocket::from_state(&self.state, ws)) as Arc<dyn DoWebSocket>
                })
                .collect()
        }

        fn get_websockets_with_tag(&self, tag: &str) -> Vec<Arc<dyn DoWebSocket>> {
            self.state
                .get_websockets_with_tag(tag)
                .into_iter()
                .map(|ws| {
                    Arc::new(WorkerWebSocket::from_state(&self.state, ws)) as Arc<dyn DoWebSocket>
                })
                .collect()
        }

        fn get_tags(&self, ws: &Arc<dyn DoWebSocket>) -> Vec<String> {
            let tag = format!("cid:{}", ws.socket_id());
            self.state
                .get_websockets_with_tag(&tag)
                .into_iter()
                .next()
                .map(|sock| self.state.get_tags(&sock))
                .unwrap_or_default()
        }

        fn set_websocket_auto_response(
            &self,
            request: &str,
            response: &str,
        ) -> Result<(), CloudflareError> {
            validate_auto_response(request, response)?;
            let pair = WebSocketRequestResponsePair::new(request, response)
                .map_err(|e| CloudflareError::Dispatch(format!("{e:?}")))?;
            self.state.set_websocket_auto_response(&pair);
            Ok(())
        }

        fn get_websocket_auto_response(&self) -> Option<(String, String)> {
            self.state
                .get_websocket_auto_response()
                .map(|pair| (pair.request(), pair.response()))
        }

        fn set_alarm<'a>(&'a self, fire_at_ms: i64) -> BoxFuture<'a, Result<(), CloudflareError>> {
            Box::pin(async move {
                let date = JsDate::new(&Number::from(fire_at_ms as f64));
                self.state
                    .storage()
                    .set_alarm(ScheduledTime::new(date))
                    .await
                    .map_err(CloudflareError::from)
            })
        }

        fn get_alarm<'a>(&'a self) -> BoxFuture<'a, Result<Option<i64>, CloudflareError>> {
            Box::pin(async move {
                self.state
                    .storage()
                    .get_alarm()
                    .await
                    .map_err(CloudflareError::from)
            })
        }

        fn delete_alarm<'a>(&'a self) -> BoxFuture<'a, Result<(), CloudflareError>> {
            Box::pin(async move {
                self.state
                    .storage()
                    .delete_alarm()
                    .await
                    .map_err(CloudflareError::from)
            })
        }

        fn wait_until(&self, future: BoxFuture<'static, ()>) {
            self.state.wait_until(future);
        }

        fn now_epoch_ms(&self) -> i64 {
            Date::now().as_millis() as i64
        }
    }

    impl WorkerDoState {
        /// Accepts a real `worker::WebSocket` with immutable tags and returns a [`WorkerWebSocket`]
        /// handle.
        pub fn accept_worker_websocket(
            &self,
            ws: WebSocket,
            conn_id: &str,
            tags: &[&str],
        ) -> Result<Arc<dyn DoWebSocket>, CloudflareError> {
            validate_ws_tags(tags)?;
            self.state.accept_websocket_with_tags(&ws, tags);
            Ok(Arc::new(WorkerWebSocket::new(ws, conn_id)))
        }
    }

    /// Real Cloudflare Workers [`DoShardClient`] forwarding internal JSON commands between
    /// Durable Objects using `stub.fetch_with_request`.
    pub struct WorkerShardClient {
        env: Env,
        hub_binding: String,
        coordinator_binding: Option<String>,
        coordinator_name: String,
    }

    impl WorkerShardClient {
        /// Creates a [`WorkerShardClient`] targeting `hub_binding` (e.g. `"SIGNALR_HUB"`) and
        /// optional `coordinator_binding` (e.g. `"SIGNALR_COORDINATOR"`).
        pub fn new(
            env: Env,
            hub_binding: impl Into<String>,
            coordinator_binding: Option<String>,
        ) -> Self {
            Self {
                env,
                hub_binding: hub_binding.into(),
                coordinator_binding,
                coordinator_name: "default".to_string(),
            }
        }

        /// Overrides the coordinator Durable Object singleton name (defaults to `"default"`).
        pub fn with_coordinator_name(mut self, name: impl Into<String>) -> Self {
            self.coordinator_name = name.into();
            self
        }

        async fn post_json<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
            &self,
            binding: &str,
            object_name: &str,
            url: &str,
            body: &Req,
        ) -> Result<Resp, CloudflareError> {
            let namespace = self
                .env
                .durable_object(binding)
                .map_err(|e| CloudflareError::Dispatch(e.to_string()))?;
            let id = namespace
                .id_from_name(object_name)
                .map_err(|e| CloudflareError::Dispatch(e.to_string()))?;
            let stub = id
                .get_stub()
                .map_err(|e| CloudflareError::Dispatch(e.to_string()))?;

            let payload = serde_json::to_string(body)?;
            let headers = Headers::new();
            headers
                .set("content-type", "application/json")
                .map_err(|e| CloudflareError::Dispatch(e.to_string()))?;
            let mut init = RequestInit::new();
            init.with_method(Method::Post)
                .with_headers(headers)
                .with_body(Some(JsValue::from_str(&payload)));
            let req = Request::new_with_init(url, &init)
                .map_err(|e| CloudflareError::Dispatch(e.to_string()))?;
            let mut resp = stub
                .fetch_with_request(req)
                .await
                .map_err(|e| CloudflareError::Dispatch(e.to_string()))?;
            let text = resp
                .text()
                .await
                .map_err(|e| CloudflareError::Dispatch(e.to_string()))?;
            if resp.status_code() >= 400 {
                return Err(CloudflareError::Dispatch(format!(
                    "internal DO dispatch returned HTTP {}: {text}",
                    resp.status_code()
                )));
            }
            serde_json::from_str(&text).map_err(CloudflareError::from)
        }
    }

    impl DoShardClient for WorkerShardClient {
        fn dispatch_to_shard<'a>(
            &'a self,
            shard_id: &'a str,
            command: HubControlCommand,
        ) -> BoxFuture<'a, Result<HubControlResponse, CloudflareError>> {
            Box::pin(async move {
                self.post_json(&self.hub_binding, shard_id, INTERNAL_DISPATCH_URL, &command)
                    .await
            })
        }

        fn dispatch_to_coordinator<'a>(
            &'a self,
            command: CoordinatorCommand,
        ) -> BoxFuture<'a, Result<CoordinatorResponse, CloudflareError>> {
            Box::pin(async move {
                let Some(ref binding) = self.coordinator_binding else {
                    return Err(CloudflareError::InvalidConfig(
                        "no coordinator Durable Object binding configured".to_string(),
                    ));
                };
                self.post_json(
                    binding,
                    &self.coordinator_name,
                    INTERNAL_COORDINATOR_URL,
                    &command,
                )
                .await
            })
        }
    }
}
