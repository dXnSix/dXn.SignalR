//! Deterministic Tier 1 `MockDoHost` test harness backed by real in-memory `rusqlite`.
//!
//! Enforces exact Cloudflare Durable Object Hibernation hard limits (16,384 B attachment cap,
//! max 10 immutable WS tags, max 256 chars/tag, no tag mutation, UTF-8 text auto-response <=
//! 2,048 chars), simulates edge auto-response without waking the DO, supports full
//! `simulate_hibernation()` (dropping and reconstructing DO instances from surviving SQLite +
//! WebSockets + attachments), and routes multi-shard inter-DO `/__dispatch` & `/__coordinator`.

#![allow(dead_code)]

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicI64, AtomicUsize, Ordering},
        Arc, Mutex, PoisonError,
    },
};

use dxn_signalr_cloudflare::{
    validate_attachment_size, validate_auto_response, validate_ws_tags, CloudflareError,
    CoordinatorCommand, CoordinatorResponse, DoLocalLifetimeManager, DoShardClient, DoSqlStorage,
    DoState, DoWebSocket, HubControlCommand, HubControlResponse,
    MultiShardCloudflareLifetimeManager, SignalRCoordinatorCore, SignalRHubDoCore, SqlRow,
    SqlValue, UpgradeMetadata,
};
use dxn_signalr_protocol::BoxFuture;
use dxn_signalr_server::{Hub, RawFrame};
use rusqlite::{
    types::{Value as RusqliteValue, ValueRef},
    Connection,
};

// ================================================================================================
// Real in-memory rusqlite DoSqlStorage
// ================================================================================================

pub struct RusqliteDoStorage {
    conn: Mutex<Connection>,
    query_count: AtomicUsize,
}

impl RusqliteDoStorage {
    pub fn open_in_memory() -> Self {
        let conn = Connection::open_in_memory().expect("open in-memory SQLite");
        Self {
            conn: Mutex::new(conn),
            query_count: AtomicUsize::new(0),
        }
    }

    pub fn query_count(&self) -> usize {
        self.query_count.load(Ordering::SeqCst)
    }

    pub fn reset_query_count(&self) {
        self.query_count.store(0, Ordering::SeqCst);
    }
}

fn to_rusqlite_value(v: &SqlValue) -> RusqliteValue {
    match v {
        SqlValue::Null => RusqliteValue::Null,
        SqlValue::Integer(i) => RusqliteValue::Integer(*i),
        SqlValue::Float(f) => RusqliteValue::Real(*f),
        SqlValue::Text(s) => RusqliteValue::Text(s.clone()),
        SqlValue::Blob(b) => RusqliteValue::Blob(b.clone()),
    }
}

fn from_rusqlite_value(v: ValueRef<'_>) -> SqlValue {
    match v {
        ValueRef::Null => SqlValue::Null,
        ValueRef::Integer(i) => SqlValue::Integer(i),
        ValueRef::Real(f) => SqlValue::Float(f),
        ValueRef::Text(bytes) => SqlValue::Text(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => SqlValue::Blob(bytes.to_vec()),
    }
}

impl DoSqlStorage for RusqliteDoStorage {
    fn exec(&self, query: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>, CloudflareError> {
        self.query_count.fetch_add(1, Ordering::SeqCst);
        let conn = self.conn.lock().unwrap_or_else(PoisonError::into_inner);
        let mut stmt = conn
            .prepare(query)
            .map_err(|e| CloudflareError::Storage(format!("prepare failed ({query}): {e}")))?;
        let col_count = stmt.column_count();
        let owned_params: Vec<RusqliteValue> = params.iter().map(to_rusqlite_value).collect();
        let param_refs: Vec<&dyn rusqlite::ToSql> = owned_params
            .iter()
            .map(|v| v as &dyn rusqlite::ToSql)
            .collect();

        if col_count == 0 {
            stmt.execute(param_refs.as_slice())
                .map_err(|e| CloudflareError::Storage(format!("execute failed ({query}): {e}")))?;
            return Ok(Vec::new());
        }

        let mut rows_out = Vec::new();
        let mut rows = stmt
            .query(param_refs.as_slice())
            .map_err(|e| CloudflareError::Storage(format!("query failed ({query}): {e}")))?;
        while let Some(row) = rows
            .next()
            .map_err(|e| CloudflareError::Storage(format!("row next failed: {e}")))?
        {
            let mut vals = Vec::with_capacity(col_count);
            for i in 0..col_count {
                let vr = row
                    .get_ref(i)
                    .map_err(|e| CloudflareError::Storage(format!("column {i} failed: {e}")))?;
                vals.push(from_rusqlite_value(vr));
            }
            rows_out.push(vals);
        }
        Ok(rows_out)
    }
}

// ================================================================================================
// MockWebSocket with exact Cloudflare attachment ceiling & auto-response timestamp tracking
// ================================================================================================

pub struct MockWebSocket {
    id: String,
    outbound: Mutex<VecDeque<RawFrame>>,
    closed: Mutex<Option<(Option<u16>, Option<String>)>>,
    attachment: Mutex<Option<Vec<u8>>>,
    auto_response_ts: AtomicI64,
    attachment_reads: AtomicUsize,
    fail_writes: Mutex<Option<String>>,
}

impl MockWebSocket {
    pub fn new(id: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            id: id.into(),
            outbound: Mutex::new(VecDeque::new()),
            closed: Mutex::new(None),
            attachment: Mutex::new(None),
            auto_response_ts: AtomicI64::new(-1),
            attachment_reads: AtomicUsize::new(0),
            fail_writes: Mutex::new(None),
        })
    }

    pub fn pop_outbound(&self) -> Option<RawFrame> {
        self.outbound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
    }

    pub fn drain_outbound(&self) -> Vec<RawFrame> {
        self.outbound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
            .collect()
    }

    pub fn closed_state(&self) -> Option<(Option<u16>, Option<String>)> {
        self.closed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn attachment_len(&self) -> Option<usize> {
        self.attachment
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(Vec::len)
    }

    pub fn attachment_read_count(&self) -> usize {
        self.attachment_reads.load(Ordering::SeqCst)
    }

    pub fn reset_attachment_read_count(&self) {
        self.attachment_reads.store(0, Ordering::SeqCst);
    }

    pub fn set_auto_response_timestamp(&self, ts_ms: i64) {
        self.auto_response_ts.store(ts_ms, Ordering::SeqCst);
    }

    pub fn fail_next_writes(&self, msg: impl Into<String>) {
        *self
            .fail_writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(msg.into());
    }
}

impl DoWebSocket for MockWebSocket {
    fn socket_id(&self) -> String {
        self.id.clone()
    }

    fn send_text(&self, text: &str) -> Result<(), CloudflareError> {
        if let Some(ref err) = *self
            .fail_writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
        {
            return Err(CloudflareError::WebSocket(err.clone()));
        }
        self.outbound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(RawFrame::Text(text.to_string()));
        Ok(())
    }

    fn send_bytes(&self, bytes: &[u8]) -> Result<(), CloudflareError> {
        if let Some(ref err) = *self
            .fail_writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
        {
            return Err(CloudflareError::WebSocket(err.clone()));
        }
        self.outbound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(RawFrame::Binary(bytes.to_vec()));
        Ok(())
    }

    fn close(&self, code: Option<u16>, reason: Option<&str>) -> Result<(), CloudflareError> {
        let mut guard = self.closed.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some((code, reason.map(ToString::to_string)));
        }
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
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
        self.attachment_reads.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .attachment
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone())
    }

    fn auto_response_timestamp_ms(&self) -> Option<i64> {
        let ts = self.auto_response_ts.load(Ordering::SeqCst);
        if ts >= 0 {
            Some(ts)
        } else {
            None
        }
    }
}

// ================================================================================================
// MockDoState — durable across simulated hibernations!
// ================================================================================================

struct AcceptedSocketEntry {
    ws: Arc<dyn DoWebSocket>,
    tags: Vec<String>,
}

pub struct MockDoState {
    shard_id: String,
    sql: Arc<RusqliteDoStorage>,
    sockets: Mutex<HashMap<String, AcceptedSocketEntry>>,
    auto_response: Mutex<Option<(String, String)>>,
    alarm_ms: Mutex<Option<i64>>,
    now_ms: AtomicI64,
    pending_wait_until: Mutex<Vec<BoxFuture<'static, ()>>>,
    edge_auto_response_count: AtomicUsize,
    do_wake_count: AtomicUsize,
}

impl MockDoState {
    pub fn new(shard_id: impl Into<String>, initial_now_ms: i64) -> Arc<Self> {
        Arc::new(Self {
            shard_id: shard_id.into(),
            sql: Arc::new(RusqliteDoStorage::open_in_memory()),
            sockets: Mutex::new(HashMap::new()),
            auto_response: Mutex::new(None),
            alarm_ms: Mutex::new(None),
            now_ms: AtomicI64::new(initial_now_ms),
            pending_wait_until: Mutex::new(Vec::new()),
            edge_auto_response_count: AtomicUsize::new(0),
            do_wake_count: AtomicUsize::new(0),
        })
    }

    pub fn rusqlite(&self) -> &Arc<RusqliteDoStorage> {
        &self.sql
    }

    pub fn advance_ms(&self, delta_ms: i64) -> i64 {
        self.now_ms.fetch_add(delta_ms, Ordering::SeqCst) + delta_ms
    }

    pub fn set_now_ms(&self, ts_ms: i64) {
        self.now_ms.store(ts_ms, Ordering::SeqCst);
    }

    pub fn current_alarm_ms(&self) -> Option<i64> {
        *self.alarm_ms.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn edge_auto_response_count(&self) -> usize {
        self.edge_auto_response_count.load(Ordering::SeqCst)
    }

    pub fn do_wake_count(&self) -> usize {
        self.do_wake_count.load(Ordering::SeqCst)
    }

    pub fn reset_counters(&self) {
        self.edge_auto_response_count.store(0, Ordering::SeqCst);
        self.do_wake_count.store(0, Ordering::SeqCst);
    }

    /// Simulates Cloudflare's runtime removing a closed/evicted WebSocket from `get_websockets()`.
    pub fn remove_socket(&self, socket_id: &str) {
        self.sockets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(socket_id);
    }

    /// Explicitly rejects configuring a binary auto-response (Cloudflare only supports UTF-8 text
    /// request/response auto-response pairs).
    pub fn set_binary_auto_response(
        &self,
        _req: &[u8],
        _resp: &[u8],
    ) -> Result<(), CloudflareError> {
        Err(CloudflareError::LimitExceeded(
            "Cloudflare WebSocket auto-response only supports UTF-8 text pairs, not binary frames"
                .to_string(),
        ))
    }

    /// Simulates attempting to mutate tags on an already accepted WebSocket (strictly forbidden).
    pub fn try_mutate_tags(
        &self,
        ws: &Arc<dyn DoWebSocket>,
        new_tags: &[&str],
    ) -> Result<(), CloudflareError> {
        let guard = self.sockets.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.contains_key(&ws.socket_id()) {
            return Err(CloudflareError::InvalidTag(format!(
                "Cannot mutate tags to {:?}: Cloudflare WebSocket tags are immutable after acceptance",
                new_tags
            )));
        }
        Err(CloudflareError::InvalidTag(
            "WebSocket has not been accepted yet".to_string(),
        ))
    }

    /// Simulates Cloudflare's edge routing of an inbound client WebSocket frame:
    /// - If it is a UTF-8 text frame matching `auto_response.request`, responds immediately at the
    ///   edge with `auto_response.response`, records the auto-response timestamp on `ws`, and
    ///   NEVER wakes `do_core.websocket_message`!
    /// - Otherwise wakes the DO and calls `do_core.websocket_message`.
    pub async fn deliver_client_frame<H: Hub>(
        &self,
        ws: &Arc<MockWebSocket>,
        frame: RawFrame,
        do_core: &SignalRHubDoCore<H>,
    ) -> Result<(), CloudflareError> {
        if let RawFrame::Text(ref text) = frame {
            let pair = self
                .auto_response
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            if let Some((req, resp)) = pair {
                if text == &req {
                    ws.send_text(&resp)?;
                    ws.set_auto_response_timestamp(self.now_epoch_ms());
                    self.edge_auto_response_count.fetch_add(1, Ordering::SeqCst);
                    return Ok(());
                }
            }
        }
        self.do_wake_count.fetch_add(1, Ordering::SeqCst);
        let dyn_ws: Arc<dyn DoWebSocket> = ws.clone();
        do_core.websocket_message(dyn_ws, frame).await
    }

    /// Drains and polls all queued `wait_until` futures to completion.
    pub async fn drain_wait_until(&self) {
        let futs = {
            let mut guard = self
                .pending_wait_until
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for fut in futs {
            fut.await;
        }
    }

    /// Extracts queued `wait_until` futures so tests can drive them concurrently with subsequent
    /// client frames via `futures_util::future::join`.
    pub fn take_wait_until(&self) -> Vec<BoxFuture<'static, ()>> {
        let mut guard = self
            .pending_wait_until
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *guard)
    }
}

impl DoState for MockDoState {
    fn shard_id(&self) -> String {
        self.shard_id.clone()
    }

    fn sql(&self) -> Arc<dyn DoSqlStorage> {
        self.sql.clone()
    }

    fn accept_websocket_with_tags(
        &self,
        ws: &Arc<dyn DoWebSocket>,
        tags: &[&str],
    ) -> Result<(), CloudflareError> {
        validate_ws_tags(tags)?;
        let mut guard = self.sockets.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.contains_key(&ws.socket_id()) {
            return Err(CloudflareError::InvalidTag(
                "WebSocket already accepted; tags are immutable".to_string(),
            ));
        }
        guard.insert(
            ws.socket_id(),
            AcceptedSocketEntry {
                ws: ws.clone(),
                tags: tags.iter().map(|s| (*s).to_string()).collect(),
            },
        );
        Ok(())
    }

    fn get_websockets(&self) -> Vec<Arc<dyn DoWebSocket>> {
        self.sockets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|e| !e.ws.is_closed())
            .map(|e| e.ws.clone())
            .collect()
    }

    fn get_websockets_with_tag(&self, tag: &str) -> Vec<Arc<dyn DoWebSocket>> {
        self.sockets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|e| !e.ws.is_closed() && e.tags.iter().any(|t| t == tag))
            .map(|e| e.ws.clone())
            .collect()
    }

    fn get_tags(&self, ws: &Arc<dyn DoWebSocket>) -> Vec<String> {
        self.sockets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&ws.socket_id())
            .map(|e| e.tags.clone())
            .unwrap_or_default()
    }

    fn set_websocket_auto_response(
        &self,
        request: &str,
        response: &str,
    ) -> Result<(), CloudflareError> {
        validate_auto_response(request, response)?;
        *self
            .auto_response
            .lock()
            .unwrap_or_else(PoisonError::into_inner) =
            Some((request.to_string(), response.to_string()));
        Ok(())
    }

    fn get_websocket_auto_response(&self) -> Option<(String, String)> {
        self.auto_response
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set_alarm<'a>(&'a self, fire_at_ms: i64) -> BoxFuture<'a, Result<(), CloudflareError>> {
        Box::pin(async move {
            *self.alarm_ms.lock().unwrap_or_else(PoisonError::into_inner) = Some(fire_at_ms);
            Ok(())
        })
    }

    fn get_alarm<'a>(&'a self) -> BoxFuture<'a, Result<Option<i64>, CloudflareError>> {
        Box::pin(async move { Ok(*self.alarm_ms.lock().unwrap_or_else(PoisonError::into_inner)) })
    }

    fn delete_alarm<'a>(&'a self) -> BoxFuture<'a, Result<(), CloudflareError>> {
        Box::pin(async move {
            *self.alarm_ms.lock().unwrap_or_else(PoisonError::into_inner) = None;
            Ok(())
        })
    }

    fn wait_until(&self, future: BoxFuture<'static, ()>) {
        self.pending_wait_until
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(future);
    }

    fn now_epoch_ms(&self) -> i64 {
        self.now_ms.load(Ordering::SeqCst)
    }
}

// ================================================================================================
// MockDoHost<H> — owns a live DO instance and can drop/reconstruct it via simulate_hibernation()
// ================================================================================================

pub struct MockDoHost<H: Hub> {
    state: Arc<MockDoState>,
    factory: Box<dyn Fn(Arc<dyn DoState>) -> SignalRHubDoCore<H> + Send + Sync>,
    core: Option<SignalRHubDoCore<H>>,
    hibernation_count: usize,
}

impl<H: Hub> MockDoHost<H> {
    pub fn new(
        shard_id: impl Into<String>,
        initial_now_ms: i64,
        factory: impl Fn(Arc<dyn DoState>) -> SignalRHubDoCore<H> + Send + Sync + 'static,
    ) -> Self {
        let state = MockDoState::new(shard_id, initial_now_ms);
        let core = factory(state.clone());
        Self {
            state,
            factory: Box::new(factory),
            core: Some(core),
            hibernation_count: 0,
        }
    }

    pub fn state(&self) -> &Arc<MockDoState> {
        &self.state
    }

    pub fn core(&self) -> &SignalRHubDoCore<H> {
        self.core.as_ref().expect("DO core is instantiated")
    }

    pub fn hibernation_count(&self) -> usize {
        self.hibernation_count
    }

    /// Completely drops the in-memory `SignalRHubDoCore<H>` (evicting all ephemeral RAM caches,
    /// protocol caches, HTTP features, and active stream maps) and reconstructs a brand-new
    /// instance solely from surviving `MockDoState` (SQLite + accepted hibernatable WebSockets +
    /// attachments + alarm slot).
    pub fn simulate_hibernation(&mut self) {
        self.core = None;
        self.hibernation_count += 1;
        self.core = Some((self.factory)(self.state.clone()));
    }

    pub async fn connect_client(&self, conn_id: &str, user_id: Option<&str>) -> Arc<MockWebSocket> {
        let ws = MockWebSocket::new(conn_id);
        let meta = UpgradeMetadata {
            connection_id: conn_id.to_string(),
            user_id: user_id.map(ToString::to_string),
            auth_type: user_id.map(|_| "Bearer".to_string()),
            claims: Vec::new(),
            hub_path: "/test".to_string(),
            headers: Default::default(),
            query: Default::default(),
        };
        let dyn_ws: Arc<dyn DoWebSocket> = ws.clone();
        self.core()
            .accept_websocket(dyn_ws, meta)
            .await
            .expect("accept_websocket");
        ws
    }

    pub async fn deliver(&self, ws: &Arc<MockWebSocket>, frame: RawFrame) {
        self.state
            .deliver_client_frame(ws, frame, self.core())
            .await
            .expect("deliver_client_frame");
    }

    pub async fn close_client(
        &self,
        ws: &Arc<MockWebSocket>,
        code: u16,
        reason: &str,
        clean: bool,
    ) {
        self.state.remove_socket(&ws.socket_id());
        let dyn_ws: Arc<dyn DoWebSocket> = ws.clone();
        self.core()
            .websocket_close(dyn_ws, code, reason, clean)
            .await
            .expect("websocket_close");
    }
}

// ================================================================================================
// MockMultiShardCluster — Multi-DO router + real SQLite SignalRCoordinatorCore
// ================================================================================================

struct ClusterInner {
    coordinator_state: Arc<MockDoState>,
    coordinator: SignalRCoordinatorCore,
    shards: HashMap<String, Arc<MultiShardCloudflareLifetimeManager>>,
    shard_states: HashMap<String, Arc<MockDoState>>,
    next_shard_id: u64,
}

pub struct MockMultiShardCluster {
    inner: Mutex<ClusterInner>,
    published_messages: AtomicUsize,
}

impl MockMultiShardCluster {
    pub fn new(initial_now_ms: i64) -> Arc<Self> {
        let coord_state = MockDoState::new("coordinator", initial_now_ms);
        let coord = SignalRCoordinatorCore::new(coord_state.clone(), None)
            .expect("init SignalRCoordinatorCore");
        Arc::new(Self {
            inner: Mutex::new(ClusterInner {
                coordinator_state: coord_state,
                coordinator: coord,
                shards: HashMap::new(),
                shard_states: HashMap::new(),
                next_shard_id: 0,
            }),
            published_messages: AtomicUsize::new(0),
        })
    }

    pub fn published_messages(&self) -> usize {
        self.published_messages.load(Ordering::SeqCst)
    }

    /// Creates a new Durable Object shard with its own isolated `MockDoState` + in-memory
    /// `rusqlite` database, wired into this multi-shard cluster.
    pub fn create_shard(self: &Arc<Self>) -> Arc<MultiShardCloudflareLifetimeManager> {
        let shard_id = {
            let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            g.next_shard_id += 1;
            format!("do-shard-{}", g.next_shard_id)
        };
        let shard_state = MockDoState::new(shard_id.clone(), 1_700_000_000_000);
        let store = dxn_signalr_cloudflare::SqliteHubStore::new(shard_state.sql())
            .expect("init shard sqlite");
        let local = Arc::new(DoLocalLifetimeManager::new(shard_state.clone(), store));
        let client: Arc<dyn DoShardClient> = self.clone();
        let manager = Arc::new(MultiShardCloudflareLifetimeManager::new(local, client));

        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.shard_states.insert(shard_id.clone(), shard_state);
        g.shards.insert(shard_id, manager.clone());
        manager
    }

    /// Simulates simultaneous hibernation across `SignalRCoordinatorDO` AND every shard DO:
    /// drops and reconstructs both the coordinator and every shard's lifetime manager strictly
    /// from their surviving SQLite databases and hibernated WebSocket registries!
    pub fn simulate_hibernation_all(
        self: &Arc<Self>,
    ) -> HashMap<String, Arc<MultiShardCloudflareLifetimeManager>> {
        let client: Arc<dyn DoShardClient> = self.clone();
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        // Reconstruct SignalRCoordinatorCore from surviving coordinator SQLite state.
        g.coordinator =
            SignalRCoordinatorCore::new(g.coordinator_state.clone(), Some(client.clone()))
                .expect("rehydrate coordinator");

        let mut rebuilt = HashMap::new();
        for (shard_id, shard_state) in &g.shard_states {
            let store = dxn_signalr_cloudflare::SqliteHubStore::new(shard_state.sql())
                .expect("rehydrate shard sqlite");
            let local = Arc::new(DoLocalLifetimeManager::new(shard_state.clone(), store));
            let mgr = Arc::new(MultiShardCloudflareLifetimeManager::new(
                local,
                client.clone(),
            ));
            rebuilt.insert(shard_id.clone(), mgr);
        }
        g.shards = rebuilt.clone();
        rebuilt
    }

    /// Attaches `self` as the coordinator's `shard_client` so `CoordinatorCommand::Fanout`
    /// can push directly from `CloudflareHubContext::global`.
    pub fn enable_coordinator_fanout(self: &Arc<Self>) {
        let client: Arc<dyn DoShardClient> = self.clone();
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.coordinator = SignalRCoordinatorCore::new(g.coordinator_state.clone(), Some(client))
            .expect("coordinator with fanout");
    }

    pub fn shard_state(&self, shard_id: &str) -> Option<Arc<MockDoState>> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .shard_states
            .get(shard_id)
            .cloned()
    }
}

impl DoShardClient for MockMultiShardCluster {
    fn dispatch_to_shard<'a>(
        &'a self,
        shard_id: &'a str,
        command: HubControlCommand,
    ) -> BoxFuture<'a, Result<HubControlResponse, CloudflareError>> {
        Box::pin(async move {
            self.published_messages.fetch_add(1, Ordering::SeqCst);
            // Round-trip through JSON to mirror real `WorkerShardClient::post_json` wire semantics!
            let wire = serde_json::to_string(&command)?;
            let decoded_cmd: HubControlCommand = serde_json::from_str(&wire)?;
            let target = {
                let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
                g.shards.get(shard_id).cloned()
            };
            let Some(target) = target else {
                return Ok(HubControlResponse::ConnectionNotFound);
            };
            let resp = target.handle_internal_dispatch(decoded_cmd).await?;
            let resp_wire = serde_json::to_string(&resp)?;
            serde_json::from_str(&resp_wire).map_err(CloudflareError::from)
        })
    }

    fn dispatch_to_coordinator<'a>(
        &'a self,
        command: CoordinatorCommand,
    ) -> BoxFuture<'a, Result<CoordinatorResponse, CloudflareError>> {
        Box::pin(async move {
            self.published_messages.fetch_add(1, Ordering::SeqCst);
            // Round-trip through JSON to mirror real `WorkerShardClient::post_json` wire semantics!
            let wire = serde_json::to_string(&command)?;
            let command: CoordinatorCommand = serde_json::from_str(&wire)?;
            // Reconstruct a lightweight handle over coordinator's surviving SQLite + fanout client
            // so we never hold the cluster mutex across an `.await`!
            let (coord_state, has_fanout) = {
                let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
                (g.coordinator_state.clone(), true)
            };
            let client: Option<Arc<dyn DoShardClient>> = if has_fanout {
                // Note: create a non-owning clone reference via a lightweight router wrapper.
                None
            } else {
                None
            };
            // For `Fanout`, resolve target shards via coordinator SQLite first, then dispatch!
            if let CoordinatorCommand::Fanout { command: cmd } = command {
                let coord = SignalRCoordinatorCore::new(coord_state, client)?;
                let shards = match &cmd {
                    HubControlCommand::SendAll { .. } | HubControlCommand::SendAllExcept { .. } => {
                        match coord
                            .handle_command(CoordinatorCommand::ListAllShards)
                            .await?
                        {
                            CoordinatorResponse::Shards { shards } => shards,
                            _ => Vec::new(),
                        }
                    }
                    HubControlCommand::SendGroup { group, .. }
                    | HubControlCommand::SendGroupExcept { group, .. } => {
                        match coord
                            .handle_command(CoordinatorCommand::ShardsForGroup {
                                group: group.clone(),
                            })
                            .await?
                        {
                            CoordinatorResponse::Shards { shards } => shards,
                            _ => Vec::new(),
                        }
                    }
                    HubControlCommand::SendUser { user_id, .. } => {
                        match coord
                            .handle_command(CoordinatorCommand::ShardsForUser {
                                user_id: user_id.clone(),
                            })
                            .await?
                        {
                            CoordinatorResponse::Shards { shards } => shards,
                            _ => Vec::new(),
                        }
                    }
                    HubControlCommand::SendConnection { conn_id, .. }
                    | HubControlCommand::AddToGroup { conn_id, .. }
                    | HubControlCommand::RemoveFromGroup { conn_id, .. } => {
                        match coord
                            .handle_command(CoordinatorCommand::ShardForConnection {
                                conn_id: conn_id.clone(),
                            })
                            .await?
                        {
                            CoordinatorResponse::Shard { shard } => shard.into_iter().collect(),
                            _ => Vec::new(),
                        }
                    }
                    _ => match coord
                        .handle_command(CoordinatorCommand::ListAllShards)
                        .await?
                    {
                        CoordinatorResponse::Shards { shards } => shards,
                        _ => Vec::new(),
                    },
                };
                for shard in shards {
                    let _ = self.dispatch_to_shard(&shard, cmd.clone()).await;
                }
                return Ok(CoordinatorResponse::Ok);
            }

            let coord = SignalRCoordinatorCore::new(coord_state, None)?;
            let resp = coord.handle_command(command).await?;
            let resp_wire = serde_json::to_string(&resp)?;
            serde_json::from_str(&resp_wire).map_err(CloudflareError::from)
        })
    }
}
