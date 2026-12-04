use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicI32, AtomicU64, Ordering},
        Arc, Mutex, PoisonError,
    },
    time::{Duration, Instant},
};

use dxn_signalr_server::{CancellationToken, HubConnectionContext, ServerHubMessage};
use dxn_signalr_server_tokio::HttpConnectionManager;
use serde::Serialize;

const DESCRIBED_HEADERS: &[&str] = &[
    "user-agent",
    "x-signalr-user-agent",
    "x-requested-with",
    "accept",
    "x-tenant",
    "x-hook",
];

#[derive(Default)]
pub struct CancellationProbeState {
    active: AtomicI32,
    started: AtomicI32,
    canceled: AtomicI32,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CancellationProbeSnapshot {
    pub active: i32,
    pub started: i32,
    pub canceled: i32,
}

impl CancellationProbeState {
    pub fn start(&self) {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.active.fetch_add(1, Ordering::SeqCst);
    }

    pub fn finish(&self, canceled: bool) {
        if canceled {
            self.canceled.fetch_add(1, Ordering::SeqCst);
        }
        self.active.fetch_sub(1, Ordering::SeqCst);
    }

    pub fn snapshot(&self) -> CancellationProbeSnapshot {
        CancellationProbeSnapshot {
            active: self.active.load(Ordering::SeqCst),
            started: self.started.load(Ordering::SeqCst),
            canceled: self.canceled.load(Ordering::SeqCst),
        }
    }
}

#[derive(Default)]
struct InnerState {
    negotiate_counts: HashMap<String, i32>,
    negotiate_headers: HashMap<String, Vec<String>>,
    negotiate_delays: HashMap<String, Duration>,
    rejections: HashMap<String, Instant>,
    rejected_resumes: HashSet<String>,
    recorded_sends: HashMap<String, Vec<String>>,
    disconnect_counts: HashMap<String, i32>,
    disconnect_errors: HashMap<String, String>,
    client_results: HashMap<String, i32>,
    client_result_errors: HashMap<String, String>,
    authenticated_tokens: HashMap<String, (String, String)>,
    rotating_tokens: HashMap<String, i32>,
    cancellation_probes: HashMap<String, Arc<CancellationProbeState>>,
    transport_aborts: HashMap<String, i32>,
    stream_outcomes: HashMap<String, String>,
    hub_connections: HashMap<String, Arc<HubConnectionContext>>,
    connection_tokens: HashMap<String, String>,
    connection_transport_requests: HashMap<String, Vec<String>>,
    tcp_sockets: HashMap<u64, Arc<TcpAbortHandle>>,
    token_sockets: HashMap<String, u64>,
    stateful_sinks: HashMap<String, Arc<crate::runtime::StatefulFrameSink>>,
}

/// Handle allowing test controls (`AbortPhysicalTransport`) to abruptly sever a live TCP socket
/// (mirroring Kestrel's `HttpContext.Abort()`).
pub struct TcpAbortHandle {
    aborted: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

impl TcpAbortHandle {
    pub fn new() -> Self {
        Self {
            aborted: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        }
    }

    pub fn abort(&self) {
        self.aborted.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::SeqCst)
    }

    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }
}

#[derive(Clone)]
pub struct TestState {
    inner: Arc<Mutex<InnerState>>,
    client_closes: Arc<AtomicI32>,
    resume_rejections: Arc<AtomicI32>,
    rotating_generation: Arc<AtomicI32>,
    next_token_id: Arc<AtomicU64>,
    http_manager: Arc<HttpConnectionManager>,
    untrusted_tls_port: Arc<AtomicI32>,
}

impl TestState {
    pub fn new(http_manager: Arc<HttpConnectionManager>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(InnerState::default())),
            client_closes: Arc::new(AtomicI32::new(0)),
            resume_rejections: Arc::new(AtomicI32::new(0)),
            rotating_generation: Arc::new(AtomicI32::new(1)),
            next_token_id: Arc::new(AtomicU64::new(1)),
            http_manager,
            untrusted_tls_port: Arc::new(AtomicI32::new(0)),
        }
    }

    pub fn http_manager(&self) -> &Arc<HttpConnectionManager> {
        &self.http_manager
    }

    pub fn set_untrusted_tls_port(&self, port: u16) {
        self.untrusted_tls_port
            .store(i32::from(port), Ordering::SeqCst);
    }

    pub fn untrusted_tls_port(&self) -> i32 {
        self.untrusted_tls_port.load(Ordering::SeqCst)
    }

    pub fn reset(&self) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.negotiate_counts.clear();
        g.negotiate_headers.clear();
        g.negotiate_delays.clear();
        g.rejections.clear();
        g.rejected_resumes.clear();
        g.recorded_sends.clear();
        g.disconnect_counts.clear();
        g.disconnect_errors.clear();
        g.client_results.clear();
        g.client_result_errors.clear();
        g.authenticated_tokens.clear();
        g.rotating_tokens.clear();
        g.cancellation_probes.clear();
        g.transport_aborts.clear();
        g.stream_outcomes.clear();
        g.connection_transport_requests.clear();
        g.stateful_sinks.clear();
        self.client_closes.store(0, Ordering::SeqCst);
        self.resume_rejections.store(0, Ordering::SeqCst);
        self.rotating_generation.store(1, Ordering::SeqCst);
    }

    pub fn count_negotiate(&self, hub_path: &str) {
        let key = hub_path.to_ascii_lowercase();
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        *g.negotiate_counts.entry(key).or_insert(0) += 1;
    }

    pub fn negotiate_count(&self, hub_path: &str) -> i32 {
        let key = hub_path.to_ascii_lowercase();
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.negotiate_counts.get(&key).copied().unwrap_or(0)
    }

    pub fn record_negotiate(&self, hub_path: &str, lines: Vec<String>) {
        let key = hub_path.to_ascii_lowercase();
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.negotiate_headers.insert(key, lines);
    }

    pub fn negotiate_request(&self, hub_path: &str) -> Vec<String> {
        let key = hub_path.to_ascii_lowercase();
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.negotiate_headers.get(&key).cloned().unwrap_or_default()
    }

    pub fn delay_next_negotiation(&self, hub_path: &str, delay: Duration) {
        let key = hub_path.to_ascii_lowercase();
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.negotiate_delays.insert(key, delay);
    }

    pub fn take_negotiation_delay(&self, hub_path: &str) -> Option<Duration> {
        let key = hub_path.to_ascii_lowercase();
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.negotiate_delays.remove(&key)
    }

    pub fn reject_negotiation(&self, hub_path: &str, duration: Duration) {
        let key = hub_path.to_ascii_lowercase();
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.negotiate_counts.remove(&key);
        g.rejections.insert(key, Instant::now() + duration);
    }

    pub fn is_rejected(&self, hub_path: &str) -> bool {
        let key = hub_path.to_ascii_lowercase();
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.rejections
            .get(&key)
            .is_some_and(|until| Instant::now() < *until)
    }

    pub fn reject_next_resume(&self, token: &str) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.rejected_resumes.insert(token.to_string());
    }

    pub fn take_resume_rejection(&self, token: &str) -> bool {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if g.rejected_resumes.remove(token) {
            self.resume_rejections.fetch_add(1, Ordering::SeqCst);
            true
        } else {
            false
        }
    }

    pub fn resume_rejections(&self) -> i32 {
        self.resume_rejections.load(Ordering::SeqCst)
    }

    pub fn count_client_close(&self) {
        self.client_closes.fetch_add(1, Ordering::SeqCst);
    }

    pub fn client_close_messages(&self) -> i32 {
        self.client_closes.load(Ordering::SeqCst)
    }

    pub fn record_send(&self, connection_id: &str, value: String) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.recorded_sends
            .entry(connection_id.to_string())
            .or_default()
            .push(value);
    }

    pub fn recorded_sends(&self, connection_id: &str) -> Vec<String> {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.recorded_sends
            .get(connection_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn track_connected(&self, connection: Arc<HubConnectionContext>) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.hub_connections
            .insert(connection.connection_id().to_string(), connection);
    }

    pub fn track_disconnected(&self, connection_id: &str, error: Option<&str>) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.hub_connections.remove(connection_id);
        g.cancellation_probes.remove(connection_id);
        g.transport_aborts.remove(connection_id);
        *g.disconnect_counts
            .entry(connection_id.to_string())
            .or_insert(0) += 1;
        g.disconnect_errors
            .insert(connection_id.to_string(), error.unwrap_or("").to_string());
    }

    pub fn disconnect_count(&self, connection_id: &str) -> i32 {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.disconnect_counts.get(connection_id).copied().unwrap_or(0)
    }

    pub fn disconnect_error(&self, connection_id: &str) -> Option<String> {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.disconnect_errors.get(connection_id).cloned()
    }

    pub fn record_client_result(&self, connection_id: &str, value: i32) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.client_results.insert(connection_id.to_string(), value);
    }

    pub fn client_result(&self, connection_id: &str) -> Option<i32> {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.client_results.get(connection_id).copied()
    }

    pub fn record_client_result_error(&self, connection_id: &str, message: String) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.client_result_errors
            .insert(connection_id.to_string(), message);
    }

    pub fn take_client_result_error(&self, connection_id: &str) -> Option<String> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.client_result_errors.remove(connection_id)
    }

    pub fn schedule_close(&self, connection_id: &str, allow_reconnect: bool, delay: Duration) {
        let conn = {
            let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            g.hub_connections.get(connection_id).cloned()
        };
        if let Some(connection) = conn {
            let manager = self.http_manager.clone();
            let token = self.connection_token(connection_id);
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let close = ServerHubMessage::Close {
                    error: Some("Server requested close".to_string()),
                    allow_reconnect,
                };
                let _ = connection
                    .write_message(&close, &CancellationToken::none())
                    .await;
                tokio::time::sleep(Duration::from_millis(30)).await;
                connection.abort();
                if let Some(tok) = token {
                    if let Some(http_conn) = manager.try_get_connection(&tok) {
                        let _ = manager.dispose_and_remove(&http_conn, true).await;
                    }
                }
            });
        }
    }

    pub fn remember_connection_token(&self, connection_id: &str, token: String) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.connection_tokens.insert(connection_id.to_string(), token);
    }

    pub fn connection_token(&self, connection_id: &str) -> Option<String> {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.connection_tokens.get(connection_id).cloned()
    }

    pub fn remember_transport_request(&self, token_or_id: &str, lines: Vec<String>) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.connection_transport_requests
            .insert(token_or_id.to_string(), lines);
    }

    pub fn transport_request(&self, connection_id: &str, token: Option<&str>) -> Vec<String> {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(tok) = token {
            if let Some(lines) = g.connection_transport_requests.get(tok) {
                return lines.clone();
            }
        }
        g.connection_transport_requests
            .get(connection_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn remember_auth_token(&self, connection_token: &str, name: String, scheme: String) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.authenticated_tokens
            .insert(connection_token.to_string(), (name, scheme));
    }

    pub fn get_auth_token_user(&self, connection_token: &str) -> Option<(String, String)> {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.authenticated_tokens.get(connection_token).cloned()
    }

    pub fn issue_rotating_token(&self) -> String {
        let gen = self.rotating_generation.load(Ordering::SeqCst);
        let seq = self.next_token_id.fetch_add(1, Ordering::SeqCst);
        let token = format!("rotating-{gen}-{seq:016x}");
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.rotating_tokens.insert(token.clone(), gen);
        token
    }

    pub fn rotate_tokens(&self) -> i32 {
        self.rotating_generation.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn validate_rotating_token(&self, token: &str) -> Option<i32> {
        let current = self.rotating_generation.load(Ordering::SeqCst);
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.rotating_tokens
            .get(token)
            .copied()
            .filter(|&gen| gen == current)
    }

    pub fn reset_cancellation_probe(&self, connection_id: &str) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.cancellation_probes.insert(
            connection_id.to_string(),
            Arc::new(CancellationProbeState::default()),
        );
    }

    pub fn cancellation_probe(&self, connection_id: &str) -> Arc<CancellationProbeState> {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.cancellation_probes
            .entry(connection_id.to_string())
            .or_insert_with(|| Arc::new(CancellationProbeState::default()))
            .clone()
    }

    pub fn increment_transport_abort(&self, connection_id: &str) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        *g.transport_aborts
            .entry(connection_id.to_string())
            .or_insert(0) += 1;
    }

    pub fn transport_abort_count(&self, connection_id: &str) -> i32 {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.transport_aborts.get(connection_id).copied().unwrap_or(0)
    }

    pub fn record_stream_outcome(&self, connection_id: &str, outcome: String) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.stream_outcomes.insert(connection_id.to_string(), outcome);
    }

    pub fn stream_outcome(&self, connection_id: &str) -> String {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.stream_outcomes
            .get(connection_id)
            .cloned()
            .unwrap_or_else(|| "none".to_string())
    }

    pub fn register_tcp_socket(&self, id: u64, handle: Arc<TcpAbortHandle>) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.tcp_sockets.insert(id, handle);
    }

    pub fn unregister_tcp_socket(&self, id: u64) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.tcp_sockets.remove(&id);
    }

    pub fn bind_token_socket(&self, token_or_id: &str, socket_id: u64) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.token_sockets.insert(token_or_id.to_string(), socket_id);
    }

    pub fn abort_token_socket(&self, token_or_id: &str) -> bool {
        let handle = {
            let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            g.token_sockets
                .get(token_or_id)
                .and_then(|sid| g.tcp_sockets.get(sid).cloned())
        };
        if let Some(h) = handle {
            h.abort();
            true
        } else {
            false
        }
    }

    pub fn register_stateful_sink(
        &self,
        connection_id: &str,
        token: Option<&str>,
        sink: Arc<crate::runtime::StatefulFrameSink>,
    ) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.stateful_sinks
            .insert(connection_id.to_string(), sink.clone());
        if let Some(tok) = token {
            g.stateful_sinks.insert(tok.to_string(), sink);
        }
    }

    pub fn unregister_stateful_sink(&self, connection_id: &str, token: Option<&str>) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.stateful_sinks.remove(connection_id);
        if let Some(tok) = token {
            g.stateful_sinks.remove(tok);
        }
    }

    pub async fn pause_stateful_sink(&self, token_or_id: &str) {
        let sink = {
            let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            g.stateful_sinks.get(token_or_id).cloned()
        };
        if let Some(s) = sink {
            s.pause_for_resume().await;
        }
    }
}

pub fn describe_http_request(
    headers: &http::HeaderMap,
    query: Option<&str>,
    version: http::Version,
    connection_tag: &str,
) -> Vec<String> {
    let mut lines = Vec::new();
    for &name in DESCRIBED_HEADERS {
        let values: Vec<&str> = headers
            .get_all(name)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .collect();
        if !values.is_empty() {
            lines.push(format!("{name}: {}", values.join(", ")));
        }
    }
    let has_auth = headers.contains_key(http::header::AUTHORIZATION);
    let has_access_token = query.is_some_and(|q| {
        q.split('&').any(|pair| {
            pair.split_once('=')
                .is_some_and(|(k, _)| k == "access_token")
        })
    });
    let proto = match version {
        http::Version::HTTP_10 => "HTTP/1.0",
        http::Version::HTTP_11 => "HTTP/1.1",
        http::Version::HTTP_2 => "HTTP/2",
        http::Version::HTTP_3 => "HTTP/3",
        _ => "HTTP/1.1",
    };
    lines.push(format!(
        "authorization: {}",
        if has_auth { "present" } else { "absent" }
    ));
    lines.push(format!(
        "access_token: {}",
        if has_access_token {
            "present"
        } else {
            "absent"
        }
    ));
    lines.push(format!("protocol: {proto}"));
    lines.push(format!("connection: {connection_tag}"));
    lines
}

pub fn describe_btree_request(
    headers: &std::collections::BTreeMap<String, String>,
    query: &std::collections::BTreeMap<String, String>,
    connection_tag: &str,
) -> Vec<String> {
    let mut lines = Vec::new();
    for &name in DESCRIBED_HEADERS {
        if let Some(value) = headers.get(name) {
            lines.push(format!("{name}: {value}"));
        }
    }
    lines.push(format!(
        "authorization: {}",
        if headers.contains_key("authorization") {
            "present"
        } else {
            "absent"
        }
    ));
    lines.push(format!(
        "access_token: {}",
        if query.contains_key("access_token") {
            "present"
        } else {
            "absent"
        }
    ));
    lines.push("protocol: HTTP/1.1".to_string());
    lines.push(format!("connection: {connection_tag}"));
    lines
}
