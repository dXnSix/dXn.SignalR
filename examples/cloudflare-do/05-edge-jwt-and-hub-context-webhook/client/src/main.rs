//! Interactive Rust `dxn-signalr-client` host for Example 05 (Edge HS256 JWT + Webhook Push).
//!
//! Verifies 4 edge security invariants (`/__dispatch` 403, unauthenticated `/negotiate` 401,
//! `X-SignalR-User-Id` anti-spoof header stripping, and `POST /webhooks/order-event` push via
//! `CloudflareHubContext`), then runs a local Axum HTTP UI on `127.0.0.1:$CLIENT_PORT` backed by
//! real Rust `dxn-signalr-client` calls and `JwtHs256Validator::sign_jwt`.

use std::{
    collections::VecDeque,
    convert::Infallible,
    env,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{get, post},
    Json, Router,
};
use bytes::Bytes;
use dxn_signalr_client::{CallbackHandler, SignalRClient};
use dxn_signalr_cloudflare::JwtHs256Validator;
use futures_util::{stream, Stream};
use http::{Method, Request};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc, Mutex},
};
use url::Url;

const DEFAULT_JWT_SECRET: &[u8] = b"dxn-signalr-ex-05-jwt-hs256-secret-change-in-prod";
const DEFAULT_WEBHOOK_KEY: &str = "dxn-signalr-ex-05-webhook-key-change-in-prod";
const MAX_ALERTS: usize = 80;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuthProfile {
    connection_id: String,
    user_id: Option<String>,
    auth_type: Option<String>,
    role: Option<String>,
    auth_source: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct AlertEntry {
    title: String,
    body: String,
    kind: String,
    timestamp_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    State { snapshot: Box<StateSnapshot> },
    Alert { alert: AlertEntry },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    worker_url: String,
    active_jwt: String,
    profile: Option<AuthProfile>,
    subscribed_groups: Vec<String>,
    alerts: Vec<AlertEntry>,
}

struct ActiveOrdersClient {
    client: SignalRClient,
    cleanups: Vec<Box<dyn FnOnce() + Send>>,
}

impl ActiveOrdersClient {
    fn shutdown(mut self) {
        for cleanup in self.cleanups.drain(..) {
            cleanup();
        }
        self.client.disconnect();
    }
}

struct SharedData {
    connected: bool,
    active_jwt: String,
    profile: Option<AuthProfile>,
    subscribed_groups: Vec<String>,
    alerts: VecDeque<AlertEntry>,
}

#[derive(Clone)]
struct AppState {
    worker_url: Url,
    host: String,
    port: Option<i32>,
    secure: bool,
    web_root: PathBuf,
    active: Arc<Mutex<Option<ActiveOrdersClient>>>,
    data: Arc<Mutex<SharedData>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    async fn snapshot(&self) -> StateSnapshot {
        let d = self.data.lock().await;
        StateSnapshot {
            connected: d.connected,
            worker_url: self.worker_url.to_string(),
            active_jwt: d.active_jwt.clone(),
            profile: d.profile.clone(),
            subscribed_groups: d.subscribed_groups.clone(),
            alerts: d.alerts.iter().cloned().collect(),
        }
    }

    async fn push_alert(&self, title: String, body: String, kind: &str) {
        let alert = AlertEntry {
            title,
            body,
            kind: kind.to_string(),
            timestamp_ms: now_ms(),
        };
        {
            let mut d = self.data.lock().await;
            if d.alerts.len() >= MAX_ALERTS {
                d.alerts.pop_front();
            }
            d.alerts.push_back(alert.clone());
        }
        let _ = self.events_tx.send(UiEvent::Alert { alert });
    }

    async fn broadcast_state(&self) {
        let snapshot = self.snapshot().await;
        let _ = self.events_tx.send(UiEvent::State {
            snapshot: Box::new(snapshot),
        });
    }

    async fn connect_with_jwt(
        &self,
        jwt: String,
        merchant: Option<&str>,
    ) -> Result<StateSnapshot, String> {
        if let Some(old) = self.active.lock().await.take() {
            old.shutdown();
        }

        let host = self.host.clone();
        let port = self.port;
        let secure = self.secure;
        let jwt_clone = jwt.clone();

        let mut client = SignalRClient::new(&host, "hubs/orders", move |c| {
            if secure {
                c.secure();
            } else {
                c.unsecure();
            }
            if let Some(p) = port {
                c.with_port(p);
            }
            c.authenticate_bearer(jwt_clone.clone());
            // Always send a spoofed header to prove EdgeWorkerRouter strips untrusted X-SignalR-*.
            c.with_header("X-SignalR-User-Id", "spoofed-admin");
        })
        .map_err(|e| e.to_string())?;

        let st_order = self.clone();
        let on_order = client.register_typed(
            "OrderStatusChanged",
            move |_ctx, (order_id, status): (String, String)| {
                let st = st_order.clone();
                tokio::spawn(async move {
                    st.push_alert(
                        "OrderStatusChanged (send_user -> uid:)".to_string(),
                        format!("Order {order_id} transitioned to '{status}'"),
                        "user-push",
                    )
                    .await;
                });
            },
        );

        let st_merch = self.clone();
        let on_merch = client.register_typed(
            "MerchantOrderAlert",
            move |_ctx, (order_id, customer_id, status): (String, String, String)| {
                let st = st_merch.clone();
                tokio::spawn(async move {
                    st.push_alert(
                        "MerchantOrderAlert (send_group -> merchant:)".to_string(),
                        format!("Order {order_id} for customer '{customer_id}' is now '{status}'"),
                        "group-push",
                    )
                    .await;
                });
            },
        );

        if let Err(err) = client.start().await {
            on_order.unregister();
            on_merch.unregister();
            {
                let mut d = self.data.lock().await;
                d.connected = false;
                d.active_jwt = jwt;
                d.profile = None;
                d.subscribed_groups.clear();
            }
            self.push_alert("Edge Auth Rejected".to_string(), err.to_string(), "sec")
                .await;
            self.broadcast_state().await;
            return Err(err.to_string());
        }

        let profile: AuthProfile = client
            .invoke("WhoAmI".to_string())
            .await
            .map_err(|e| e.to_string())?;

        let mut groups = Vec::new();
        if let Some(m) = merchant.filter(|s| !s.trim().is_empty()) {
            let grp: String = client
                .invoke_with_args("SubscribeMerchant".to_string(), |a| {
                    a.argument(m.trim());
                })
                .await
                .map_err(|e| e.to_string())?;
            groups.push(grp);
        }

        {
            let mut d = self.data.lock().await;
            d.connected = true;
            d.active_jwt = jwt;
            d.profile = Some(profile.clone());
            d.subscribed_groups = groups.clone();
        }

        *self.active.lock().await = Some(ActiveOrdersClient {
            client,
            cleanups: vec![
                Box::new(move || on_order.unregister()),
                Box::new(move || on_merch.unregister()),
            ],
        });

        self.push_alert(
            "Authenticated via Edge HS256 JWT".to_string(),
            format!(
                "Rust dxn-signalr-client verified userId={:?}, role={:?} (spoofed X-SignalR-User-Id stripped), subscribed={:?}",
                profile.user_id, profile.role, groups
            ),
            "user-push",
        )
        .await;
        self.broadcast_state().await;
        Ok(self.snapshot().await)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn mint_hs256_jwt(
    sub: &str,
    role: &str,
    ttl_seconds: i64,
) -> Result<(String, serde_json::Value), String> {
    let exp = now_secs().saturating_add(ttl_seconds);
    let claims = serde_json::json!({
        "sub": sub,
        "role": role,
        "exp": exp
    });
    let jwt =
        JwtHs256Validator::sign_jwt(DEFAULT_JWT_SECRET, &claims).map_err(|e| e.to_string())?;
    Ok((jwt, claims))
}

fn parse_endpoint() -> (Url, String, Option<i32>, bool) {
    let raw = env::var("SIGNALR_URL")
        .expect("SIGNALR_URL must be provided by Aspire (never hardcode ports)");
    let parsed = Url::parse(&raw).expect("SIGNALR_URL must be a valid URL");
    let secure = parsed.scheme() == "https";
    let host = parsed
        .host_str()
        .expect("SIGNALR_URL must contain a host")
        .to_string();
    let port = parsed.port().map(i32::from);
    (parsed, host, port, secure)
}

async fn http_post_with_headers(
    base: &Url,
    path_and_query: &str,
    headers: &[(&str, &str)],
    body: Bytes,
) -> Result<(u16, String), String> {
    let host = base.host_str().ok_or("missing host")?;
    let port = base.port_or_known_default().ok_or("missing port")?;
    let stream = TcpStream::connect((host, port))
        .await
        .map_err(|e| format!("TCP connect failed: {e}"))?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| format!("HTTP handshake failed: {e}"))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(path_and_query)
        .header("host", format!("{host}:{port}"))
        .header("content-type", "application/json");
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder.body(Full::new(body)).map_err(|e| e.to_string())?;

    let resp = sender
        .send_request(req)
        .await
        .map_err(|e| format!("HTTP request failed: {e}"))?;
    let status = resp.status().as_u16();
    let collected = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| format!("HTTP body read failed: {e}"))?
        .to_bytes();
    Ok((status, String::from_utf8_lossy(&collected).into_owned()))
}

async fn serve_asset(web_root: &std::path::Path, file: &str, content_type: &str) -> Response {
    match tokio::fs::read(web_root.join(file)).await {
        Ok(bytes) => ([(header::CONTENT_TYPE, content_type)], bytes).into_response(),
        Err(err) => (
            StatusCode::NOT_FOUND,
            format!("Missing asset '{file}': {err}"),
        )
            .into_response(),
    }
}

async fn get_index(State(st): State<AppState>) -> Response {
    serve_asset(&st.web_root, "index.html", "text/html; charset=utf-8").await
}

async fn get_css(State(st): State<AppState>) -> Response {
    serve_asset(&st.web_root, "style.css", "text/css; charset=utf-8").await
}

async fn get_js(State(st): State<AppState>) -> Response {
    serve_asset(
        &st.web_root,
        "app.js",
        "application/javascript; charset=utf-8",
    )
    .await
}

async fn get_state(State(st): State<AppState>) -> Json<StateSnapshot> {
    Json(st.snapshot().await)
}

async fn get_events(
    State(st): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = st.events_tx.subscribe();
    let stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(ev) => {
                    let data = serde_json::to_string(&ev).unwrap_or_default();
                    return Some((Ok(Event::default().data(data)), rx));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MintJwtReq {
    sub: Option<String>,
    role: Option<String>,
    ttl_seconds: Option<i64>,
}

async fn api_mint_jwt(
    State(st): State<AppState>,
    Json(req): Json<MintJwtReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let sub = req
        .sub
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("customer-42");
    let role = req
        .role
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("buyer");
    let ttl = req.ttl_seconds.unwrap_or(600);
    let (jwt, claims) = mint_hs256_jwt(sub, role, ttl).map_err(|err| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    {
        let mut d = st.data.lock().await;
        d.active_jwt = jwt.clone();
    }
    let kind = if ttl < 0 { "sec" } else { "" };
    st.push_alert(
        if ttl < 0 {
            "Minted Expired HS256 JWT".to_string()
        } else {
            "Minted Valid HS256 JWT".to_string()
        },
        format!("sub={sub}, role={role}, ttl={ttl}s"),
        kind,
    )
    .await;
    Ok(Json(serde_json::json!({ "jwt": jwt, "claims": claims })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectJwtReq {
    jwt: String,
    merchant: Option<String>,
}

async fn api_connect(
    State(st): State<AppState>,
    Json(req): Json<ConnectJwtReq>,
) -> Result<Json<StateSnapshot>, (StatusCode, Json<serde_json::Value>)> {
    if req.jwt.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "JWT cannot be empty" })),
        ));
    }
    st.connect_with_jwt(req.jwt.trim().to_string(), req.merchant.as_deref())
        .await
        .map(Json)
        .map_err(|err| {
            (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({ "error": err })),
            )
        })
}

async fn api_disconnect(State(st): State<AppState>) -> Json<StateSnapshot> {
    if let Some(old) = st.active.lock().await.take() {
        old.shutdown();
    }
    {
        let mut d = st.data.lock().await;
        d.connected = false;
        d.profile = None;
        d.subscribed_groups.clear();
    }
    st.broadcast_state().await;
    Json(st.snapshot().await)
}

async fn api_whoami(
    State(st): State<AppState>,
) -> Result<Json<AuthProfile>, (StatusCode, Json<serde_json::Value>)> {
    let profile = {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .invoke::<AuthProfile>("WhoAmI".to_string())
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?
    };
    {
        let mut d = st.data.lock().await;
        d.profile = Some(profile.clone());
    }
    st.broadcast_state().await;
    Ok(Json(profile))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubscribeReq {
    merchant: String,
}

async fn api_subscribe_merchant(
    State(st): State<AppState>,
    Json(req): Json<SubscribeReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let merchant = req.merchant.trim().to_string();
    if merchant.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "merchant cannot be empty" })),
        ));
    }
    let group: String = {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .invoke_with_args("SubscribeMerchant".to_string(), |a| {
                a.argument(&merchant);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?
    };
    {
        let mut d = st.data.lock().await;
        if !d.subscribed_groups.contains(&group) {
            d.subscribed_groups.push(group.clone());
        }
    }
    st.push_alert(
        "Subscribed Merchant Group".to_string(),
        format!("Added Rust dxn-signalr-client to SQLite group '{group}'"),
        "group-push",
    )
    .await;
    st.broadcast_state().await;
    Ok(Json(serde_json::json!({ "group": group })))
}

async fn api_probe_dispatch(
    State(st): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let (status, body) = http_post_with_headers(
        &st.worker_url,
        "/__dispatch",
        &[],
        Bytes::from_static(b"{}"),
    )
    .await
    .map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    st.push_alert(
        format!("Security Probe: /__dispatch -> HTTP {status}"),
        body.clone(),
        "sec",
    )
    .await;
    Ok(Json(serde_json::json!({ "status": status, "body": body })))
}

async fn api_probe_anon(
    State(st): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let (status, body) = http_post_with_headers(
        &st.worker_url,
        "/hubs/orders/negotiate?negotiateVersion=1",
        &[],
        Bytes::new(),
    )
    .await
    .map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    st.push_alert(
        format!("Security Probe: Unauthenticated /negotiate -> HTTP {status}"),
        if body.is_empty() {
            "Unauthorized at Edge (0 DO wake)".to_string()
        } else {
            body.clone()
        },
        "sec",
    )
    .await;
    Ok(Json(serde_json::json!({ "status": status, "body": body })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProbeSubjectReq {
    sub: Option<String>,
    role: Option<String>,
}

async fn api_probe_expired(
    State(st): State<AppState>,
    Json(req): Json<ProbeSubjectReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let sub = req
        .sub
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("customer-42");
    let (expired_jwt, _) = mint_hs256_jwt(sub, "buyer", -60).map_err(|err| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    let auth_header = format!("Bearer {expired_jwt}");
    let (status, body) = http_post_with_headers(
        &st.worker_url,
        "/hubs/orders/negotiate?negotiateVersion=1",
        &[("authorization", &auth_header)],
        Bytes::new(),
    )
    .await
    .map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    st.push_alert(
        format!("Security Probe: Expired JWT -> HTTP {status}"),
        if body.is_empty() {
            "Expired token rejected at Edge (0 DO wake)".to_string()
        } else {
            body.clone()
        },
        "sec",
    )
    .await;
    Ok(Json(serde_json::json!({ "status": status, "body": body })))
}

async fn api_probe_spoof(
    State(st): State<AppState>,
    Json(req): Json<ProbeSubjectReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let sub = req
        .sub
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("customer-42");
    let role = req
        .role
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("buyer");
    let (valid_jwt, _) = mint_hs256_jwt(sub, role, 600).map_err(|err| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    let auth_header = format!("Bearer {valid_jwt}");
    let (status, body) = http_post_with_headers(
        &st.worker_url,
        "/hubs/orders/negotiate?negotiateVersion=1",
        &[
            ("authorization", &auth_header),
            ("x-signalr-user-id", "spoofed-admin"),
        ],
        Bytes::new(),
    )
    .await
    .map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    Ok(Json(serde_json::json!({
        "status": status,
        "body": body,
        "sub": sub
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WebhookFireReq {
    order_id: String,
    customer_id: String,
    merchant: String,
    status: String,
    webhook_key: Option<String>,
}

async fn api_webhook_fire(
    State(st): State<AppState>,
    Json(req): Json<WebhookFireReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let payload = serde_json::json!({
        "orderId": req.order_id,
        "customerId": req.customer_id,
        "merchant": req.merchant,
        "status": req.status,
    });
    let key = req.webhook_key.as_deref().unwrap_or(DEFAULT_WEBHOOK_KEY);
    let (status, body) = http_post_with_headers(
        &st.worker_url,
        "/webhooks/order-event",
        &[("x-webhook-key", key)],
        Bytes::from(payload.to_string()),
    )
    .await
    .map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    if status != 200 {
        st.push_alert(
            format!("Webhook Rejected (HTTP {status})"),
            body.clone(),
            "sec",
        )
        .await;
    }
    Ok(Json(serde_json::json!({
        "status": status,
        "body": body,
        "payload": payload
    })))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = env::args().any(|arg| arg == "--once");
    let (worker_url, host, port, secure) = parse_endpoint();
    println!("[05-edge-jwt-and-hub-context-webhook] Testing against {worker_url}");

    // 1. Public `/__dispatch` must return 403 Forbidden.
    let (dispatch_status, _) =
        http_post_with_headers(&worker_url, "/__dispatch", &[], Bytes::from_static(b"{}")).await?;
    println!("[Security] Public POST /__dispatch -> HTTP {dispatch_status}");
    assert_eq!(dispatch_status, 403);

    // 2. Unauthenticated `/hubs/orders/negotiate` must return 401 Unauthorized.
    let (anon_status, _) = http_post_with_headers(
        &worker_url,
        "/hubs/orders/negotiate?negotiateVersion=1",
        &[],
        Bytes::new(),
    )
    .await?;
    println!("[Security] Unauthenticated /negotiate -> HTTP {anon_status}");
    assert_eq!(anon_status, 401);

    // 3. Mint HS256 JWT + verify spoofed X-SignalR-User-Id header is stripped.
    let (jwt, _) = mint_hs256_jwt("customer-42", "buyer", 3600)?;
    let mut customer = SignalRClient::new(&host, "hubs/orders", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
        c.authenticate_bearer(jwt.clone());
        c.with_header("X-SignalR-User-Id", "spoofed-admin");
    })?;

    let (order_tx, mut order_rx) = mpsc::unbounded_channel::<(String, String)>();
    let on_order = customer.register_typed(
        "OrderStatusChanged",
        move |_ctx, (order_id, status): (String, String)| {
            let _ = order_tx.send((order_id, status));
        },
    );

    let (merchant_tx, mut merchant_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_merchant = customer.register_typed(
        "MerchantOrderAlert",
        move |_ctx, (order_id, customer_id, status): (String, String, String)| {
            let _ = merchant_tx.send((order_id, customer_id, status));
        },
    );

    customer.start().await?;
    let profile: AuthProfile = customer.invoke("WhoAmI".to_string()).await?;
    println!(
        "[Auth] Verified DO profile: cid={}, user_id={:?}, role={:?}",
        profile.connection_id, profile.user_id, profile.role
    );
    assert_eq!(profile.user_id.as_deref(), Some("customer-42"));
    assert_eq!(profile.role.as_deref(), Some("buyer"));

    let subscribed_group: String = customer
        .invoke_with_args("SubscribeMerchant".to_string(), |a| {
            a.argument("acme");
        })
        .await?;
    println!("[Group] Subscribed to {subscribed_group}");

    // 4. Fire external webhook -> Edge Worker pushes via `CloudflareHubContext`.
    let webhook_payload = serde_json::json!({
        "orderId": "ORD-9001",
        "customerId": "customer-42",
        "merchant": "acme",
        "status": "shipped"
    })
    .to_string();
    let (webhook_status, _) = http_post_with_headers(
        &worker_url,
        "/webhooks/order-event",
        &[("x-webhook-key", DEFAULT_WEBHOOK_KEY)],
        Bytes::from(webhook_payload),
    )
    .await?;
    assert_eq!(webhook_status, 200);

    let (oid, st) = tokio::time::timeout(Duration::from_secs(5), order_rx.recv())
        .await?
        .ok_or("missing OrderStatusChanged from webhook")?;
    println!("[Webhook -> User push] OrderStatusChanged: order={oid}, status={st}");

    let (moid, mcid, mst) = tokio::time::timeout(Duration::from_secs(5), merchant_rx.recv())
        .await?
        .ok_or("missing MerchantOrderAlert from webhook")?;
    println!(
        "[Webhook -> Group push] MerchantOrderAlert: order={moid}, customer={mcid}, status={mst}"
    );

    on_order.unregister();
    on_merchant.unregister();
    customer.disconnect();

    if run_once {
        println!(
            "[05-edge-jwt-and-hub-context-webhook] Verification passed (--once mode exiting)."
        );
        return Ok(());
    }

    let web_root = env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let (events_tx, _) = broadcast::channel::<UiEvent>(128);

    let state = AppState {
        worker_url,
        host,
        port,
        secure,
        web_root,
        active: Arc::new(Mutex::new(None)),
        data: Arc::new(Mutex::new(SharedData {
            connected: false,
            active_jwt: jwt.clone(),
            profile: None,
            subscribed_groups: Vec::new(),
            alerts: VecDeque::new(),
        })),
        events_tx,
    };

    state.connect_with_jwt(jwt, Some("acme")).await?;

    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(get_index))
        .route("/style.css", get(get_css))
        .route("/app.js", get(get_js))
        .route("/api/state", get(get_state))
        .route("/events", get(get_events))
        .route("/api/jwt/mint", post(api_mint_jwt))
        .route("/api/connect", post(api_connect))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/whoami", post(api_whoami))
        .route("/api/subscribe-merchant", post(api_subscribe_merchant))
        .route("/api/probe/dispatch", post(api_probe_dispatch))
        .route("/api/probe/anon", post(api_probe_anon))
        .route("/api/probe/expired", post(api_probe_expired))
        .route("/api/probe/spoof", post(api_probe_spoof))
        .route("/api/webhook/fire", post(api_webhook_fire))
        .with_state(state.clone());

    let bind_port: u16 = env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], bind_port))).await?;
    let local_addr = listener.local_addr()?;
    println!(
        "[05-edge-jwt-and-hub-context-webhook] Rust dxn-signalr-client interactive UI listening on http://{local_addr}"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("[05-edge-jwt-and-hub-context-webhook] Shutting down client UI...");
        })
        .await?;

    if let Some(active) = state.active.lock().await.take() {
        active.shutdown();
    }
    println!("[05-edge-jwt-and-hub-context-webhook] Stopped cleanly.");
    Ok(())
}
