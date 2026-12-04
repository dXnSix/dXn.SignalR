//! Interactive Rust `dxn-signalr-client` host for Example 04 (Multi-Shard Coordinator & Fan-Out).
//!
//! Connects 3 live Rust companion peers (`alice`, `bob`, `carol`) across the 3-shard
//! `StickyPoolShardRouter` pool (`pool-0`, `pool-1`, `pool-2`), verifies global `All`/`Group`/`User`
//! fan-out, cross-shard `InvokeAsync` (`AskPeerClient` -> `ApproveQuestion`), and external
//! `CloudflareHubContext` announcements (`POST /admin/announce`), then hosts a local Axum web UI
//! on `127.0.0.1:$CLIENT_PORT` backed by an interactive Rust `dxn-signalr-client`.

use std::{
    collections::{HashSet, VecDeque},
    convert::Infallible,
    env,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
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
use dxn_signalr_client::{CallbackHandler, InvocationContext, SignalRClient};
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

const MAX_EVENTS: usize = 80;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShardIdentity {
    connection_id: String,
    user_id: Option<String>,
    shard_id: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct FeedEvent {
    title: String,
    body: String,
    kind: String,
    timestamp_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    State { snapshot: Box<StateSnapshot> },
    Feed { event: FeedEvent },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    worker_url: String,
    identity: Option<ShardIdentity>,
    selected_shard: String,
    directory: Option<serde_json::Value>,
    events: Vec<FeedEvent>,
}

struct ActiveShardClient {
    client: SignalRClient,
    cleanups: Vec<Box<dyn FnOnce() + Send>>,
}

impl ActiveShardClient {
    fn shutdown(mut self) {
        for cleanup in self.cleanups.drain(..) {
            cleanup();
        }
        self.client.disconnect();
    }
}

struct SharedData {
    connected: bool,
    identity: Option<ShardIdentity>,
    selected_shard: String,
    directory: Option<serde_json::Value>,
    events: VecDeque<FeedEvent>,
}

#[derive(Clone)]
struct AppState {
    worker_url: Url,
    host: String,
    port: Option<i32>,
    secure: bool,
    web_root: PathBuf,
    active: Arc<Mutex<Option<ActiveShardClient>>>,
    data: Arc<Mutex<SharedData>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    async fn snapshot(&self) -> StateSnapshot {
        let d = self.data.lock().await;
        StateSnapshot {
            connected: d.connected,
            worker_url: self.worker_url.to_string(),
            identity: d.identity.clone(),
            selected_shard: d.selected_shard.clone(),
            directory: d.directory.clone(),
            events: d.events.iter().cloned().collect(),
        }
    }

    async fn push_event(&self, title: String, body: String, kind: &str) {
        let event = FeedEvent {
            title,
            body,
            kind: kind.to_string(),
            timestamp_ms: now_ms(),
        };
        {
            let mut d = self.data.lock().await;
            if d.events.len() >= MAX_EVENTS {
                d.events.pop_front();
            }
            d.events.push_back(event.clone());
        }
        let _ = self.events_tx.send(UiEvent::Feed { event });
    }

    async fn broadcast_state(&self) {
        let snapshot = self.snapshot().await;
        let _ = self.events_tx.send(UiEvent::State {
            snapshot: Box::new(snapshot),
        });
    }

    async fn fetch_directory(&self) -> Result<serde_json::Value, String> {
        let (status, body) = http_request(
            &self.worker_url,
            Method::GET,
            "/api/directory",
            Bytes::new(),
        )
        .await?;
        if status != 200 {
            return Err(format!("GET /api/directory returned HTTP {status}: {body}"));
        }
        let json: serde_json::Value =
            serde_json::from_str(&body).map_err(|e| format!("invalid directory JSON: {e}"))?;
        {
            let mut d = self.data.lock().await;
            d.directory = Some(json.clone());
        }
        self.broadcast_state().await;
        Ok(json)
    }

    async fn connect_primary(
        &self,
        user_id: &str,
        target_shard: &str,
    ) -> Result<StateSnapshot, String> {
        if let Some(old) = self.active.lock().await.take() {
            old.shutdown();
        }

        let uid = if user_id.trim().is_empty() {
            "rust-ops".to_string()
        } else {
            user_id.trim().to_string()
        };
        let shard_pin = target_shard.trim().to_string();

        let host = self.host.clone();
        let port = self.port;
        let secure = self.secure;
        let uid_for_cfg = uid.clone();
        let pin_for_cfg = shard_pin.clone();

        let mut client = SignalRClient::new(&host, "hubs/global", move |c| {
            if secure {
                c.secure();
            } else {
                c.unsecure();
            }
            if let Some(p) = port {
                c.with_port(p);
            }
            c.authenticate_bearer(format!("user:{uid_for_cfg}"));
            if !pin_for_cfg.is_empty() {
                c.with_header("x-target-shard", pin_for_cfg.clone());
            }
        })
        .map_err(|e| e.to_string())?;

        let st1 = self.clone();
        let on_global = client.register_typed(
            "GlobalBroadcast",
            move |_ctx, (sender, msg): (String, String)| {
                let st = st1.clone();
                tokio::spawn(async move {
                    st.push_event(format!("GlobalBroadcast (from {sender})"), msg, "")
                        .await;
                });
            },
        );

        let st2 = self.clone();
        let on_group = client.register_typed(
            "GroupBroadcast",
            move |_ctx, (group, msg): (String, String)| {
                let st = st2.clone();
                tokio::spawn(async move {
                    st.push_event(format!("GroupBroadcast (#{group})"), msg, "")
                        .await;
                });
            },
        );

        let st3 = self.clone();
        let on_user = client.register_typed("UserDirect", move |_ctx, (msg,): (String,)| {
            let st = st3.clone();
            tokio::spawn(async move {
                st.push_event("UserDirect (uid: targeted)".to_string(), msg, "direct")
                    .await;
            });
        });

        let st4 = self.clone();
        let on_announce = client.register_typed(
            "SystemAnnouncement",
            move |_ctx, (title, body): (String, String)| {
                let st = st4.clone();
                tokio::spawn(async move {
                    st.push_event(format!("SystemAnnouncement · {title}"), body, "announce")
                        .await;
                });
            },
        );

        let st5 = self.clone();
        let uid_approve = uid.clone();
        let on_approve = client.register("ApproveQuestion".to_string(), move |mut ctx| {
            let prompt: String = ctx.argument(0).unwrap_or_default();
            let st = st5.clone();
            let u = uid_approve.clone();
            InvocationContext::spawn(async move {
                let shard_id = {
                    let d = st.data.lock().await;
                    d.identity
                        .as_ref()
                        .map(|i| i.shard_id.clone())
                        .unwrap_or_else(|| "unknown".to_string())
                };
                let reply = format!("approved-by-{u} (rust-ui on {shard_id}): {prompt}");
                let _ = ctx.complete(reply.clone()).await;
                st.push_event(
                    "Incoming InvokeAsync (ApproveQuestion)".to_string(),
                    format!("Prompt: \"{prompt}\" -> Replied: \"{reply}\""),
                    "invoke",
                )
                .await;
            });
        });

        client.start().await.map_err(|e| e.to_string())?;

        let identity: ShardIdentity = client
            .invoke("ShardIdentity".to_string())
            .await
            .map_err(|e| e.to_string())?;
        client
            .invoke_with_args::<(), _>("JoinGlobalGroup".to_string(), |a| {
                a.argument("ops");
            })
            .await
            .map_err(|e| e.to_string())?;

        {
            let mut d = self.data.lock().await;
            d.connected = true;
            d.selected_shard = shard_pin;
            d.identity = Some(identity.clone());
        }

        *self.active.lock().await = Some(ActiveShardClient {
            client,
            cleanups: vec![
                Box::new(move || on_global.unregister()),
                Box::new(move || on_group.unregister()),
                Box::new(move || on_user.unregister()),
                Box::new(move || on_announce.unregister()),
                Box::new(move || on_approve.unregister()),
            ],
        });

        self.push_event(
            "Connected".to_string(),
            format!(
                "Rust dxn-signalr-client assigned to DO shard '{}' as user '{}' ({})",
                identity.shard_id,
                identity.user_id.as_deref().unwrap_or("anonymous"),
                identity.connection_id
            ),
            "",
        )
        .await;
        let _ = self.fetch_directory().await;
        Ok(self.snapshot().await)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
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

async fn connect_user(
    host: &str,
    port: Option<i32>,
    secure: bool,
    user: &str,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    SignalRClient::connect_with(host, "hubs/global", |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
        c.authenticate_bearer(format!("user:{user}"));
    })
    .await
}

async fn http_request(
    base: &Url,
    method: Method,
    path_and_query: &str,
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
        .method(method)
        .uri(path_and_query)
        .header("host", format!("{host}:{port}"));
    if !body.is_empty() {
        builder = builder.header("content-type", "application/json");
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

async fn get_directory(
    State(st): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    st.fetch_directory().await.map(Json).map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })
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
struct ConnectReq {
    user_id: Option<String>,
    shard: Option<String>,
}

async fn api_connect(
    State(st): State<AppState>,
    Json(req): Json<ConnectReq>,
) -> Result<Json<StateSnapshot>, (StatusCode, Json<serde_json::Value>)> {
    st.connect_primary(
        req.user_id.as_deref().unwrap_or("rust-ops"),
        req.shard.as_deref().unwrap_or(""),
    )
    .await
    .map(Json)
    .map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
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
        d.identity = None;
    }
    let _ = st.fetch_directory().await;
    Json(st.snapshot().await)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BroadcastReq {
    message: String,
}

async fn api_broadcast(
    State(st): State<AppState>,
    Json(req): Json<BroadcastReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let msg = req.message.trim().to_string();
    if msg.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Message cannot be empty" })),
        ));
    }
    let mut guard = st.active.lock().await;
    let Some(active) = guard.as_mut() else {
        return Err((
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "error": "Client is not connected" })),
        ));
    };
    active
        .client
        .send_with_args("BroadcastGlobal".to_string(), |a| {
            a.argument(&msg);
        })
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
        })?;
    Ok(Json(serde_json::json!({ "ok": true })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GroupJoinReq {
    group: String,
}

async fn api_group_join(
    State(st): State<AppState>,
    Json(req): Json<GroupJoinReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let group = req.group.trim().to_string();
    if group.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Group cannot be empty" })),
        ));
    }
    {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .invoke_with_args::<(), _>("JoinGlobalGroup".to_string(), |a| {
                a.argument(&group);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?;
    }
    let shard = {
        let d = st.data.lock().await;
        d.identity
            .as_ref()
            .map(|i| i.shard_id.clone())
            .unwrap_or_else(|| "unknown".to_string())
    };
    st.push_event(
        "Coordinator Group".to_string(),
        format!("Joined global group #{group} on shard {shard}"),
        "",
    )
    .await;
    let dir = st.fetch_directory().await.map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    Ok(Json(serde_json::json!({ "ok": true, "directory": dir })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GroupSendReq {
    group: String,
    message: String,
}

async fn api_group_send(
    State(st): State<AppState>,
    Json(req): Json<GroupSendReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let group = if req.group.trim().is_empty() {
        "ops".to_string()
    } else {
        req.group.trim().to_string()
    };
    let msg = req.message.trim().to_string();
    if msg.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Message cannot be empty" })),
        ));
    }
    let mut guard = st.active.lock().await;
    let Some(active) = guard.as_mut() else {
        return Err((
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "error": "Client is not connected" })),
        ));
    };
    active
        .client
        .send_with_args("SendGlobalGroup".to_string(), |a| {
            a.argument(&group).argument(&msg);
        })
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
        })?;
    Ok(Json(serde_json::json!({ "ok": true })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UserSendReq {
    target_user: String,
    message: String,
}

async fn api_user_send(
    State(st): State<AppState>,
    Json(req): Json<UserSendReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let target = req.target_user.trim().to_string();
    let msg = req.message.trim().to_string();
    if target.is_empty() || msg.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "targetUser and message are required" })),
        ));
    }
    {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .send_with_args("SendUserDirect".to_string(), |a| {
                a.argument(&target).argument(&msg);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?;
    }
    st.push_event(format!("Sent UserDirect -> {target}"), msg, "direct")
        .await;
    Ok(Json(serde_json::json!({ "ok": true })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AnnounceReq {
    title: String,
    body: String,
}

async fn api_announce(
    State(st): State<AppState>,
    Json(req): Json<AnnounceReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let payload = serde_json::json!({
        "title": if req.title.trim().is_empty() { "Announcement" } else { req.title.trim() },
        "body": if req.body.trim().is_empty() { "Global fan-out" } else { req.body.trim() },
    })
    .to_string();

    let (status, resp_body) = http_request(
        &st.worker_url,
        Method::POST,
        "/admin/announce",
        Bytes::from(payload),
    )
    .await
    .map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
    })?;
    if status != 200 {
        return Err((
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("HTTP {status}: {resp_body}") })),
        ));
    }
    Ok(Json(
        serde_json::json!({ "status": status, "body": resp_body }),
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AskPeerReq {
    target_cid: String,
    question: String,
}

async fn api_ask_peer(
    State(st): State<AppState>,
    Json(req): Json<AskPeerReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let cid = req.target_cid.trim().to_string();
    let question = if req.question.trim().is_empty() {
        "Approve cross-shard request?".to_string()
    } else {
        req.question.trim().to_string()
    };
    if cid.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "targetCid is required" })),
        ));
    }

    let t0 = Instant::now();
    let answer: String = {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .invoke_with_args("AskPeerClient".to_string(), |a| {
                a.argument(&cid).argument(&question);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?
    };
    let latency_ms = t0.elapsed().as_secs_f64() * 1000.0;
    st.push_event(
        format!("InvokeAsync Result ({latency_ms:.1} ms)"),
        format!("{cid} replied: {answer}"),
        "invoke",
    )
    .await;
    Ok(Json(serde_json::json!({
        "answer": answer,
        "latencyMs": latency_ms
    })))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = env::args().any(|arg| arg == "--once");
    let (worker_url, host, port, secure) = parse_endpoint();
    println!("[04-multi-shard-coordinator-fanout] Connecting 3 peers to {worker_url}");

    let mut alice = connect_user(&host, port, secure, "alice").await?;
    let mut bob = connect_user(&host, port, secure, "bob").await?;
    let mut carol = connect_user(&host, port, secure, "carol").await?;

    let alice_id: ShardIdentity = alice.invoke("ShardIdentity".to_string()).await?;
    let bob_id: ShardIdentity = bob.invoke("ShardIdentity".to_string()).await?;
    let carol_id: ShardIdentity = carol.invoke("ShardIdentity".to_string()).await?;

    let distinct_shards: HashSet<&str> = [
        alice_id.shard_id.as_str(),
        bob_id.shard_id.as_str(),
        carol_id.shard_id.as_str(),
    ]
    .into_iter()
    .collect();
    println!(
        "[Shards] alice={}, bob={}, carol={} (distinct={:?})",
        alice_id.shard_id, bob_id.shard_id, carol_id.shard_id, distinct_shards
    );

    let (carol_global_tx, mut carol_global_rx) = mpsc::unbounded_channel::<(String, String)>();
    let on_carol_global = carol.register_typed(
        "GlobalBroadcast",
        move |_ctx, (sender, msg): (String, String)| {
            let _ = carol_global_tx.send((sender, msg));
        },
    );

    let (bob_group_tx, mut bob_group_rx) = mpsc::unbounded_channel::<(String, String)>();
    let on_bob_group = bob.register_typed(
        "GroupBroadcast",
        move |_ctx, (group, msg): (String, String)| {
            let _ = bob_group_tx.send((group, msg));
        },
    );

    let (carol_user_tx, mut carol_user_rx) = mpsc::unbounded_channel::<String>();
    let on_carol_user = carol.register_typed("UserDirect", move |_ctx, (msg,): (String,)| {
        let _ = carol_user_tx.send(msg);
    });

    let (bob_announce_tx, mut bob_announce_rx) = mpsc::unbounded_channel::<(String, String)>();
    let on_bob_announce = bob.register_typed(
        "SystemAnnouncement",
        move |_ctx, (title, body): (String, String)| {
            let _ = bob_announce_tx.send((title, body));
        },
    );

    let alice_shard = alice_id.shard_id.clone();
    let on_alice_approve = alice.register("ApproveQuestion".to_string(), move |mut ctx| {
        let prompt: String = ctx.argument(0).unwrap_or_default();
        let shard = alice_shard.clone();
        InvocationContext::spawn(async move {
            let _ = ctx
                .complete(format!("approved-by-alice (shard={shard}): {prompt}"))
                .await;
        });
    });

    let bob_shard = bob_id.shard_id.clone();
    let on_bob_approve = bob.register("ApproveQuestion".to_string(), move |mut ctx| {
        let prompt: String = ctx.argument(0).unwrap_or_default();
        let shard = bob_shard.clone();
        InvocationContext::spawn(async move {
            let _ = ctx
                .complete(format!("approved-by-bob (shard={shard}): {prompt}"))
                .await;
        });
    });

    let carol_shard = carol_id.shard_id.clone();
    let on_carol_approve = carol.register("ApproveQuestion".to_string(), move |mut ctx| {
        let prompt: String = ctx.argument(0).unwrap_or_default();
        let shard = carol_shard.clone();
        InvocationContext::spawn(async move {
            let _ = ctx
                .complete(format!("approved-by-carol (shard={shard}): {prompt}"))
                .await;
        });
    });

    // 1. Cross-shard `All` broadcast.
    alice
        .send_with_args("BroadcastGlobal".to_string(), |a| {
            a.argument("Hello across all Durable Object shards!");
        })
        .await?;
    let (sender, msg) = tokio::time::timeout(Duration::from_secs(5), carol_global_rx.recv())
        .await?
        .ok_or("Carol missed cross-shard GlobalBroadcast")?;
    println!("[GlobalBroadcast] Carol received from {sender}: {msg}");

    // 2. Cross-shard `Group` fan-out.
    bob.invoke_with_args::<(), _>("JoinGlobalGroup".to_string(), |a| {
        a.argument("ops");
    })
    .await?;
    alice
        .send_with_args("SendGlobalGroup".to_string(), |a| {
            a.argument("ops").argument("Deploy green on all regions");
        })
        .await?;
    let (grp, gmsg) = tokio::time::timeout(Duration::from_secs(5), bob_group_rx.recv())
        .await?
        .ok_or("Bob missed cross-shard GroupBroadcast")?;
    println!("[GroupBroadcast] Bob received on group '{grp}': {gmsg}");

    // 3. Cross-shard `User` direct send.
    alice
        .send_with_args("SendUserDirect".to_string(), |a| {
            a.argument("carol")
                .argument("Direct ping via coordinator user index");
        })
        .await?;
    let umsg = tokio::time::timeout(Duration::from_secs(5), carol_user_rx.recv())
        .await?
        .ok_or("Carol missed cross-shard UserDirect")?;
    println!("[UserDirect] Carol received: {umsg}");

    // 4. Cross-shard `InvokeAsync` client result.
    let approval: String = alice
        .invoke_with_args("AskPeerClient".to_string(), |a| {
            a.argument(&bob_id.connection_id)
                .argument("Promote release v1.2.0?");
        })
        .await?;
    println!("[Cross-Shard InvokeAsync] Alice received Bob's client result: {approval}");
    assert!(approval.contains("approved-by-bob"));

    // 5. External `CloudflareHubContext` announcement via `POST /admin/announce`.
    let body = serde_json::json!({
        "title": "Maintenance",
        "body": "Zero-downtime rolling upgrade complete"
    })
    .to_string();
    let (status, _) = http_request(
        &worker_url,
        Method::POST,
        "/admin/announce",
        Bytes::from(body),
    )
    .await?;
    assert_eq!(status, 200);
    let (title, announce_body) =
        tokio::time::timeout(Duration::from_secs(5), bob_announce_rx.recv())
            .await?
            .ok_or("Bob missed external CloudflareHubContext announcement")?;
    println!("[External CloudflareHubContext] Bob received '{title}': {announce_body}");

    if run_once {
        on_carol_global.unregister();
        on_bob_group.unregister();
        on_carol_user.unregister();
        on_bob_announce.unregister();
        on_alice_approve.unregister();
        on_bob_approve.unregister();
        on_carol_approve.unregister();
        alice.disconnect();
        bob.disconnect();
        carol.disconnect();
        println!("[04-multi-shard-coordinator-fanout] Verification passed (--once mode exiting).");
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
            identity: None,
            selected_shard: String::new(),
            directory: None,
            events: VecDeque::new(),
        })),
        events_tx,
    };

    state.connect_primary("rust-ops", "").await?;

    // Keep alice/bob/carol alive in the background responding to cross-shard InvokeAsync calls.
    let peers_task = tokio::spawn(async move {
        let _alice_keep = alice;
        let _bob_keep = bob;
        let _carol_keep = carol;
        loop {
            tokio::select! {
                Some((s, m)) = carol_global_rx.recv() => {
                    println!("[Peer carol rx GlobalBroadcast] <{s}>: {m}");
                }
                Some((g, m)) = bob_group_rx.recv() => {
                    println!("[Peer bob rx GroupBroadcast] #{g}: {m}");
                }
                Some(m) = carol_user_rx.recv() => {
                    println!("[Peer carol rx UserDirect]: {m}");
                }
                Some((t, b)) = bob_announce_rx.recv() => {
                    println!("[Peer bob rx SystemAnnouncement] {t}: {b}");
                }
                else => break,
            }
        }
        on_carol_global.unregister();
        on_bob_group.unregister();
        on_carol_user.unregister();
        on_bob_announce.unregister();
        on_alice_approve.unregister();
        on_bob_approve.unregister();
        on_carol_approve.unregister();
    });

    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(get_index))
        .route("/style.css", get(get_css))
        .route("/app.js", get(get_js))
        .route("/api/state", get(get_state))
        .route("/api/directory", get(get_directory))
        .route("/events", get(get_events))
        .route("/api/connect", post(api_connect))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/broadcast", post(api_broadcast))
        .route("/api/group/join", post(api_group_join))
        .route("/api/group/send", post(api_group_send))
        .route("/api/user/send", post(api_user_send))
        .route("/api/announce", post(api_announce))
        .route("/api/ask-peer", post(api_ask_peer))
        .with_state(state.clone());

    let bind_port: u16 = env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], bind_port))).await?;
    let local_addr = listener.local_addr()?;
    println!(
        "[04-multi-shard-coordinator-fanout] Rust dxn-signalr-client interactive UI listening on http://{local_addr}"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("[04-multi-shard-coordinator-fanout] Shutting down client UI...");
        })
        .await?;

    if let Some(active) = state.active.lock().await.take() {
        active.shutdown();
    }
    peers_task.abort();
    println!("[04-multi-shard-coordinator-fanout] Stopped cleanly.");
    Ok(())
}
