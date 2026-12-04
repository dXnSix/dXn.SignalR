//! Interactive Rust `dxn-signalr-client` host for Example 02 (Room-Sharded Collaborative Workspace).
//!
//! Verifies strict room DO isolation (`/hubs/rooms/design` vs `/hubs/rooms/engineering`), SQLite
//! `signalr_groups` sub-channels, and transparent SQLite `signalr_connection_items` spill, then
//! hosts a local Axum web UI on `127.0.0.1:$CLIENT_PORT` so every room switch, channel publish,
//! and spill-lab test executes directly via Rust `dxn-signalr-client`.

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
use dxn_signalr_client::{CallbackHandler, SignalRClient};
use futures_util::{stream, Stream};
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{broadcast, mpsc, Mutex},
};
use url::Url;

const MAX_FEED: usize = 80;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DraftSaved {
    key: String,
    bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StorageInspection {
    room_shard: String,
    connection_id: String,
    joined_channels: Vec<String>,
    spilled_item_keys: Vec<String>,
    in_memory_item_count: usize,
    #[serde(default)]
    spill_threshold_bytes: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct FeedItem {
    title: String,
    body: String,
    room: String,
    sys: bool,
    timestamp_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    State { snapshot: Box<StateSnapshot> },
    Feed { item: FeedItem },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    worker_url: String,
    active_room: String,
    storage: Option<StorageInspection>,
    feed: Vec<FeedItem>,
}

struct ActiveRoomClient {
    client: SignalRClient,
    cleanups: Vec<Box<dyn FnOnce() + Send>>,
}

impl ActiveRoomClient {
    fn shutdown(mut self) {
        for cleanup in self.cleanups.drain(..) {
            cleanup();
        }
        self.client.disconnect();
    }
}

struct SharedData {
    connected: bool,
    active_room: String,
    storage: Option<StorageInspection>,
    feed: VecDeque<FeedItem>,
}

#[derive(Clone)]
struct AppState {
    worker_url: String,
    host: String,
    port: Option<i32>,
    secure: bool,
    web_root: PathBuf,
    active: Arc<Mutex<Option<ActiveRoomClient>>>,
    data: Arc<Mutex<SharedData>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    async fn snapshot(&self) -> StateSnapshot {
        let d = self.data.lock().await;
        StateSnapshot {
            connected: d.connected,
            worker_url: self.worker_url.clone(),
            active_room: d.active_room.clone(),
            storage: d.storage.clone(),
            feed: d.feed.iter().cloned().collect(),
        }
    }

    async fn push_feed(&self, title: String, body: String, room: String, sys: bool) {
        let item = FeedItem {
            title,
            body,
            room,
            sys,
            timestamp_ms: now_ms(),
        };
        {
            let mut d = self.data.lock().await;
            if d.feed.len() >= MAX_FEED {
                d.feed.pop_front();
            }
            d.feed.push_back(item.clone());
        }
        let _ = self.events_tx.send(UiEvent::Feed { item });
    }

    async fn broadcast_state(&self) {
        let snapshot = self.snapshot().await;
        let _ = self.events_tx.send(UiEvent::State {
            snapshot: Box::new(snapshot),
        });
    }

    async fn connect_primary_room(
        &self,
        raw_room: &str,
        initial_channel: &str,
    ) -> Result<StateSnapshot, String> {
        let clean_room = sanitize_room(raw_room);
        let channel = if initial_channel.trim().is_empty() {
            "whiteboard".to_string()
        } else {
            initial_channel.trim().to_string()
        };

        if let Some(old) = self.active.lock().await.take() {
            old.shutdown();
        }

        {
            let mut d = self.data.lock().await;
            d.active_room = clean_room.clone();
            d.feed.clear();
        }
        self.push_feed(
            "Router".to_string(),
            format!(
                "Rust dxn-signalr-client connecting to isolated Durable Object /hubs/rooms/{clean_room}..."
            ),
            clean_room.clone(),
            true,
        )
        .await;

        let hub = format!("hubs/rooms/{clean_room}");
        let host = self.host.clone();
        let port = self.port;
        let secure = self.secure;

        let mut client = SignalRClient::new(&host, &hub, move |c| {
            if secure {
                c.secure();
            } else {
                c.unsecure();
            }
            if let Some(p) = port {
                c.with_port(p);
            }
        })
        .map_err(|e| e.to_string())?;

        let st_cb = self.clone();
        let room_cb = clean_room.clone();
        let on_update = client.register_typed(
            "ChannelUpdate",
            move |_ctx, (ch, author, update): (String, String, String)| {
                let st = st_cb.clone();
                let room = room_cb.clone();
                tokio::spawn(async move {
                    st.push_feed(format!("#{ch} · {author}"), update, room, false)
                        .await;
                });
            },
        );

        client.start().await.map_err(|e| e.to_string())?;

        let shard: String = client
            .invoke("RoomInfo".to_string())
            .await
            .map_err(|e| e.to_string())?;
        client
            .invoke_with_args::<(), _>("JoinChannel".to_string(), |a| {
                a.argument(&channel);
            })
            .await
            .map_err(|e| e.to_string())?;
        let storage: StorageInspection = client
            .invoke("InspectStorage".to_string())
            .await
            .map_err(|e| e.to_string())?;

        {
            let mut d = self.data.lock().await;
            d.connected = true;
            d.active_room = shard.clone();
            d.storage = Some(storage);
        }

        *self.active.lock().await = Some(ActiveRoomClient {
            client,
            cleanups: vec![Box::new(move || on_update.unregister())],
        });

        self.push_feed(
            "Connected".to_string(),
            format!("Rust dxn-signalr-client landed on DO shard '{shard}' and joined #{channel}."),
            shard,
            true,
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

fn sanitize_room(input: &str) -> String {
    let cleaned: String = input
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "design".to_string()
    } else {
        cleaned
    }
}

fn parse_endpoint() -> (String, String, Option<i32>, bool) {
    let raw = env::var("SIGNALR_URL")
        .expect("SIGNALR_URL must be provided by Aspire (never hardcode ports)");
    let parsed = Url::parse(&raw).expect("SIGNALR_URL must be a valid URL");
    let secure = parsed.scheme() == "https";
    let host = parsed
        .host_str()
        .expect("SIGNALR_URL must contain a host")
        .to_string();
    let port = parsed.port().map(i32::from);
    (raw, host, port, secure)
}

async fn connect_room(
    host: &str,
    port: Option<i32>,
    secure: bool,
    room: &str,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    let hub = format!("hubs/rooms/{room}");
    SignalRClient::connect_with(host, &hub, |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(p) = port {
            c.with_port(p);
        }
    })
    .await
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
struct ConnectRoomReq {
    room: String,
    channel: Option<String>,
}

async fn api_connect(
    State(st): State<AppState>,
    Json(req): Json<ConnectRoomReq>,
) -> Result<Json<StateSnapshot>, (StatusCode, Json<serde_json::Value>)> {
    st.connect_primary_room(&req.room, req.channel.as_deref().unwrap_or("whiteboard"))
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
    let room = {
        let mut d = st.data.lock().await;
        d.connected = false;
        d.active_room.clone()
    };
    st.push_feed(
        "Disconnected".to_string(),
        "Closed Rust dxn-signalr-client WebSocket connection.".to_string(),
        room,
        true,
    )
    .await;
    st.broadcast_state().await;
    Json(st.snapshot().await)
}

async fn api_inspect(
    State(st): State<AppState>,
) -> Result<Json<StorageInspection>, (StatusCode, Json<serde_json::Value>)> {
    let report = {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .invoke::<StorageInspection>("InspectStorage".to_string())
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
        d.storage = Some(report.clone());
    }
    st.broadcast_state().await;
    Ok(Json(report))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChannelReq {
    channel: String,
}

async fn api_join_channel(
    State(st): State<AppState>,
    Json(req): Json<ChannelReq>,
) -> Result<Json<StorageInspection>, (StatusCode, Json<serde_json::Value>)> {
    let ch = req.channel.trim().to_string();
    if ch.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Channel cannot be empty" })),
        ));
    }
    let report = {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .invoke_with_args::<(), _>("JoinChannel".to_string(), |a| {
                a.argument(&ch);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?;
        active
            .client
            .invoke::<StorageInspection>("InspectStorage".to_string())
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?
    };
    let room = report.room_shard.clone();
    {
        let mut d = st.data.lock().await;
        d.storage = Some(report.clone());
    }
    st.push_feed(
        "SQLite Groups".to_string(),
        format!("Joined #{ch} in room DO '{room}' via Rust client"),
        room,
        true,
    )
    .await;
    st.broadcast_state().await;
    Ok(Json(report))
}

async fn api_leave_channel(
    State(st): State<AppState>,
    Json(req): Json<ChannelReq>,
) -> Result<Json<StorageInspection>, (StatusCode, Json<serde_json::Value>)> {
    let ch = req.channel.trim().to_string();
    if ch.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Channel cannot be empty" })),
        ));
    }
    let report = {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        active
            .client
            .invoke_with_args::<(), _>("LeaveChannel".to_string(), |a| {
                a.argument(&ch);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?;
        active
            .client
            .invoke::<StorageInspection>("InspectStorage".to_string())
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?
    };
    let room = report.room_shard.clone();
    {
        let mut d = st.data.lock().await;
        d.storage = Some(report.clone());
    }
    st.push_feed(
        "SQLite Groups".to_string(),
        format!("Left #{ch} in room DO '{room}' via Rust client"),
        room,
        true,
    )
    .await;
    st.broadcast_state().await;
    Ok(Json(report))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PublishReq {
    channel: String,
    author: String,
    update: String,
}

async fn api_publish(
    State(st): State<AppState>,
    Json(req): Json<PublishReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let ch = if req.channel.trim().is_empty() {
        "whiteboard".to_string()
    } else {
        req.channel.trim().to_string()
    };
    let author = if req.author.trim().is_empty() {
        "rust-designer".to_string()
    } else {
        req.author.trim().to_string()
    };
    let update = req.update.trim().to_string();
    if update.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Update text cannot be empty" })),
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
        .send_with_args("PublishToChannel".to_string(), |a| {
            a.argument(&ch).argument(&author).argument(&update);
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
struct SaveDraftReq {
    key: String,
    content: String,
}

async fn api_save_draft(
    State(st): State<AppState>,
    Json(req): Json<SaveDraftReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let key = if req.key.trim().is_empty() {
        "draft".to_string()
    } else {
        req.key.trim().to_string()
    };
    let (saved, storage) = {
        let mut guard = st.active.lock().await;
        let Some(active) = guard.as_mut() else {
            return Err((
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Client is not connected" })),
            ));
        };
        let saved: DraftSaved = active
            .client
            .invoke_with_args("SaveDraft".to_string(), |a| {
                a.argument(&key).argument(&req.content);
            })
            .await
            .map_err(|e| {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(serde_json::json!({ "error": e.to_string() })),
                )
            })?;
        let storage: StorageInspection = active
            .client
            .invoke("InspectStorage".to_string())
            .await
            .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
        })?;
        (saved, storage)
    };

    let spilled = storage.spilled_item_keys.iter().any(|k| k == &saved.key);
    {
        let mut d = st.data.lock().await;
        d.storage = Some(storage.clone());
    }
    st.broadcast_state().await;

    Ok(Json(serde_json::json!({
        "saved": saved,
        "storage": storage,
        "spilled": spilled
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoadDraftReq {
    key: String,
}

async fn api_load_draft(
    State(st): State<AppState>,
    Json(req): Json<LoadDraftReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let key = if req.key.trim().is_empty() {
        "draft".to_string()
    } else {
        req.key.trim().to_string()
    };
    let mut guard = st.active.lock().await;
    let Some(active) = guard.as_mut() else {
        return Err((
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "error": "Client is not connected" })),
        ));
    };
    let content: Option<String> = active
        .client
        .invoke_with_args("LoadDraft".to_string(), |a| {
            a.argument(&key);
        })
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": e.to_string() })),
            )
        })?;
    Ok(Json(serde_json::json!({
        "key": key,
        "content": content
    })))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = env::args().any(|arg| arg == "--once");
    let (worker_url, host, port, secure) = parse_endpoint();
    println!("[02-room-sharded-collab] Connecting rooms to Cloudflare DO backend {worker_url}");

    let mut alice = connect_room(&host, port, secure, "design").await?;
    let mut bob = connect_room(&host, port, secure, "design").await?;
    let mut carol = connect_room(&host, port, secure, "engineering").await?;

    let (bob_tx, mut bob_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_bob = bob.register_typed(
        "ChannelUpdate",
        move |_ctx, (channel, author, update): (String, String, String)| {
            let _ = bob_tx.send((channel, author, update));
        },
    );

    let (carol_tx, mut carol_rx) = mpsc::unbounded_channel::<(String, String, String)>();
    let on_carol = carol.register_typed(
        "ChannelUpdate",
        move |_ctx, (channel, author, update): (String, String, String)| {
            let _ = carol_tx.send((channel, author, update));
        },
    );

    let alice_room: String = alice.invoke("RoomInfo".to_string()).await?;
    let carol_room: String = carol.invoke("RoomInfo".to_string()).await?;
    println!("[RoomInfo] Alice shard='{alice_room}', Carol shard='{carol_room}'");
    assert_eq!(alice_room, "design");
    assert_eq!(carol_room, "engineering");

    alice
        .invoke_with_args::<(), _>("JoinChannel".to_string(), |a| {
            a.argument("whiteboard");
        })
        .await?;
    bob.invoke_with_args::<(), _>("JoinChannel".to_string(), |a| {
        a.argument("whiteboard");
    })
    .await?;
    carol
        .invoke_with_args::<(), _>("JoinChannel".to_string(), |a| {
            a.argument("whiteboard");
        })
        .await?;

    alice
        .send_with_args("PublishToChannel".to_string(), |a| {
            a.argument("whiteboard")
                .argument("alice")
                .argument("Updated wireframe v2");
        })
        .await?;

    let (ch, author, upd) = tokio::time::timeout(Duration::from_secs(5), bob_rx.recv())
        .await?
        .ok_or("Bob in room 'design' did not receive whiteboard update")?;
    println!("[Room 'design' / Bob] Received ({ch}) from {author}: {upd}");

    assert!(
        tokio::time::timeout(Duration::from_millis(350), carol_rx.recv())
            .await
            .is_err(),
        "Carol in 'engineering' must be isolated from 'design'"
    );
    println!("[Room 'engineering' / Carol] Verified strict DO shard isolation.");

    let small: DraftSaved = alice
        .invoke_with_args("SaveDraft".to_string(), |a| {
            a.argument("sticky-note").argument("short inline note");
        })
        .await?;
    let before_spill: StorageInspection = alice.invoke("InspectStorage".to_string()).await?;
    println!(
        "[Inline attachment] Room '{}' saved '{}' ({} B) -> spilled_keys={:?}",
        before_spill.room_shard, small.key, small.bytes, before_spill.spilled_item_keys
    );
    assert!(before_spill.spilled_item_keys.is_empty());

    let large_payload = "design-doc-block-".repeat(250);
    let large: DraftSaved = alice
        .invoke_with_args("SaveDraft".to_string(), |a| {
            a.argument("architecture-spec").argument(&large_payload);
        })
        .await?;
    let after_spill: StorageInspection = alice.invoke("InspectStorage".to_string()).await?;
    println!(
        "[SQLite spill] Saved '{}' ({} B) -> spilled_keys={:?}",
        large.key, large.bytes, after_spill.spilled_item_keys
    );
    assert!(after_spill
        .spilled_item_keys
        .iter()
        .any(|k| k == "architecture-spec"));

    let reloaded: Option<String> = alice
        .invoke_with_args("LoadDraft".to_string(), |a| {
            a.argument("architecture-spec");
        })
        .await?;
    assert_eq!(reloaded.as_deref(), Some(large_payload.as_str()));

    alice.disconnect();

    if run_once {
        on_bob.unregister();
        on_carol.unregister();
        bob.disconnect();
        carol.disconnect();
        println!("[02-room-sharded-collab] Verification passed (--once mode exiting).");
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
            active_room: "design".to_string(),
            storage: None,
            feed: VecDeque::new(),
        })),
        events_tx,
    };

    state.connect_primary_room("design", "whiteboard").await?;

    // Background companion peers in isolated room DOs (`bob-rust` in `design`, `carol-rust` in `engineering`).
    let peers_task = tokio::spawn(async move {
        let mut bob_peer = bob;
        let mut carol_peer = carol;
        loop {
            tokio::select! {
                Some((channel, author, update)) = bob_rx.recv() => {
                    if author != "bob-rust" && author != "alice" {
                        let _ = bob_peer
                            .send_with_args("PublishToChannel".to_string(), |a| {
                                a.argument(&channel)
                                    .argument("bob-rust")
                                    .argument(format!("Ack in DO 'design' #{channel}: received '{update}'"));
                            })
                            .await;
                    }
                }
                Some((channel, author, update)) = carol_rx.recv() => {
                    if author != "carol-rust" && author != "carol" {
                        let _ = carol_peer
                            .send_with_args("PublishToChannel".to_string(), |a| {
                                a.argument(&channel)
                                    .argument("carol-rust")
                                    .argument(format!("Ack in DO 'engineering' #{channel}: received '{update}'"));
                            })
                            .await;
                    }
                }
                else => break,
            }
        }
        on_bob.unregister();
        on_carol.unregister();
        bob_peer.disconnect();
        carol_peer.disconnect();
    });

    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(get_index))
        .route("/style.css", get(get_css))
        .route("/app.js", get(get_js))
        .route("/api/state", get(get_state))
        .route("/events", get(get_events))
        .route("/api/connect", post(api_connect))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/inspect", post(api_inspect))
        .route("/api/channel/join", post(api_join_channel))
        .route("/api/channel/leave", post(api_leave_channel))
        .route("/api/channel/publish", post(api_publish))
        .route("/api/draft/save", post(api_save_draft))
        .route("/api/draft/load", post(api_load_draft))
        .with_state(state.clone());

    let bind_port: u16 = env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], bind_port))).await?;
    let local_addr = listener.local_addr()?;
    println!(
        "[02-room-sharded-collab] Rust dxn-signalr-client interactive UI listening on http://{local_addr}"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("[02-room-sharded-collab] Shutting down client UI...");
        })
        .await?;

    if let Some(active) = state.active.lock().await.take() {
        active.shutdown();
    }
    peers_task.abort();
    println!("[02-room-sharded-collab] Stopped cleanly.");
    Ok(())
}
