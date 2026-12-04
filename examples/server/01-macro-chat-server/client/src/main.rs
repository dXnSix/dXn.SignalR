use std::{
    convert::Infallible,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex, PoisonError},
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
use futures_util::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{broadcast, mpsc, Mutex as AsyncMutex, Notify},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RoomInfo {
    name: String,
    member_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JoinResult {
    room: String,
    connection_id: String,
    member_count: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChatFeedEntry {
    kind: String,
    sender: String,
    text: String,
    tag: String,
    timestamp_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum UiEvent {
    Chat {
        entry: ChatFeedEntry,
    },
    Rooms {
        rooms: Vec<RoomInfo>,
    },
    State {
        connected: bool,
        connection_id: String,
        display_name: String,
        current_room: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateSnapshot {
    connected: bool,
    server_url: String,
    connection_id: String,
    display_name: String,
    current_room: Option<String>,
    rooms: Vec<RoomInfo>,
    history: Vec<ChatFeedEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SetNameRequest {
    display_name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JoinRoomRequest {
    room: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendMessageRequest {
    text: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AnnounceRequest {
    text: String,
    #[serde(default)]
    exclude_self: bool,
}

struct SharedState {
    connected: bool,
    connection_id: String,
    display_name: String,
    current_room: Option<String>,
    rooms: Vec<RoomInfo>,
    history: Vec<ChatFeedEntry>,
}

#[derive(Clone)]
struct AppState {
    server_url: String,
    user_client: Arc<AsyncMutex<SignalRClient>>,
    shared: Arc<Mutex<SharedState>>,
    events_tx: broadcast::Sender<UiEvent>,
}

impl AppState {
    fn push_entry(&self, kind: &str, sender: &str, text: &str, tag: &str) {
        let entry = ChatFeedEntry {
            kind: kind.to_string(),
            sender: sender.to_string(),
            text: text.to_string(),
            tag: tag.to_string(),
            timestamp_ms: now_epoch_ms(),
        };
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.history.push(entry.clone());
            if guard.history.len() > 120 {
                let excess = guard.history.len() - 120;
                guard.history.drain(0..excess);
            }
        }
        let _ = self.events_tx.send(UiEvent::Chat { entry });
    }

    fn emit_state(&self) {
        let evt = {
            let guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            UiEvent::State {
                connected: guard.connected,
                connection_id: guard.connection_id.clone(),
                display_name: guard.display_name.clone(),
                current_room: guard.current_room.clone(),
            }
        };
        let _ = self.events_tx.send(evt);
    }

    async fn refresh_rooms(&self) -> Result<Vec<RoomInfo>, String> {
        let mut client = self.user_client.lock().await;
        let rooms: Vec<RoomInfo> = client
            .invoke("GetRooms".to_string())
            .await
            .map_err(|e| e.to_string())?;
        drop(client);
        {
            let mut guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            guard.rooms = rooms.clone();
        }
        let _ = self.events_tx.send(UiEvent::Rooms {
            rooms: rooms.clone(),
        });
        Ok(rooms)
    }

    fn snapshot(&self) -> StateSnapshot {
        let guard = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
        StateSnapshot {
            connected: guard.connected,
            server_url: self.server_url.clone(),
            connection_id: guard.connection_id.clone(),
            display_name: guard.display_name.clone(),
            current_room: guard.current_room.clone(),
            rooms: guard.rooms.clone(),
            history: guard.history.clone(),
        }
    }
}

enum PeerEvent {
    Joined {
        room: String,
        user: String,
    },
    Message {
        room: String,
        user: String,
        text: String,
    },
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn client_port() -> u16 {
    for key in ["CLIENT_PORT", "PORT"] {
        if let Ok(raw) = std::env::var(key) {
            if let Ok(port) = raw.trim().parse::<u16>() {
                return port;
            }
        }
    }
    0
}

fn web_root() -> PathBuf {
    std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"))
}

async fn serve_file(path: PathBuf, content_type: &'static str) -> Response {
    match tokio::task::spawn_blocking(move || std::fs::read(&path)).await {
        Ok(Ok(bytes)) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, content_type),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        _ => (StatusCode::NOT_FOUND, "asset not found").into_response(),
    }
}

fn parse_endpoint(raw: &str) -> Result<(bool, String, u16), Box<dyn std::error::Error>> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(format!("SIGNALR_URL must start with http:// or https://, got '{raw}'").into());
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port_str) = authority
        .rsplit_once(':')
        .ok_or_else(|| format!("SIGNALR_URL must include an explicit port, got '{raw}'"))?;
    let port: u16 = port_str.parse()?;
    Ok((secure, host.to_string(), port))
}

async fn connect_chat_client(
    secure: bool,
    host: &str,
    port: u16,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    SignalRClient::connect_with(host, "hubs/chat", move |c| {
        if secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(port));
    })
    .await
}

async fn wait_for_len<T>(
    items: &Arc<Mutex<Vec<T>>>,
    notify: &Arc<Notify>,
    expected: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if items.lock().expect("lock").len() >= expected {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for {expected} events (got {})",
                items.lock().expect("lock").len()
            )
            .into());
        }
        let _ = tokio::time::timeout(Duration::from_millis(100), notify.notified()).await;
    }
}

async fn api_state(State(state): State<AppState>) -> Json<StateSnapshot> {
    let _ = state.refresh_rooms().await;
    Json(state.snapshot())
}

async fn api_events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(event) => {
                    if let Ok(json) = serde_json::to_string(&event) {
                        return Some((Ok(Event::default().data(json)), rx));
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn api_rooms(State(state): State<AppState>) -> Response {
    match state.refresh_rooms().await {
        Ok(rooms) => Json(serde_json::json!({ "rooms": rooms })).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
    }
}

async fn api_set_name(State(state): State<AppState>, Json(req): Json<SetNameRequest>) -> Response {
    let clean = req.display_name.trim().to_string();
    if clean.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "displayName cannot be empty" })),
        )
            .into_response();
    }
    {
        let mut guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
        guard.display_name = clean.clone();
    }
    state.push_entry(
        "msg-notice",
        "",
        &format!("Display name updated to \"{clean}\""),
        "",
    );
    state.emit_state();
    Json(serde_json::json!({ "displayName": clean })).into_response()
}

async fn api_join_room(
    State(state): State<AppState>,
    Json(req): Json<JoinRoomRequest>,
) -> Response {
    let room = req.room.trim().trim_start_matches('#').to_string();
    if room.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "room cannot be empty" })),
        )
            .into_response();
    }

    let (prev_room, display_name) = {
        let guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
        (guard.current_room.clone(), guard.display_name.clone())
    };
    if prev_room.as_deref() == Some(room.as_str()) {
        let rooms = state.refresh_rooms().await.unwrap_or_default();
        return Json(serde_json::json!({ "room": room, "rooms": rooms })).into_response();
    }

    let mut client = state.user_client.lock().await;
    if let Some(old_room) = prev_room {
        let _ = client
            .invoke_with_args::<usize, _>("LeaveRoom".to_string(), |args| {
                args.argument(&old_room).argument(&display_name);
            })
            .await;
    }

    let joined: Result<JoinResult, _> = client
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument(&room).argument(&display_name);
        })
        .await;
    drop(client);

    match joined {
        Ok(res) => {
            {
                let mut guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
                guard.current_room = Some(res.room.clone());
            }
            let rooms = state.refresh_rooms().await.unwrap_or_default();
            state.emit_state();
            Json(serde_json::json!({ "join": res, "rooms": rooms })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_leave_room(State(state): State<AppState>) -> Response {
    let (current_room, display_name) = {
        let guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
        (guard.current_room.clone(), guard.display_name.clone())
    };
    let Some(room) = current_room else {
        return Json(serde_json::json!({ "left": false })).into_response();
    };

    let mut client = state.user_client.lock().await;
    let result: Result<usize, _> = client
        .invoke_with_args("LeaveRoom".to_string(), |args| {
            args.argument(&room).argument(&display_name);
        })
        .await;
    drop(client);

    match result {
        Ok(remaining) => {
            {
                let mut guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
                guard.current_room = None;
            }
            let rooms = state.refresh_rooms().await.unwrap_or_default();
            state.emit_state();
            Json(serde_json::json!({ "left": true, "remaining": remaining, "rooms": rooms }))
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_send_message(
    State(state): State<AppState>,
    Json(req): Json<SendMessageRequest>,
) -> Response {
    let text = req.text.trim().to_string();
    if text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "text cannot be empty" })),
        )
            .into_response();
    }
    let (current_room, display_name) = {
        let guard = state.shared.lock().unwrap_or_else(PoisonError::into_inner);
        (guard.current_room.clone(), guard.display_name.clone())
    };
    let Some(room) = current_room else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "join a room first" })),
        )
            .into_response();
    };

    state.push_entry("msg-self", &display_name, &text, &format!("#{room}"));
    let mut client = state.user_client.lock().await;
    let result = client
        .invoke_with_args::<(), _>("SendToRoom".to_string(), |args| {
            args.argument(&room).argument(&display_name).argument(&text);
        })
        .await;
    drop(client);

    match result {
        Ok(()) => Json(serde_json::json!({ "sent": true, "room": room })).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_announce(State(state): State<AppState>, Json(req): Json<AnnounceRequest>) -> Response {
    let text = req.text.trim().to_string();
    if text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "text cannot be empty" })),
        )
            .into_response();
    }
    let excluded_id = if req.exclude_self {
        state
            .shared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .connection_id
            .clone()
    } else {
        String::new()
    };

    let mut client = state.user_client.lock().await;
    let result = client
        .invoke_with_args::<(), _>("BroadcastExcept".to_string(), |args| {
            args.argument(&excluded_id).argument(&text);
        })
        .await;
    drop(client);

    match result {
        Ok(()) => {
            if req.exclude_self {
                state.push_entry(
                    "msg-notice",
                    "",
                    &format!("Sent BroadcastExcept excluding your own connection ({excluded_id})."),
                    "",
                );
            }
            Json(serde_json::json!({ "sent": true, "excludedConnectionId": excluded_id }))
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let endpoint = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or set SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (secure, host, port) = parse_endpoint(&endpoint)?;
    log::info!("connecting 3 chat clients to {endpoint}/hubs/chat");

    let mut alice = connect_chat_client(secure, &host, port).await?;
    let mut bob = connect_chat_client(secure, &host, port).await?;
    let mut charlie = connect_chat_client(secure, &host, port).await?;

    let alice_notices: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let alice_notify = Arc::new(Notify::new());
    let bob_events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let bob_notify = Arc::new(Notify::new());
    let charlie_events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let a_notices = alice_notices.clone();
    let a_not = alice_notify.clone();
    let alice_notice_reg = alice.register_typed("RoomNotice", move |_ctx, (text,): (String,)| {
        log::info!("[alice] RoomNotice: {text}");
        a_notices.lock().expect("lock").push(text);
        a_not.notify_waiters();
    });

    let b_ev = bob_events.clone();
    let b_not = bob_notify.clone();
    let bob_join_reg =
        bob.register_typed("UserJoined", move |_ctx, (room, user): (String, String)| {
            let line = format!("joined:#{room}:{user}");
            log::info!("[bob] UserJoined: {line}");
            b_ev.lock().expect("lock").push(line);
            b_not.notify_waiters();
        });

    let b_ev = bob_events.clone();
    let b_not = bob_notify.clone();
    let bob_msg_reg = bob.register_typed(
        "ReceiveMessage",
        move |_ctx, (room, user, text): (String, String, String)| {
            let line = format!("msg:#{room}:{user}:{text}");
            log::info!("[bob] ReceiveMessage: {line}");
            b_ev.lock().expect("lock").push(line);
            b_not.notify_waiters();
        },
    );

    let b_ev = bob_events.clone();
    let b_not = bob_notify.clone();
    let bob_sys_reg = bob.register_typed("SystemAnnouncement", move |_ctx, (text,): (String,)| {
        let line = format!("sys:{text}");
        log::info!("[bob] SystemAnnouncement: {line}");
        b_ev.lock().expect("lock").push(line);
        b_not.notify_waiters();
    });

    let c_ev = charlie_events.clone();
    let charlie_msg_reg = charlie.register_typed(
        "ReceiveMessage",
        move |_ctx, (room, user, text): (String, String, String)| {
            c_ev.lock()
                .expect("lock")
                .push(format!("msg:#{room}:{user}:{text}"));
        },
    );
    let c_ev = charlie_events.clone();
    let charlie_sys_reg =
        charlie.register_typed("SystemAnnouncement", move |_ctx, (text,): (String,)| {
            c_ev.lock().expect("lock").push(format!("sys:{text}"));
        });

    // 1. Verify connection identity via WhoAmI.
    let charlie_id: String = charlie.invoke("WhoAmI".to_string()).await?;
    log::info!("charlie connection_id = {charlie_id}");

    // 2. Bob joins #rust-room, then Alice joins #rust-room.
    let bob_join: JoinResult = bob
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument("rust-room").argument("Bob");
        })
        .await?;
    assert_eq!(bob_join.room, "rust-room");
    assert!(bob_join.member_count >= 1);

    let alice_join: JoinResult = alice
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument("rust-room").argument("Alice (Rust)");
        })
        .await?;
    assert!(alice_join.member_count >= 2);
    log::info!(
        "alice ({}) joined #{} ({} members)",
        alice_join.connection_id,
        alice_join.room,
        alice_join.member_count
    );

    wait_for_len(&alice_notices, &alice_notify, 1).await?;
    wait_for_len(&bob_events, &bob_notify, 1).await?;
    assert!(bob_events
        .lock()
        .expect("lock")
        .iter()
        .any(|e| e == "joined:#rust-room:Alice (Rust)"));

    // 3. Alice sends a message to #rust-room.
    alice
        .invoke_with_args::<(), _>("SendToRoom".to_string(), |args| {
            args.argument("rust-room")
                .argument("Alice (Rust)")
                .argument("Hello from #[hub] + #[hub_client]!");
        })
        .await?;

    wait_for_len(&alice_notices, &alice_notify, 2).await?;
    wait_for_len(&bob_events, &bob_notify, 2).await?;
    assert!(bob_events
        .lock()
        .expect("lock")
        .iter()
        .any(|e| e == "msg:#rust-room:Alice (Rust):Hello from #[hub] + #[hub_client]!"));

    // 4. BroadcastExcept excluding Charlie.
    alice
        .invoke_with_args::<(), _>("BroadcastExcept".to_string(), |args| {
            args.argument(&charlie_id)
                .argument("Maintenance window in 10 minutes");
        })
        .await?;

    wait_for_len(&bob_events, &bob_notify, 3).await?;
    assert!(bob_events
        .lock()
        .expect("lock")
        .iter()
        .any(|e| e == "sys:Maintenance window in 10 minutes"));

    // 5. Bob leaves #rust-room; subsequent messages to #rust-room no longer reach Bob.
    let remaining: usize = bob
        .invoke_with_args("LeaveRoom".to_string(), |args| {
            args.argument("rust-room").argument("Bob");
        })
        .await?;
    assert!(remaining >= 1);

    alice
        .invoke_with_args::<(), _>("SendToRoom".to_string(), |args| {
            args.argument("rust-room")
                .argument("Alice (Rust)")
                .argument("After Bob left");
        })
        .await?;
    tokio::time::sleep(Duration::from_millis(150)).await;

    assert_eq!(bob_events.lock().expect("lock").len(), 3);
    assert!(
        charlie_events.lock().expect("lock").is_empty(),
        "charlie was excluded and not in #rust-room"
    );

    bob_join_reg.unregister();
    bob_msg_reg.unregister();
    bob_sys_reg.unregister();
    charlie_msg_reg.unregister();
    charlie_sys_reg.unregister();
    bob.stop().await;
    charlie.stop().await;

    log::info!("01-macro-chat-server live verification PASSED!");

    if once_mode {
        alice_notice_reg.unregister();
        alice.stop().await;
        return Ok(());
    }

    // Spawn live Rust peer loop for Alice (Rust) staying in #rust-room.
    let (peer_tx, mut peer_rx) = mpsc::unbounded_channel::<PeerEvent>();
    let join_tx = peer_tx.clone();
    let alice_join_reg =
        alice.register_typed("UserJoined", move |_ctx, (room, user): (String, String)| {
            log::info!("[alice-peer] UserJoined #{room}: {user}");
            let _ = join_tx.send(PeerEvent::Joined { room, user });
        });
    let msg_tx = peer_tx;
    let alice_msg_reg = alice.register_typed(
        "ReceiveMessage",
        move |_ctx, (room, user, text): (String, String, String)| {
            log::info!("[alice-peer] ReceiveMessage #{room} {user}: {text}");
            let _ = msg_tx.send(PeerEvent::Message { room, user, text });
        },
    );
    let alice_sys_reg =
        alice.register_typed("SystemAnnouncement", move |_ctx, (text,): (String,)| {
            log::info!("[alice-peer] SystemAnnouncement: {text}");
        });

    let alice_peer = Arc::new(AsyncMutex::new(alice));
    let alice_task_client = alice_peer.clone();
    let alice_task = tokio::spawn(async move {
        let mut heartbeat = tokio::time::interval(Duration::from_secs(15));
        heartbeat.tick().await;
        loop {
            tokio::select! {
                maybe_evt = peer_rx.recv() => {
                    let Some(event) = maybe_evt else { break; };
                    match event {
                        PeerEvent::Joined { room, user } if user != "Alice (Rust)" => {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                            let greeting = format!(
                                "Welcome to #{room}, {user}! I am Alice, the live Rust dxn-signalr-client peer."
                            );
                            let mut c = alice_task_client.lock().await;
                            let _ = c
                                .invoke_with_args::<(), _>("SendToRoom".to_string(), |args| {
                                    args.argument(&room)
                                        .argument("Alice (Rust)")
                                        .argument(&greeting);
                                })
                                .await;
                        }
                        PeerEvent::Message { room, user, text } if user != "Alice (Rust)" => {
                            tokio::time::sleep(Duration::from_millis(250)).await;
                            let reply = format!(
                                "Hey {user}! Alice (Rust) received your message in #{room}: \"{text}\""
                            );
                            let mut c = alice_task_client.lock().await;
                            let _ = c
                                .invoke_with_args::<(), _>("SendToRoom".to_string(), |args| {
                                    args.argument(&room)
                                        .argument("Alice (Rust)")
                                        .argument(&reply);
                                })
                                .await;
                        }
                        _ => {}
                    }
                }
                _ = heartbeat.tick() => {
                    let mut c = alice_task_client.lock().await;
                    if c.invoke::<String>("WhoAmI".to_string()).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    // Connect interactive Rust dxn-signalr-client controlled by the local Axum HTTP UI.
    let mut ui_client = connect_chat_client(secure, &host, port).await?;
    let ui_conn_id: String = ui_client.invoke("WhoAmI".to_string()).await?;
    let (events_tx, _) = broadcast::channel::<UiEvent>(128);
    let shared = Arc::new(Mutex::new(SharedState {
        connected: true,
        connection_id: ui_conn_id.clone(),
        display_name: "RustWebUser".to_string(),
        current_room: None,
        rooms: Vec::new(),
        history: Vec::new(),
    }));

    let user_client_arc = Arc::new(AsyncMutex::new(ui_client));
    let app_state = AppState {
        server_url: endpoint.clone(),
        user_client: user_client_arc.clone(),
        shared: shared.clone(),
        events_tx: events_tx.clone(),
    };

    let (ui_join_reg, ui_leave_reg, ui_msg_reg, ui_notice_reg, ui_sys_reg) = {
        let mut c = user_client_arc.lock().await;
        let st = app_state.clone();
        let r1 = c.register_typed("UserJoined", move |_ctx, (room, user): (String, String)| {
            st.push_entry("msg-notice", "", &format!("{user} joined #{room}"), "");
            let st2 = st.clone();
            tokio::spawn(async move {
                let _ = st2.refresh_rooms().await;
            });
        });

        let st = app_state.clone();
        let r2 = c.register_typed("UserLeft", move |_ctx, (room, user): (String, String)| {
            st.push_entry("msg-notice", "", &format!("{user} left #{room}"), "");
            let st2 = st.clone();
            tokio::spawn(async move {
                let _ = st2.refresh_rooms().await;
            });
        });

        let st = app_state.clone();
        let r3 = c.register_typed(
            "ReceiveMessage",
            move |_ctx, (room, user, text): (String, String, String)| {
                let kind = if user.contains("Rust") {
                    "msg-rust"
                } else {
                    "msg-peer"
                };
                st.push_entry(kind, &user, &text, &format!("#{room}"));
            },
        );

        let st = app_state.clone();
        let r4 = c.register_typed("RoomNotice", move |_ctx, (text,): (String,)| {
            st.push_entry("msg-notice", "", &format!("Caller notice: {text}"), "");
        });

        let st = app_state.clone();
        let r5 = c.register_typed("SystemAnnouncement", move |_ctx, (text,): (String,)| {
            st.push_entry("msg-system", "System Announcement", &text, "all_except");
        });

        (r1, r2, r3, r4, r5)
    };

    // Auto-join #rust-room so the UI opens ready to chat with Alice (Rust).
    {
        let mut c = user_client_arc.lock().await;
        let joined: JoinResult = c
            .invoke_with_args("JoinRoom".to_string(), |args| {
                args.argument("rust-room").argument("RustWebUser");
            })
            .await?;
        let mut guard = shared.lock().unwrap_or_else(PoisonError::into_inner);
        guard.current_room = Some(joined.room);
    }
    let _ = app_state.refresh_rooms().await;

    let root = web_root();
    let idx_path = root.join("index.html");
    let app_js_path = root.join("app.js");
    let css_path = root.join("style.css");

    let router = Router::new()
        .route("/health", get(|| async { (StatusCode::OK, "ok") }))
        .route(
            "/",
            get(move || serve_file(idx_path.clone(), "text/html; charset=utf-8")),
        )
        .route(
            "/app.js",
            get(move || serve_file(app_js_path.clone(), "application/javascript; charset=utf-8")),
        )
        .route(
            "/style.css",
            get(move || serve_file(css_path.clone(), "text/css; charset=utf-8")),
        )
        .route("/api/state", get(api_state))
        .route("/events", get(api_events))
        .route("/api/rooms", get(api_rooms))
        .route("/api/name", post(api_set_name))
        .route("/api/rooms/join", post(api_join_room))
        .route("/api/rooms/leave", post(api_leave_room))
        .route("/api/messages", post(api_send_message))
        .route("/api/announce", post(api_announce))
        .with_state(app_state);

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!(
        "macro-chat-client UI listening on http://{local_addr} (connected via Rust dxn-signalr-client to {endpoint}/hubs/chat, connectionId={ui_conn_id})"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, disconnecting Rust chat clients...");
        })
        .await?;

    alice_task.abort();
    ui_join_reg.unregister();
    ui_leave_reg.unregister();
    ui_msg_reg.unregister();
    ui_notice_reg.unregister();
    ui_sys_reg.unregister();
    {
        let c = user_client_arc.lock().await;
        c.stop().await;
    }

    alice_notice_reg.unregister();
    alice_join_reg.unregister();
    alice_msg_reg.unregister();
    alice_sys_reg.unregister();
    {
        let mut a = alice_peer.lock().await;
        let _ = a
            .invoke_with_args::<usize, _>("LeaveRoom".to_string(), |args| {
                args.argument("rust-room").argument("Alice (Rust)");
            })
            .await;
        a.stop().await;
    }
    Ok(())
}
