use std::{
    collections::VecDeque,
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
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
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc, Mutex},
};

const MAX_RECENT_EVENTS: usize = 80;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RoomPresenceSummary {
    room_id: String,
    member_count: i64,
    updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdentifyResult {
    room_id: String,
    user: String,
    member_count: i64,
    directory: Vec<RoomPresenceSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlobalBroadcastResult {
    rooms_reached: i64,
    sockets_delivered: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WhisperAck {
    target_room: String,
    delivered: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CrossRoomAnnouncement {
    from_room: String,
    sender: String,
    text: String,
    delivered_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RoomWhisper {
    from_room: String,
    target_room: String,
    sender: String,
    text: String,
    sent_at: String,
}

#[derive(Debug, Clone)]
struct ParsedEndpoint {
    secure: bool,
    host: String,
    port: u16,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "event", content = "data", rename_all = "snake_case")]
enum UiEvent {
    GlobalAnnouncement(CrossRoomAnnouncement),
    RoomWhisper(RoomWhisper),
    Identified {
        room_id: String,
        user: String,
        member_count: i64,
    },
    Status {
        connected: bool,
        room: String,
        user: String,
        label: String,
    },
}

struct ManagedRoomClient {
    client: SignalRClient,
    unregister_fns: Vec<Box<dyn FnOnce() + Send>>,
}

impl ManagedRoomClient {
    fn shutdown(&mut self) {
        for unregister in self.unregister_fns.drain(..) {
            unregister();
        }
        self.client.disconnect();
    }
}

struct ConsoleSession {
    connected: bool,
    active_room: String,
    active_user: String,
    recent_events: VecDeque<UiEvent>,
}

struct AppState {
    endpoint: ParsedEndpoint,
    signalr_url: String,
    web_root: PathBuf,
    console: Mutex<ManagedRoomClient>,
    session: Mutex<ConsoleSession>,
    events_tx: broadcast::Sender<UiEvent>,
    console_ann_tx: mpsc::UnboundedSender<CrossRoomAnnouncement>,
    console_whisper_tx: mpsc::UnboundedSender<RoomWhisper>,
}

#[derive(Debug, Deserialize)]
struct ConnectPayload {
    room: String,
    user: String,
}

#[derive(Debug, Deserialize)]
struct AnnouncePayload {
    text: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WhisperPayload {
    target_room: String,
    text: String,
}

fn parse_endpoint(raw: &str) -> Result<ParsedEndpoint, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, remainder) = if let Some(rest) = trimmed.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!(
            "SIGNALR_URL must start with http:// or https://, got '{raw}'"
        ));
    };

    let authority = remainder.split('/').next().unwrap_or(remainder);
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => {
            let parsed_port: u16 = p
                .parse()
                .map_err(|_| format!("invalid port '{p}' in SIGNALR_URL '{raw}'"))?;
            (h.to_string(), parsed_port)
        }
        None => (authority.to_string(), if secure { 443 } else { 80 }),
    };

    Ok(ParsedEndpoint { secure, host, port })
}

fn build_room_client(
    endpoint: &ParsedEndpoint,
    room: &str,
) -> Result<SignalRClient, dxn_signalr_client::Error> {
    let secure = endpoint.secure;
    let port = i32::from(endpoint.port);
    let hub_path = format!("rooms/{room}");
    SignalRClient::new(&endpoint.host, &hub_path, |c| {
        if !secure {
            c.unsecure();
        }
        c.with_port(port);
    })
}

fn decode_chunked_bytes(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rest = raw;
    while let Some(pos) = rest.windows(2).position(|w| w == b"\r\n") {
        let size_line = String::from_utf8_lossy(&rest[..pos]);
        let hex = size_line.split(';').next().unwrap_or(&size_line).trim();
        let Ok(size) = usize::from_str_radix(hex, 16) else {
            break;
        };
        let after_size = &rest[pos + 2..];
        if size == 0 || after_size.len() < size {
            break;
        }
        out.extend_from_slice(&after_size[..size]);
        rest = after_size[size..]
            .strip_prefix(b"\r\n")
            .unwrap_or(&after_size[size..]);
    }
    out
}

async fn http_get(endpoint: &ParsedEndpoint, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .map_err(|e| {
            format!(
                "failed to connect to {}:{}: {e}",
                endpoint.host, endpoint.port
            )
        })?;
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\n\r\n",
        endpoint.host, endpoint.port
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| format!("failed to write HTTP request: {e}"))?;
    stream
        .flush()
        .await
        .map_err(|e| format!("failed to flush HTTP request: {e}"))?;

    let mut raw_response = Vec::new();
    stream
        .read_to_end(&mut raw_response)
        .await
        .map_err(|e| format!("failed to read HTTP response: {e}"))?;

    let split_pos = raw_response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response from Actor Worker".to_string())?;
    let header_str = String::from_utf8_lossy(&raw_response[..split_pos]);
    let body_bytes = &raw_response[split_pos + 4..];

    let status_code: u16 = header_str
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| "missing HTTP status code".to_string())?;

    let is_chunked = header_str
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let decoded = if is_chunked {
        decode_chunked_bytes(body_bytes)
    } else {
        body_bytes.to_vec()
    };

    Ok((status_code, String::from_utf8_lossy(&decoded).into_owned()))
}

async fn fetch_directory_http(endpoint: &ParsedEndpoint) -> Vec<RoomPresenceSummary> {
    #[derive(Deserialize)]
    struct DirectoryWrapper {
        rooms: Vec<RoomPresenceSummary>,
    }

    match http_get(endpoint, "/directory").await {
        Ok((200, body)) => serde_json::from_str::<DirectoryWrapper>(&body)
            .map(|w| w.rooms)
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

async fn record_event(state: &AppState, event: UiEvent) {
    {
        let mut session = state.session.lock().await;
        if session.recent_events.len() >= MAX_RECENT_EVENTS {
            session.recent_events.pop_front();
        }
        session.recent_events.push_back(event.clone());
    }
    let _ = state.events_tx.send(event);
}

async fn serve_static_file(
    web_root: &Path,
    file_name: &str,
    content_type: &'static str,
) -> Response {
    let path = web_root.join(file_name);
    match tokio::fs::read(&path).await {
        Ok(bytes) => ([(header::CONTENT_TYPE, content_type)], bytes).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to read '{}': {err}", path.display()),
        )
            .into_response(),
    }
}

async fn health_handler() -> &'static str {
    "ok"
}

async fn index_handler(State(state): State<Arc<AppState>>) -> Response {
    serve_static_file(&state.web_root, "index.html", "text/html; charset=utf-8").await
}

async fn style_handler(State(state): State<Arc<AppState>>) -> Response {
    serve_static_file(&state.web_root, "style.css", "text/css; charset=utf-8").await
}

async fn script_handler(State(state): State<Arc<AppState>>) -> Response {
    serve_static_file(
        &state.web_root,
        "app.js",
        "application/javascript; charset=utf-8",
    )
    .await
}

async fn state_handler(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    let directory = {
        let mut console = state.console.lock().await;
        match console
            .client
            .invoke::<Vec<RoomPresenceSummary>>("ListDirectory".to_string())
            .await
        {
            Ok(rooms) => rooms,
            Err(_) => fetch_directory_http(&state.endpoint).await,
        }
    };
    let session = state.session.lock().await;
    Json(serde_json::json!({
        "connected": session.connected,
        "signalrUrl": state.signalr_url,
        "activeRoom": session.active_room,
        "activeUser": session.active_user,
        "directory": directory,
        "recentEvents": session.recent_events.iter().cloned().collect::<Vec<_>>(),
    }))
}

async fn directory_handler(State(state): State<Arc<AppState>>) -> Response {
    let res: Result<Vec<RoomPresenceSummary>, _> = {
        let mut console = state.console.lock().await;
        console.client.invoke("ListDirectory".to_string()).await
    };
    match res {
        Ok(rooms) => Json(serde_json::json!({ "rooms": rooms })).into_response(),
        Err(_) => {
            let rooms = fetch_directory_http(&state.endpoint).await;
            Json(serde_json::json!({ "rooms": rooms })).into_response()
        }
    }
}

async fn events_handler(
    State(state): State<Arc<AppState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(evt) => {
                    let event_name = match &evt {
                        UiEvent::GlobalAnnouncement(_) => "global_announcement",
                        UiEvent::RoomWhisper(_) => "room_whisper",
                        UiEvent::Identified { .. } => "identified",
                        UiEvent::Status { .. } => "status",
                    };
                    let data = serde_json::to_string(&evt).unwrap_or_else(|_| "{}".to_string());
                    return Some((Ok(Event::default().event(event_name).data(data)), rx));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
}

async fn connect_room_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<ConnectPayload>,
) -> Response {
    let room = if payload.room.trim().is_empty() {
        "gamma".to_string()
    } else {
        payload.room.trim().to_string()
    };
    let user = if payload.user.trim().is_empty() {
        "rust-console".to_string()
    } else {
        payload.user.trim().to_string()
    };

    let _ = state.events_tx.send(UiEvent::Status {
        connected: false,
        room: room.clone(),
        user: user.clone(),
        label: format!("Switching Rust client to /rooms/{room}…"),
    });

    let mut new_client = match build_room_client(&state.endpoint, &room) {
        Ok(c) => c,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": format!("build_room_client failed: {err}") })),
            )
                .into_response();
        }
    };

    let ann_tx = state.console_ann_tx.clone();
    let whisper_tx = state.console_whisper_tx.clone();
    let ann_sub = new_client.register_typed(
        "GlobalAnnouncement",
        move |_ctx, (ann,): (CrossRoomAnnouncement,)| {
            let _ = ann_tx.send(ann);
        },
    );
    let whisper_sub =
        new_client.register_typed("RoomWhisper", move |_ctx, (w,): (RoomWhisper,)| {
            let _ = whisper_tx.send(w);
        });

    if let Err(err) = new_client.start().await {
        return (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("connect to /rooms/{room} failed: {err}") })),
        )
            .into_response();
    }

    let identify_res: Result<IdentifyResult, _> = new_client
        .invoke_with_args("Identify".to_string(), |args| {
            args.argument(&user);
        })
        .await;

    let identified = match identify_res {
        Ok(res) => res,
        Err(err) => {
            new_client.disconnect();
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": format!("Identify failed: {err}") })),
            )
                .into_response();
        }
    };

    {
        let mut console = state.console.lock().await;
        console.shutdown();
        *console = ManagedRoomClient {
            client: new_client,
            unregister_fns: vec![
                Box::new(move || ann_sub.unregister()),
                Box::new(move || whisper_sub.unregister()),
            ],
        };
    }

    {
        let mut session = state.session.lock().await;
        session.connected = true;
        session.active_room = identified.room_id.clone();
        session.active_user = identified.user.clone();
    }

    record_event(
        &state,
        UiEvent::Identified {
            room_id: identified.room_id.clone(),
            user: identified.user.clone(),
            member_count: identified.member_count,
        },
    )
    .await;
    let _ = state.events_tx.send(UiEvent::Status {
        connected: true,
        room: identified.room_id.clone(),
        user: identified.user.clone(),
        label: format!("Connected · /rooms/{} (Rust)", identified.room_id),
    });

    Json(identified).into_response()
}

async fn announce_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<AnnouncePayload>,
) -> Response {
    let text = payload.text.trim().to_string();
    if text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Announcement text is required" })),
        )
            .into_response();
    }

    let res: Result<GlobalBroadcastResult, _> = {
        let mut console = state.console.lock().await;
        console
            .client
            .invoke_with_args("AnnounceGlobally".to_string(), |args| {
                args.argument(&text);
            })
            .await
    };

    match res {
        Ok(result) => Json(result).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("AnnounceGlobally failed: {err}") })),
        )
            .into_response(),
    }
}

async fn whisper_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<WhisperPayload>,
) -> Response {
    let target = payload.target_room.trim().to_string();
    let text = payload.text.trim().to_string();
    if target.is_empty() || text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "targetRoom and text are required" })),
        )
            .into_response();
    }

    let res: Result<WhisperAck, _> = {
        let mut console = state.console.lock().await;
        console
            .client
            .invoke_with_args("WhisperRoom".to_string(), |args| {
                args.argument(&target).argument(&text);
            })
            .await
    };

    match res {
        Ok(ack) => Json(ack).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("WhisperRoom failed: {err}") })),
        )
            .into_response(),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = std::env::args().any(|arg| arg == "--once");
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL environment variable is required (set automatically by Aspire AppHost)"
    })?;
    let endpoint = parse_endpoint(&base_url)?;

    println!(
        "[client] connecting Alice to {base_url}/rooms/alpha and Bob to {base_url}/rooms/beta ..."
    );

    let mut alice = build_room_client(&endpoint, "alpha")?;
    let mut bob = build_room_client(&endpoint, "beta")?;

    let (alice_ann_tx, mut alice_ann_rx) = mpsc::unbounded_channel::<CrossRoomAnnouncement>();
    let (bob_ann_tx, mut bob_ann_rx) = mpsc::unbounded_channel::<CrossRoomAnnouncement>();
    let (alice_whisper_tx, mut alice_whisper_rx) = mpsc::unbounded_channel::<RoomWhisper>();
    let (bob_whisper_tx, mut bob_whisper_rx) = mpsc::unbounded_channel::<RoomWhisper>();

    let alice_ann_sub = alice.register_typed(
        "GlobalAnnouncement",
        move |_ctx, (ann,): (CrossRoomAnnouncement,)| {
            let _ = alice_ann_tx.send(ann);
        },
    );
    let bob_ann_sub = bob.register_typed(
        "GlobalAnnouncement",
        move |_ctx, (ann,): (CrossRoomAnnouncement,)| {
            let _ = bob_ann_tx.send(ann);
        },
    );
    let alice_whisper_sub =
        alice.register_typed("RoomWhisper", move |_ctx, (whisper,): (RoomWhisper,)| {
            let _ = alice_whisper_tx.send(whisper);
        });
    let bob_whisper_sub =
        bob.register_typed("RoomWhisper", move |_ctx, (whisper,): (RoomWhisper,)| {
            let _ = bob_whisper_tx.send(whisper);
        });

    alice.start().await?;
    bob.start().await?;

    let alice_id: IdentifyResult = alice
        .invoke_with_args("Identify".to_string(), |args| {
            args.argument("alice");
        })
        .await?;
    println!(
        "[alice] identified in room='{}' user='{}' members={} (directory rooms={})",
        alice_id.room_id,
        alice_id.user,
        alice_id.member_count,
        alice_id.directory.len()
    );

    let bob_id: IdentifyResult = bob
        .invoke_with_args("Identify".to_string(), |args| {
            args.argument("bob");
        })
        .await?;
    println!(
        "[bob] identified in room='{}' user='{}' members={} (directory rooms={})",
        bob_id.room_id,
        bob_id.user,
        bob_id.member_count,
        bob_id.directory.len()
    );

    let directory: Vec<RoomPresenceSummary> = alice.invoke("ListDirectory".to_string()).await?;
    let has_alpha = directory
        .iter()
        .any(|r| r.room_id == "alpha" && r.member_count >= 1);
    let has_beta = directory
        .iter()
        .any(|r| r.room_id == "beta" && r.member_count >= 1);
    if !has_alpha || !has_beta {
        return Err(
            format!("expected both 'alpha' and 'beta' in directory, got {directory:?}").into(),
        );
    }
    for entry in &directory {
        println!(
            "[directory] room='{}' members={} updatedAt={}",
            entry.room_id, entry.member_count, entry.updated_at
        );
    }

    let broadcast: GlobalBroadcastResult = alice
        .invoke_with_args("AnnounceGlobally".to_string(), |args| {
            args.argument("Cluster maintenance complete across all rooms");
        })
        .await?;
    assert!(broadcast.rooms_reached >= 2);
    assert!(broadcast.sockets_delivered >= 2);
    println!(
        "[alice] AnnounceGlobally reached {} rooms ({} sockets)",
        broadcast.rooms_reached, broadcast.sockets_delivered
    );

    let alice_ann = tokio::time::timeout(Duration::from_secs(5), alice_ann_rx.recv())
        .await?
        .ok_or("Alice did not receive GlobalAnnouncement")?;
    let bob_ann = tokio::time::timeout(Duration::from_secs(5), bob_ann_rx.recv())
        .await?
        .ok_or("Bob did not receive GlobalAnnouncement")?;

    assert_eq!(alice_ann.from_room, "alpha");
    assert_eq!(bob_ann.from_room, "alpha");
    assert_eq!(bob_ann.sender, "alice");
    println!(
        "[bob] GlobalAnnouncement received from '{}' by '{}' at {}: {}",
        bob_ann.from_room, bob_ann.sender, bob_ann.delivered_at, bob_ann.text
    );

    let whisper_ack: WhisperAck = bob
        .invoke_with_args("WhisperRoom".to_string(), |args| {
            args.argument("alpha")
                .argument("Direct Actor.get(\"alpha\") RPC whisper from beta!");
        })
        .await?;
    assert_eq!(whisper_ack.target_room, "alpha");
    assert!(whisper_ack.delivered >= 1);

    let received_whisper = tokio::time::timeout(Duration::from_secs(5), alice_whisper_rx.recv())
        .await?
        .ok_or("Alice did not receive direct RoomWhisper")?;
    assert_eq!(received_whisper.from_room, "beta");
    assert_eq!(received_whisper.target_room, "alpha");
    assert_eq!(received_whisper.sender, "bob");
    println!(
        "[alice] RoomWhisper received from '{}' -> '{}' by '{}' at {}: {}",
        received_whisper.from_room,
        received_whisper.target_room,
        received_whisper.sender,
        received_whisper.sent_at,
        received_whisper.text
    );
    println!("[client] PASS: 03-actor-rpc-multi-room-fanout initial verification succeeded.");

    if run_once {
        alice_ann_sub.unregister();
        bob_ann_sub.unregister();
        alice_whisper_sub.unregister();
        bob_whisper_sub.unregister();
        alice.disconnect();
        bob.disconnect();
        println!("[client] disconnected cleanly.");
        return Ok(());
    }

    // Connect interactive console Rust client to `/rooms/gamma` as `rust-console`.
    let (console_ann_tx, mut console_ann_rx) = mpsc::unbounded_channel::<CrossRoomAnnouncement>();
    let (console_whisper_tx, mut console_whisper_rx) = mpsc::unbounded_channel::<RoomWhisper>();
    let mut console_client = build_room_client(&endpoint, "gamma")?;
    let c_ann_tx = console_ann_tx.clone();
    let c_w_tx = console_whisper_tx.clone();
    let console_ann_sub = console_client.register_typed(
        "GlobalAnnouncement",
        move |_ctx, (ann,): (CrossRoomAnnouncement,)| {
            let _ = c_ann_tx.send(ann);
        },
    );
    let console_whisper_sub =
        console_client.register_typed("RoomWhisper", move |_ctx, (w,): (RoomWhisper,)| {
            let _ = c_w_tx.send(w);
        });
    console_client.start().await?;
    let console_id: IdentifyResult = console_client
        .invoke_with_args("Identify".to_string(), |args| {
            args.argument("rust-console");
        })
        .await?;

    let mut initial_events = VecDeque::with_capacity(MAX_RECENT_EVENTS);
    initial_events.push_back(UiEvent::Identified {
        room_id: console_id.room_id.clone(),
        user: console_id.user.clone(),
        member_count: console_id.member_count,
    });

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let client_port: u16 = std::env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let (events_tx, _) = broadcast::channel::<UiEvent>(256);

    let state = Arc::new(AppState {
        endpoint,
        signalr_url: base_url.clone(),
        web_root,
        console: Mutex::new(ManagedRoomClient {
            client: console_client,
            unregister_fns: vec![
                Box::new(move || console_ann_sub.unregister()),
                Box::new(move || console_whisper_sub.unregister()),
            ],
        }),
        session: Mutex::new(ConsoleSession {
            connected: true,
            active_room: console_id.room_id,
            active_user: console_id.user,
            recent_events: initial_events,
        }),
        events_tx,
        console_ann_tx,
        console_whisper_tx,
    });

    // Forward console Rust client's received SignalR frames to browser UI over SSE.
    let forward_state = Arc::clone(&state);
    let forward_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(ann) = console_ann_rx.recv() => {
                    record_event(&forward_state, UiEvent::GlobalAnnouncement(ann)).await;
                }
                Some(whisper) = console_whisper_rx.recv() => {
                    record_event(&forward_state, UiEvent::RoomWhisper(whisper)).await;
                }
                else => break,
            }
        }
    });

    // Keep Alice (/rooms/alpha) and Bob (/rooms/beta) alive as autonomous Rust peers.
    let peers_task = tokio::spawn(async move {
        let mut presence_tick = tokio::time::interval(Duration::from_secs(60));
        presence_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = presence_tick.tick().await;

        loop {
            tokio::select! {
                Some(ann) = bob_ann_rx.recv() => {
                    println!(
                        "[bob/beta] GlobalAnnouncement from '{}' by '{}': {}",
                        ann.from_room, ann.sender, ann.text
                    );
                    if ann.sender != "alice" && ann.sender != "bob" {
                        let ack_text = format!(
                            "Bob (Rust peer in /rooms/beta) received your global broadcast: \"{}\"",
                            ann.text
                        );
                        let _: Result<WhisperAck, _> = bob
                            .invoke_with_args("WhisperRoom".to_string(), |args| {
                                args.argument(&ann.from_room).argument(&ack_text);
                            })
                            .await;
                    }
                }
                Some(ann) = alice_ann_rx.recv() => {
                    println!(
                        "[alice/alpha] GlobalAnnouncement from '{}' by '{}': {}",
                        ann.from_room, ann.sender, ann.text
                    );
                }
                Some(whisper) = alice_whisper_rx.recv() => {
                    println!(
                        "[alice/alpha] RoomWhisper from '{}' by '{}': {}",
                        whisper.from_room, whisper.sender, whisper.text
                    );
                    if whisper.sender != "alice" && whisper.sender != "bob" {
                        let reply = format!(
                            "Alice (Rust peer in /rooms/alpha) got your direct Actor RPC whisper: \"{}\"",
                            whisper.text
                        );
                        let _: Result<WhisperAck, _> = alice
                            .invoke_with_args("WhisperRoom".to_string(), |args| {
                                args.argument(&whisper.from_room).argument(&reply);
                            })
                            .await;
                    }
                }
                Some(whisper) = bob_whisper_rx.recv() => {
                    println!(
                        "[bob/beta] RoomWhisper from '{}' by '{}': {}",
                        whisper.from_room, whisper.sender, whisper.text
                    );
                    if whisper.sender != "alice" && whisper.sender != "bob" {
                        let reply = format!(
                            "Bob (Rust peer in /rooms/beta) got your direct Actor RPC whisper: \"{}\"",
                            whisper.text
                        );
                        let _: Result<WhisperAck, _> = bob
                            .invoke_with_args("WhisperRoom".to_string(), |args| {
                                args.argument(&whisper.from_room).argument(&reply);
                            })
                            .await;
                    }
                }
                _ = presence_tick.tick() => {
                    if let Ok(rooms) = alice.invoke::<Vec<RoomPresenceSummary>>("ListDirectory".to_string()).await {
                        println!("[client] DirectoryActor live snapshot: {} active room(s)", rooms.len());
                    }
                }
                else => break,
            }
        }

        alice_ann_sub.unregister();
        bob_ann_sub.unregister();
        alice_whisper_sub.unregister();
        bob_whisper_sub.unregister();
        alice.disconnect();
        bob.disconnect();
    });

    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/", get(index_handler))
        .route("/style.css", get(style_handler))
        .route("/app.js", get(script_handler))
        .route("/api/state", get(state_handler))
        .route("/api/directory", get(directory_handler))
        .route("/events", get(events_handler))
        .route("/api/connect", post(connect_room_handler))
        .route("/api/announce", post(announce_handler))
        .route("/api/whisper", post(whisper_handler))
        .with_state(Arc::clone(&state));

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port));
    let listener = TcpListener::bind(addr).await?;
    let bound_addr = listener.local_addr()?;
    println!(
        "[client] interactive Multi-Room RPC Console UI listening at http://{bound_addr} (backend: {base_url}/rooms/{{room}})"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("[client] Ctrl+C received; disconnecting console, Alice, and Bob...");
        })
        .await?;

    forward_task.abort();
    peers_task.abort();
    state.console.lock().await.shutdown();
    println!("[client] disconnected cleanly.");
    Ok(())
}
