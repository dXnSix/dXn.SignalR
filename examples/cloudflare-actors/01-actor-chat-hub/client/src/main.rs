use std::{
    collections::VecDeque,
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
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

const MAX_LOG_ENTRIES: usize = 100;
const MAX_MESSAGES: usize = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChatRecord {
    id: i64,
    room: String,
    sender: String,
    body: String,
    sent_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChatStats {
    actor_name: String,
    total_messages: i64,
    total_connections: i64,
    active_sockets: i64,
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
    Message(ChatRecord),
    UserJoined {
        room: String,
        user: String,
    },
    Status {
        connected: bool,
        room: String,
        user: String,
        label: String,
    },
    Log {
        text: String,
    },
}

struct PrimaryConnection {
    client: SignalRClient,
    unregister_fns: Vec<Box<dyn FnOnce() + Send>>,
}

impl PrimaryConnection {
    fn shutdown(&mut self) {
        for unregister in self.unregister_fns.drain(..) {
            unregister();
        }
        self.client.disconnect();
    }
}

struct UiSession {
    connected: bool,
    active_room: String,
    active_user: String,
    messages: VecDeque<ChatRecord>,
    logs: VecDeque<String>,
}

struct AppState {
    endpoint: ParsedEndpoint,
    signalr_url: String,
    web_root: PathBuf,
    primary: Mutex<PrimaryConnection>,
    session: Mutex<UiSession>,
    events_tx: broadcast::Sender<UiEvent>,
    ui_msg_tx: mpsc::UnboundedSender<ChatRecord>,
    ui_join_tx: mpsc::UnboundedSender<(String, String)>,
}

#[derive(Debug, Deserialize)]
struct JoinPayload {
    room: String,
    user: String,
}

#[derive(Debug, Deserialize)]
struct SendPayload {
    room: Option<String>,
    user: Option<String>,
    text: String,
}

#[derive(Debug, Deserialize)]
struct EchoPayload {
    payload: String,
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

fn build_client(endpoint: &ParsedEndpoint) -> Result<SignalRClient, dxn_signalr_client::Error> {
    let secure = endpoint.secure;
    let port = i32::from(endpoint.port);
    SignalRClient::new(&endpoint.host, "chat", |c| {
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

async fn push_log(state: &AppState, text: impl Into<String>) {
    let line = text.into();
    {
        let mut session = state.session.lock().await;
        if session.logs.len() >= MAX_LOG_ENTRIES {
            session.logs.pop_front();
        }
        session.logs.push_back(line.clone());
    }
    let _ = state.events_tx.send(UiEvent::Log { text: line });
}

async fn fetch_actor_stats(endpoint: &ParsedEndpoint) -> serde_json::Value {
    match http_get(endpoint, "/stats").await {
        Ok((200, body)) => serde_json::from_str(&body)
            .unwrap_or_else(|_| serde_json::json!({ "error": "invalid JSON from /stats" })),
        Ok((status, body)) => {
            serde_json::json!({ "error": format!("GET /stats returned HTTP {status}: {body}") })
        }
        Err(err) => serde_json::json!({ "error": err }),
    }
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
    let stats = fetch_actor_stats(&state.endpoint).await;
    let session = state.session.lock().await;
    Json(serde_json::json!({
        "connected": session.connected,
        "signalrUrl": state.signalr_url,
        "activeRoom": session.active_room,
        "activeUser": session.active_user,
        "messages": session.messages.iter().cloned().collect::<Vec<_>>(),
        "logs": session.logs.iter().cloned().collect::<Vec<_>>(),
        "stats": stats,
    }))
}

async fn stats_handler(State(state): State<Arc<AppState>>) -> Response {
    match http_get(&state.endpoint, "/stats").await {
        Ok((200, body)) => match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(val) => Json(val).into_response(),
            Err(err) => (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": format!("invalid /stats JSON: {err}") })),
            )
                .into_response(),
        },
        Ok((status, body)) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("HTTP {status}: {body}") })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": err })),
        )
            .into_response(),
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
                        UiEvent::Message(_) => "message",
                        UiEvent::UserJoined { .. } => "user_joined",
                        UiEvent::Status { .. } => "status",
                        UiEvent::Log { .. } => "log",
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

async fn join_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<JoinPayload>,
) -> Response {
    let room = if payload.room.trim().is_empty() {
        "general".to_string()
    } else {
        payload.room.trim().to_string()
    };
    let user = if payload.user.trim().is_empty() {
        "rust-ui".to_string()
    } else {
        payload.user.trim().to_string()
    };

    let history_res: Result<Vec<ChatRecord>, _> = {
        let mut primary = state.primary.lock().await;
        primary
            .client
            .invoke_with_args("JoinRoom".to_string(), |args| {
                args.argument(&room).argument(&user);
            })
            .await
    };

    match history_res {
        Ok(history) => {
            {
                let mut session = state.session.lock().await;
                session.active_room = room.clone();
                session.active_user = user.clone();
                session.messages.clear();
                for row in &history {
                    session.messages.push_back(row.clone());
                }
            }
            push_log(
                &state,
                format!(
                    "dxn-signalr-client JoinRoom('{room}', '{user}') -> {} SQLite history rows",
                    history.len()
                ),
            )
            .await;
            let stats = fetch_actor_stats(&state.endpoint).await;
            Json(serde_json::json!({
                "room": room,
                "user": user,
                "history": history,
                "stats": stats,
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("JoinRoom failed: {err}") })),
        )
            .into_response(),
    }
}

async fn send_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<SendPayload>,
) -> Response {
    let text = payload.text.trim().to_string();
    if text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Message text cannot be empty" })),
        )
            .into_response();
    }

    let (default_room, default_user) = {
        let session = state.session.lock().await;
        (session.active_room.clone(), session.active_user.clone())
    };
    let room = payload
        .room
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(default_room);
    let user = payload
        .user
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(default_user);

    let send_res: Result<ChatRecord, _> = {
        let mut primary = state.primary.lock().await;
        primary
            .client
            .invoke_with_args("SendToRoom".to_string(), |args| {
                args.argument(&room).argument(&user).argument(&text);
            })
            .await
    };

    match send_res {
        Ok(record) => {
            push_log(
                &state,
                format!(
                    "dxn-signalr-client SendToRoom('#{room}', '{user}') -> persisted id={}",
                    record.id
                ),
            )
            .await;
            Json(serde_json::json!({ "record": record })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("SendToRoom failed: {err}") })),
        )
            .into_response(),
    }
}

async fn echo_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<EchoPayload>,
) -> Response {
    let input = if payload.payload.is_empty() {
        "ping".to_string()
    } else {
        payload.payload
    };
    let started = Instant::now();
    let echo_res: Result<String, _> = {
        let mut primary = state.primary.lock().await;
        primary
            .client
            .invoke_with_args("Echo".to_string(), |args| {
                args.argument(&input);
            })
            .await
    };
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;

    match echo_res {
        Ok(reply) => {
            push_log(
                &state,
                format!("dxn-signalr-client Echo('{input}') -> '{reply}' ({elapsed_ms:.1} ms)"),
            )
            .await;
            Json(serde_json::json!({
                "payload": input,
                "reply": reply,
                "elapsedMs": elapsed_ms,
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("Echo failed: {err}") })),
        )
            .into_response(),
    }
}

async fn reconnect_handler(State(state): State<Arc<AppState>>) -> Response {
    let (room, user) = {
        let session = state.session.lock().await;
        (session.active_room.clone(), session.active_user.clone())
    };

    let _ = state.events_tx.send(UiEvent::Status {
        connected: false,
        room: room.clone(),
        user: user.clone(),
        label: "Reconnecting Rust dxn-signalr-client…".to_string(),
    });

    let mut new_client = match build_client(&state.endpoint) {
        Ok(c) => c,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": format!("build_client failed: {err}") })),
            )
                .into_response();
        }
    };

    let msg_tx = state.ui_msg_tx.clone();
    let join_tx = state.ui_join_tx.clone();
    let msg_sub =
        new_client.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatRecord,)| {
            let _ = msg_tx.send(msg);
        });
    let join_sub =
        new_client.register_typed("UserJoined", move |_ctx, (r, u): (String, String)| {
            let _ = join_tx.send((r, u));
        });

    if let Err(err) = new_client.start().await {
        return (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": format!("reconnect start() failed: {err}") })),
        )
            .into_response();
    }

    let history_res: Result<Vec<ChatRecord>, _> = new_client
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument(&room).argument(&user);
        })
        .await;

    let history = match history_res {
        Ok(h) => h,
        Err(err) => {
            new_client.disconnect();
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": format!("JoinRoom after reconnect failed: {err}") })),
            )
                .into_response();
        }
    };

    {
        let mut primary = state.primary.lock().await;
        primary.shutdown();
        *primary = PrimaryConnection {
            client: new_client,
            unregister_fns: vec![
                Box::new(move || msg_sub.unregister()),
                Box::new(move || join_sub.unregister()),
            ],
        };
    }

    {
        let mut session = state.session.lock().await;
        session.connected = true;
        session.messages.clear();
        for row in &history {
            session.messages.push_back(row.clone());
        }
    }

    let _ = state.events_tx.send(UiEvent::Status {
        connected: true,
        room: room.clone(),
        user: user.clone(),
        label: "Connected (Rust dxn-signalr-client)".to_string(),
    });
    push_log(
        &state,
        format!("Reconnected Rust dxn-signalr-client and rejoined #{room} as '{user}'"),
    )
    .await;

    let stats = fetch_actor_stats(&state.endpoint).await;
    Json(serde_json::json!({
        "connected": true,
        "room": room,
        "user": user,
        "history": history,
        "stats": stats,
    }))
    .into_response()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let run_once = std::env::args().any(|arg| arg == "--once");
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL environment variable is required (set automatically by Aspire AppHost)"
    })?;
    let endpoint = parse_endpoint(&base_url)?;

    println!("[client] connecting Alice and Bob to {base_url}/chat ...");

    let mut alice = build_client(&endpoint)?;
    let mut bob = build_client(&endpoint)?;

    let (alice_msg_tx, mut alice_msg_rx) = mpsc::unbounded_channel::<ChatRecord>();
    let (alice_join_tx, mut alice_join_rx) = mpsc::unbounded_channel::<(String, String)>();
    let (bob_msg_tx, mut bob_msg_rx) = mpsc::unbounded_channel::<ChatRecord>();
    let (bob_join_tx, mut bob_join_rx) = mpsc::unbounded_channel::<(String, String)>();

    let alice_msg_tx_cb = alice_msg_tx.clone();
    let alice_join_tx_cb = alice_join_tx.clone();
    let alice_sub = alice.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatRecord,)| {
        let _ = alice_msg_tx_cb.send(msg);
    });
    let alice_join_sub =
        alice.register_typed("UserJoined", move |_ctx, (room, user): (String, String)| {
            let _ = alice_join_tx_cb.send((room, user));
        });
    let bob_sub = bob.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatRecord,)| {
        let _ = bob_msg_tx.send(msg);
    });
    let bob_join_sub =
        bob.register_typed("UserJoined", move |_ctx, (room, user): (String, String)| {
            let _ = bob_join_tx.send((room, user));
        });

    alice.start().await?;
    bob.start().await?;
    println!("[client] SignalR WebSocket handshake complete for Alice and Bob");

    let echoed: String = alice
        .invoke_with_args("Echo".to_string(), |args| {
            args.argument("hello-cloudflare-actors");
        })
        .await?;
    assert_eq!(echoed, "hello-cloudflare-actors");
    println!("[client] Echo verified -> '{echoed}'");

    let bob_history: Vec<ChatRecord> = bob
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument("general").argument("bob");
        })
        .await?;
    println!(
        "[client] Bob joined room 'general' (history count: {})",
        bob_history.len()
    );

    let alice_history: Vec<ChatRecord> = alice
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument("general").argument("alice");
        })
        .await?;
    println!(
        "[client] Alice joined room 'general' (history count: {})",
        alice_history.len()
    );

    let mut observed_alice_join = false;
    let join_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < join_deadline {
        if let Ok(Some((room, user))) =
            tokio::time::timeout(Duration::from_secs(2), bob_join_rx.recv()).await
        {
            println!("[bob] UserJoined -> room='{room}', user='{user}'");
            if room == "general" && user == "alice" {
                observed_alice_join = true;
                break;
            }
        }
    }
    if !observed_alice_join {
        return Err("Bob did not receive UserJoined for Alice".into());
    }

    let sent_record: ChatRecord = alice
        .invoke_with_args("SendToRoom".to_string(), |args| {
            args.argument("general")
                .argument("alice")
                .argument("Hello from Rust dxn-signalr-client over @cloudflare/actors!");
        })
        .await?;
    println!(
        "[alice] SendToRoom persisted id={} at {}",
        sent_record.id, sent_record.sent_at
    );

    let alice_received = tokio::time::timeout(Duration::from_secs(5), alice_msg_rx.recv())
        .await?
        .ok_or("Alice did not receive broadcasted ReceiveMessage")?;
    let bob_received = tokio::time::timeout(Duration::from_secs(5), bob_msg_rx.recv())
        .await?
        .ok_or("Bob did not receive broadcasted ReceiveMessage")?;

    assert_eq!(alice_received.body, sent_record.body);
    assert_eq!(bob_received.body, sent_record.body);
    assert_eq!(bob_received.sender, "alice");
    assert_eq!(bob_received.room, "general");
    println!(
        "[bob] ReceiveMessage verified -> id={}, room='{}', sender='{}', body='{}'",
        bob_received.id, bob_received.room, bob_received.sender, bob_received.body
    );

    let stats: ChatStats = alice.invoke("GetStats".to_string()).await?;
    assert!(stats.total_messages >= 1);
    assert!(stats.total_connections >= 2);
    println!(
        "[client] @Persist stats verified -> actor='{}', totalMessages={}, totalConnections={}, activeSockets={}",
        stats.actor_name, stats.total_messages, stats.total_connections, stats.active_sockets
    );
    println!("[client] PASS: 01-actor-chat-hub initial verification succeeded.");

    if run_once {
        alice_sub.unregister();
        alice_join_sub.unregister();
        bob_sub.unregister();
        bob_join_sub.unregister();
        alice.disconnect();
        bob.disconnect();
        println!("[client] disconnected cleanly.");
        return Ok(());
    }

    // Drain any buffered startup join events on alice_join_rx.
    while alice_join_rx.try_recv().is_ok() {}

    let mut initial_messages = VecDeque::with_capacity(MAX_MESSAGES);
    for row in alice_history {
        initial_messages.push_back(row);
    }
    initial_messages.push_back(alice_received);

    let mut initial_logs = VecDeque::with_capacity(MAX_LOG_ENTRIES);
    initial_logs.push_back(format!(
        "Connected Rust dxn-signalr-client to {base_url}/chat (actor='{}')",
        stats.actor_name
    ));
    initial_logs.push_back(format!(
        "Startup verification passed: Echo, JoinRoom, SendToRoom, @Persist stats (messages={}, connections={})",
        stats.total_messages, stats.total_connections
    ));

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
        primary: Mutex::new(PrimaryConnection {
            client: alice,
            unregister_fns: vec![
                Box::new(move || alice_sub.unregister()),
                Box::new(move || alice_join_sub.unregister()),
            ],
        }),
        session: Mutex::new(UiSession {
            connected: true,
            active_room: "general".to_string(),
            active_user: "alice".to_string(),
            messages: initial_messages,
            logs: initial_logs,
        }),
        events_tx,
        ui_msg_tx: alice_msg_tx,
        ui_join_tx: alice_join_tx,
    });

    // Forward primary Rust client's live SignalR events to the browser UI over SSE.
    let forward_state = Arc::clone(&state);
    let forward_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(msg) = alice_msg_rx.recv() => {
                    {
                        let mut session = forward_state.session.lock().await;
                        if session.active_room == msg.room {
                            if session.messages.len() >= MAX_MESSAGES {
                                session.messages.pop_front();
                            }
                            session.messages.push_back(msg.clone());
                        }
                    }
                    let _ = forward_state.events_tx.send(UiEvent::Message(msg.clone()));
                    push_log(
                        &forward_state,
                        format!("ReceiveMessage [#{}] ({}) {}: {}", msg.id, msg.room, msg.sender, msg.body),
                    ).await;
                }
                Some((room, user)) = alice_join_rx.recv() => {
                    let _ = forward_state.events_tx.send(UiEvent::UserJoined {
                        room: room.clone(),
                        user: user.clone(),
                    });
                    push_log(
                        &forward_state,
                        format!("UserJoined -> room='{room}', user='{user}'"),
                    ).await;
                }
                else => break,
            }
        }
    });

    // Keep Bob connected as the live second Rust peer replying to messages in `#general`.
    let peer_task = tokio::spawn(async move {
        let mut heartbeat = tokio::time::interval(Duration::from_secs(45));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = heartbeat.tick().await;

        loop {
            tokio::select! {
                Some((room, user)) = bob_join_rx.recv() => {
                    if user != "bob" {
                        println!("[rust-peer/bob] '{user}' joined room '{room}' -> greeting from Bob");
                        let greeting = format!(
                            "Welcome {user}! I'm Bob (second live Rust dxn-signalr-client peer). Mention 'stats' or 'echo' to trigger live RPC replies."
                        );
                        let _: Result<ChatRecord, _> = bob
                            .invoke_with_args("SendToRoom".to_string(), |args| {
                                args.argument(&room).argument("bob").argument(&greeting);
                            })
                            .await;
                    }
                }
                Some(msg) = bob_msg_rx.recv() => {
                    if msg.sender != "bob" {
                        println!(
                            "[rust-peer/bob] received from '{}' in '{}': {}",
                            msg.sender, msg.room, msg.body
                        );
                        let lower = msg.body.to_ascii_lowercase();
                        let reply = if lower.contains("stats") {
                            match bob.invoke::<ChatStats>("GetStats".to_string()).await {
                                Ok(s) => format!(
                                    "@Persist snapshot from Rust peer Bob -> messages={}, connections={}, activeSockets={} (actor='{}')",
                                    s.total_messages, s.total_connections, s.active_sockets, s.actor_name
                                ),
                                Err(err) => format!("Bob failed to read stats: {err}"),
                            }
                        } else if lower.contains("echo") {
                            match bob
                                .invoke_with_args::<String, _>("Echo".to_string(), |args| {
                                    args.argument(&msg.body);
                                })
                                .await
                            {
                                Ok(echo) => format!("Bob verified Echo RPC -> \"{echo}\""),
                                Err(err) => format!("Bob Echo RPC error: {err}"),
                            }
                        } else {
                            format!(
                                "Bob (Rust dxn-signalr-client peer) received #{}: \"{}\"",
                                msg.id, msg.body
                            )
                        };
                        let _: Result<ChatRecord, _> = bob
                            .invoke_with_args("SendToRoom".to_string(), |args| {
                                args.argument(&msg.room).argument("bob").argument(&reply);
                            })
                            .await;
                    }
                }
                _ = heartbeat.tick() => {
                    if let Ok(s) = bob.invoke::<ChatStats>("GetStats".to_string()).await {
                        println!(
                            "[client] live heartbeat -> actor='{}', totalMessages={}, totalConnections={}, activeSockets={}",
                            s.actor_name, s.total_messages, s.total_connections, s.active_sockets
                        );
                    }
                }
                else => break,
            }
        }
        bob_sub.unregister();
        bob_join_sub.unregister();
        bob.disconnect();
    });

    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/", get(index_handler))
        .route("/style.css", get(style_handler))
        .route("/app.js", get(script_handler))
        .route("/api/state", get(state_handler))
        .route("/api/stats", get(stats_handler))
        .route("/events", get(events_handler))
        .route("/api/join", post(join_handler))
        .route("/api/send", post(send_handler))
        .route("/api/echo", post(echo_handler))
        .route("/api/reconnect", post(reconnect_handler))
        .with_state(Arc::clone(&state));

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port));
    let listener = TcpListener::bind(addr).await?;
    let bound_addr = listener.local_addr()?;
    println!(
        "[client] interactive Rust dxn-signalr-client UI listening at http://{bound_addr} (backend: {base_url}/chat)"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!(
                "[client] Ctrl+C received; shutting down client UI and disconnecting peers..."
            );
        })
        .await?;

    forward_task.abort();
    peer_task.abort();
    {
        let mut primary = state.primary.lock().await;
        primary.shutdown();
    }

    println!("[client] disconnected cleanly.");
    Ok(())
}
