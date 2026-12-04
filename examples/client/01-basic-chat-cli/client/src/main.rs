use std::{
    convert::Infallible,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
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
use dxn_signalr_client::{CallbackHandler, ErrorKind, SignalRClient};
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{broadcast, mpsc, Mutex as AsyncMutex, Notify},
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChatMessage {
    room: String,
    sender: String,
    text: String,
    sent_at_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct CallerInfo {
    connection_id: String,
    username: String,
    room: String,
    protocol: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct RoomStats {
    room: String,
    message_count: usize,
    members: Vec<String>,
    active_connections: usize,
}

#[derive(Clone)]
struct Endpoint {
    secure: bool,
    host: String,
    port: Option<i32>,
    raw_url: String,
}

enum BotEvent {
    Joined { user: String, room: String },
    Message(ChatMessage),
}

type UnregisterFn = Box<dyn FnOnce() + Send>;

struct ActiveSession {
    client: SignalRClient,
    username: String,
    room: String,
    on_message: Option<UnregisterFn>,
    on_joined: UnregisterFn,
    on_left: UnregisterFn,
}

struct UiAppState {
    endpoint: Endpoint,
    web_root: PathBuf,
    session: AsyncMutex<Option<ActiveSession>>,
    subscribed: Mutex<bool>,
    messages: Mutex<Vec<ChatMessage>>,
    last_stats: Mutex<Option<RoomStats>>,
    events_tx: broadcast::Sender<(String, String)>,
}

impl UiAppState {
    fn emit(&self, event_name: &str, payload: &impl Serialize) {
        if let Ok(json) = serde_json::to_string(payload) {
            let _ = self.events_tx.send((event_name.to_string(), json));
        }
    }

    fn record_message(&self, msg: ChatMessage) {
        let mut guard = self.messages.lock().expect("messages lock");
        guard.push(msg);
        if guard.len() > 200 {
            let drain = guard.len() - 200;
            guard.drain(0..drain);
        }
    }

    fn set_history(&self, history: Vec<ChatMessage>) {
        *self.messages.lock().expect("messages lock") = history;
    }

    fn is_subscribed(&self) -> bool {
        *self.subscribed.lock().expect("subscribed lock")
    }

    fn set_subscribed(&self, enabled: bool) {
        *self.subscribed.lock().expect("subscribed lock") = enabled;
    }

    async fn connect_user(
        self: &Arc<Self>,
        username: String,
        room: String,
    ) -> Result<(serde_json::Value, Vec<ChatMessage>, RoomStats), String> {
        // Cleanly close any existing session first.
        if let Some(mut old) = self.session.lock().await.take() {
            if let Some(unreg) = old.on_message.take() {
                unreg();
            }
            (old.on_joined)();
            (old.on_left)();
            let _ = old
                .client
                .invoke_with_args::<(), _>("LeaveRoom".to_string(), |args| {
                    args.argument(&old.room).argument(&old.username);
                })
                .await;
            old.client.stop().await;
        }

        let mut client = connect_chat(&self.endpoint)
            .await
            .map_err(|e| format!("Failed to connect Rust dxn-signalr-client: {e}"))?;

        let on_message = if self.is_subscribed() {
            Some(attach_message_handler(&mut client, self))
        } else {
            None
        };

        let state_join = self.clone();
        let on_joined_h = client.register("UserJoined", move |ctx| {
            if let (Ok(user), Ok(joined_room)) =
                (ctx.argument::<String>(0), ctx.argument::<String>(1))
            {
                state_join.emit(
                    "system",
                    &serde_json::json!({ "text": format!("{user} joined #{joined_room}") }),
                );
            }
        });
        let on_joined: UnregisterFn = Box::new(move || on_joined_h.unregister());

        let state_left = self.clone();
        let on_left_h = client.register("UserLeft", move |ctx| {
            if let (Ok(user), Ok(left_room)) =
                (ctx.argument::<String>(0), ctx.argument::<String>(1))
            {
                state_left.emit(
                    "system",
                    &serde_json::json!({ "text": format!("{user} left #{left_room}") }),
                );
            }
        });
        let on_left: UnregisterFn = Box::new(move || on_left_h.unregister());

        let history: Vec<ChatMessage> = client
            .invoke_with_args("JoinRoom".to_string(), |args| {
                args.argument(&room).argument(&username);
            })
            .await
            .map_err(|e| format!("JoinRoom failed: {e}"))?;

        self.set_history(history.clone());

        let stats: RoomStats = client
            .invoke_with_args("RoomStats".to_string(), |args| {
                args.argument(&room);
            })
            .await
            .map_err(|e| format!("RoomStats failed: {e}"))?;
        *self.last_stats.lock().expect("last_stats lock") = Some(stats.clone());

        let conn_id = client.connection_id();
        *self.session.lock().await = Some(ActiveSession {
            client,
            username: username.clone(),
            room: room.clone(),
            on_message,
            on_joined,
            on_left,
        });

        let status = serde_json::json!({
            "connected": true,
            "connectionId": conn_id,
            "username": username,
            "room": room,
            "subscribed": self.is_subscribed(),
            "serverUrl": self.endpoint.raw_url,
        });
        self.emit("status", &status);
        self.emit("stats", &stats);
        Ok((status, history, stats))
    }
}

fn attach_message_handler(client: &mut SignalRClient, state: &Arc<UiAppState>) -> UnregisterFn {
    let state_cb = state.clone();
    let h = client.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatMessage,)| {
        state_cb.record_message(msg.clone());
        state_cb.emit("message", &msg);
    });
    Box::new(move || h.unregister())
}

fn parse_endpoint(url: &str) -> Result<Endpoint, String> {
    let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(format!(
            "SIGNALR_URL must start with http:// or https://: {url}"
        ));
    };

    let authority = rest.split('/').next().unwrap_or_default();
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (
            h.to_string(),
            Some(
                p.parse::<i32>()
                    .map_err(|e| format!("invalid port in {url}: {e}"))?,
            ),
        ),
        None => (authority.to_string(), None),
    };
    if host.is_empty() {
        return Err(format!("missing host in {url}"));
    }

    Ok(Endpoint {
        secure,
        host,
        port,
        raw_url: url.to_string(),
    })
}

async fn connect_chat(endpoint: &Endpoint) -> Result<SignalRClient, dxn_signalr_client::Error> {
    SignalRClient::connect_with(&endpoint.host, "chat", |c| {
        if endpoint.secure {
            c.secure();
        } else {
            c.unsecure();
        }
        if let Some(port) = endpoint.port {
            c.with_port(port);
        }
    })
    .await
}

async fn run_startup_verification(
    endpoint: &Endpoint,
    room: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    log::info!("Running startup self-check with Alice and Bob in #{room}...");
    let mut alice = connect_chat(endpoint).await?;
    let mut bob = connect_chat(endpoint).await?;

    let bob_inbox: Arc<Mutex<Vec<ChatMessage>>> = Arc::new(Mutex::new(Vec::new()));
    let bob_notify = Arc::new(Notify::new());

    let joined_events = Arc::new(Mutex::new(Vec::<String>::new()));
    let joined_events_cb = joined_events.clone();
    let on_joined = alice.register("UserJoined", move |ctx| {
        if let (Ok(user), Ok(joined_room)) = (ctx.argument::<String>(0), ctx.argument::<String>(1))
        {
            log::info!("[Alice <- UserJoined] {user} joined #{joined_room}");
            joined_events_cb.lock().expect("joined lock").push(user);
        }
    });

    let inbox_cb = bob_inbox.clone();
    let notify_cb = bob_notify.clone();
    let on_message = bob.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatMessage,)| {
        log::info!(
            "[Bob <- ReceiveMessage] #{}: <{}> {}",
            msg.room,
            msg.sender,
            msg.text
        );
        inbox_cb.lock().expect("inbox lock").push(msg);
        notify_cb.notify_one();
    });

    let _alice_initial: Vec<ChatMessage> = alice
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument(room).argument("alice");
        })
        .await?;
    let _bob_initial: Vec<ChatMessage> = bob
        .invoke_with_args("JoinRoom".to_string(), |args| {
            args.argument(room).argument("bob");
        })
        .await?;

    let who: CallerInfo = alice.invoke("WhoAmI".to_string()).await?;
    log::info!(
        "WhoAmI -> user={} room=#{} protocol={} conn={}",
        who.username,
        who.room,
        who.protocol,
        who.connection_id
    );

    alice
        .send_with_args("SendMessage".to_string(), |args| {
            args.argument(room)
                .argument("alice")
                .argument("Hello from Rust dxn-signalr-client!");
        })
        .await?;
    tokio::time::timeout(Duration::from_secs(5), bob_notify.notified()).await?;

    bob.invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
        args.argument(room)
            .argument("bob")
            .argument("Startup self-check passed! Use the chat-client UI to chat with rust-bot.");
    })
    .await?;
    tokio::time::timeout(Duration::from_secs(5), bob_notify.notified()).await?;

    let stats: RoomStats = alice
        .invoke_with_args("RoomStats".to_string(), |args| {
            args.argument(room);
        })
        .await?;
    log::info!(
        "RoomStats #{}: messages={} members={:?}",
        stats.room,
        stats.message_count,
        stats.members
    );

    let moderated = alice
        .invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
            args.argument(room)
                .argument("alice")
                .argument("this contains a forbidden phrase");
        })
        .await;
    match moderated {
        Err(err) if err.kind() == ErrorKind::Hub => {
            log::info!(
                "Observed expected HubException: {}",
                err.server_message().unwrap_or("<no server message>")
            );
        }
        other => {
            return Err(format!("expected ErrorKind::Hub, got {other:?}").into());
        }
    }

    on_message.unregister();
    on_joined.unregister();

    let count_before = bob_inbox.lock().expect("inbox lock").len();
    alice
        .invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
            args.argument(room)
                .argument("alice")
                .argument("Verified unregister(): Bob detached ReceiveMessage.");
        })
        .await?;
    tokio::time::sleep(Duration::from_millis(120)).await;
    let count_after = bob_inbox.lock().expect("inbox lock").len();
    assert_eq!(
        count_before, count_after,
        "unregistered callback should no longer fire"
    );

    alice
        .invoke_with_args::<(), _>("LeaveRoom".to_string(), |args| {
            args.argument(room).argument("alice");
        })
        .await?;
    bob.invoke_with_args::<(), _>("LeaveRoom".to_string(), |args| {
        args.argument(room).argument("bob");
    })
    .await?;

    alice.stop().await;
    bob.disconnect();
    log::info!("Startup verification passed.");
    Ok(())
}

fn content_type_for(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json") => "application/json; charset=utf-8",
        _ => "application/octet-stream",
    }
}

async fn serve_file(path: PathBuf) -> Response {
    match tokio::task::spawn_blocking(move || std::fs::read(&path).map(|bytes| (path, bytes))).await
    {
        Ok(Ok((path, bytes))) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type_for(&path))
            .header(header::CACHE_CONTROL, "no-store")
            .body(axum::body::Body::from(bytes))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        _ => (StatusCode::NOT_FOUND, "File not found").into_response(),
    }
}

async fn serve_index(State(state): State<Arc<UiAppState>>) -> Response {
    serve_file(state.web_root.join("index.html")).await
}

async fn serve_app_js(State(state): State<Arc<UiAppState>>) -> Response {
    serve_file(state.web_root.join("app.js")).await
}

async fn serve_style_css(State(state): State<Arc<UiAppState>>) -> Response {
    serve_file(state.web_root.join("style.css")).await
}

async fn api_state(State(state): State<Arc<UiAppState>>) -> Json<serde_json::Value> {
    let guard = state.session.lock().await;
    let (connected, conn_id, username, room) = match guard.as_ref() {
        Some(s) => (
            true,
            s.client.connection_id(),
            s.username.clone(),
            s.room.clone(),
        ),
        None => (false, None, "rust-user".to_string(), "lobby".to_string()),
    };
    drop(guard);

    let messages = state.messages.lock().expect("messages lock").clone();
    let stats = state.last_stats.lock().expect("last_stats lock").clone();
    Json(serde_json::json!({
        "connected": connected,
        "connectionId": conn_id,
        "username": username,
        "room": room,
        "subscribed": state.is_subscribed(),
        "serverUrl": state.endpoint.raw_url,
        "messages": messages,
        "stats": stats,
    }))
}

async fn api_events(
    State(state): State<Arc<UiAppState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok((name, data)) => {
                    let ev = Event::default().event(name).data(data);
                    return Some((Ok(ev), rx));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

#[derive(Deserialize)]
struct ConnectRequest {
    username: Option<String>,
    room: Option<String>,
}

async fn api_connect(
    State(state): State<Arc<UiAppState>>,
    Json(req): Json<ConnectRequest>,
) -> Response {
    let username = req
        .username
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "rust-user".to_string());
    let room = req
        .room
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "lobby".to_string());

    match state.connect_user(username, room).await {
        Ok((status, history, stats)) => Json(serde_json::json!({
            "ok": true,
            "status": status,
            "history": history,
            "stats": stats,
        }))
        .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err })),
        )
            .into_response(),
    }
}

async fn api_disconnect(State(state): State<Arc<UiAppState>>) -> Json<serde_json::Value> {
    if let Some(mut old) = state.session.lock().await.take() {
        if let Some(unreg) = old.on_message.take() {
            unreg();
        }
        (old.on_joined)();
        (old.on_left)();
        let _ = old
            .client
            .invoke_with_args::<(), _>("LeaveRoom".to_string(), |args| {
                args.argument(&old.room).argument(&old.username);
            })
            .await;
        old.client.stop().await;
        state.emit(
            "system",
            &serde_json::json!({ "text": format!("Left #{} and disconnected cleanly.", old.room) }),
        );
    }
    let status = serde_json::json!({
        "connected": false,
        "connectionId": serde_json::Value::Null,
        "subscribed": state.is_subscribed(),
        "serverUrl": state.endpoint.raw_url,
    });
    state.emit("status", &status);
    Json(serde_json::json!({ "ok": true, "status": status }))
}

#[derive(Deserialize)]
struct SendRequest {
    text: String,
    mode: Option<String>,
}

async fn api_send(State(state): State<Arc<UiAppState>>, Json(req): Json<SendRequest>) -> Response {
    let text = req.text.trim().to_string();
    if text.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "ok": false, "error": "Message text cannot be empty." })),
        )
            .into_response();
    }

    let (mut client, room, username) = {
        let guard = state.session.lock().await;
        let Some(sess) = guard.as_ref() else {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "ok": false, "error": "Client is not connected." })),
            )
                .into_response();
        };
        (
            sess.client.clone(),
            sess.room.clone(),
            sess.username.clone(),
        )
    };

    let use_invoke = req.mode.as_deref() == Some("invoke");
    let res = if use_invoke {
        client
            .invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
                args.argument(&room).argument(&username).argument(&text);
            })
            .await
    } else {
        client
            .send_with_args("SendMessage".to_string(), |args| {
                args.argument(&room).argument(&username).argument(&text);
            })
            .await
    };

    match res {
        Ok(()) => Json(serde_json::json!({
            "ok": true,
            "mode": if use_invoke { "invoke_with_args (RPC)" } else { "send_with_args (fire-and-forget)" },
            "room": room,
            "sender": username,
            "text": text,
        }))
        .into_response(),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "ok": false,
                "errorKind": format!("{:?}", err.kind()),
                "isHubException": err.kind() == ErrorKind::Hub,
                "serverMessage": err.server_message(),
                "error": err.to_string(),
            })),
        )
            .into_response(),
    }
}

async fn api_whoami(State(state): State<Arc<UiAppState>>) -> Response {
    let mut client = {
        let guard = state.session.lock().await;
        let Some(sess) = guard.as_ref() else {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "ok": false, "error": "Client is not connected." })),
            )
                .into_response();
        };
        sess.client.clone()
    };

    match client.invoke::<CallerInfo>("WhoAmI".to_string()).await {
        Ok(info) => Json(serde_json::json!({ "ok": true, "result": info })).into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_stats(State(state): State<Arc<UiAppState>>) -> Response {
    let (mut client, room) = {
        let guard = state.session.lock().await;
        let Some(sess) = guard.as_ref() else {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "ok": false, "error": "Client is not connected." })),
            )
                .into_response();
        };
        (sess.client.clone(), sess.room.clone())
    };

    match client
        .invoke_with_args::<RoomStats, _>("RoomStats".to_string(), |args| {
            args.argument(&room);
        })
        .await
    {
        Ok(stats) => {
            *state.last_stats.lock().expect("last_stats lock") = Some(stats.clone());
            state.emit("stats", &stats);
            Json(serde_json::json!({ "ok": true, "result": stats })).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_history(State(state): State<Arc<UiAppState>>) -> Response {
    let (mut client, room) = {
        let guard = state.session.lock().await;
        let Some(sess) = guard.as_ref() else {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "ok": false, "error": "Client is not connected." })),
            )
                .into_response();
        };
        (sess.client.clone(), sess.room.clone())
    };

    match client
        .invoke_with_args::<Vec<ChatMessage>, _>("GetHistory".to_string(), |args| {
            args.argument(&room);
        })
        .await
    {
        Ok(history) => {
            state.set_history(history.clone());
            Json(serde_json::json!({ "ok": true, "room": room, "messages": history }))
                .into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct SubscriptionRequest {
    enabled: bool,
}

async fn api_subscription(
    State(state): State<Arc<UiAppState>>,
    Json(req): Json<SubscriptionRequest>,
) -> Json<serde_json::Value> {
    state.set_subscribed(req.enabled);
    let mut guard = state.session.lock().await;
    if let Some(sess) = guard.as_mut() {
        if let Some(existing) = sess.on_message.take() {
            existing();
        }
        if req.enabled {
            sess.on_message = Some(attach_message_handler(&mut sess.client, &state));
        }
    }
    let msg = if req.enabled {
        "Re-registered Rust dxn-signalr-client ReceiveMessage callback (live updates resumed)."
    } else {
        "Called CallbackHandler::unregister() on ReceiveMessage (incoming messages muted until re-enabled)."
    };
    state.emit("system", &serde_json::json!({ "text": msg }));
    Json(serde_json::json!({ "ok": true, "subscribed": req.enabled }))
}

async fn api_hub_exception(State(state): State<Arc<UiAppState>>) -> Response {
    let (mut client, room, username) = {
        let guard = state.session.lock().await;
        let Some(sess) = guard.as_ref() else {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "ok": false, "error": "Client is not connected." })),
            )
                .into_response();
        };
        (
            sess.client.clone(),
            sess.room.clone(),
            sess.username.clone(),
        )
    };

    let res = client
        .invoke_with_args::<(), _>("SendMessage".to_string(), |args| {
            args.argument(&room)
                .argument(&username)
                .argument("Testing server moderation with a forbidden keyword");
        })
        .await;

    match res {
        Err(err) => Json(serde_json::json!({
            "ok": false,
            "errorKind": format!("{:?}", err.kind()),
            "isHubException": err.kind() == ErrorKind::Hub,
            "serverMessage": err.server_message(),
            "error": err.to_string(),
        }))
        .into_response(),
        Ok(()) => Json(serde_json::json!({
            "ok": true,
            "note": "Unexpectedly succeeded without HubException",
        }))
        .into_response(),
    }
}

fn client_port() -> u16 {
    std::env::var("CLIENT_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(0)
}

async fn run_companion_bot(
    endpoint: Endpoint,
    room: String,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    let mut bot = match connect_chat(&endpoint).await {
        Ok(c) => c,
        Err(err) => {
            log::error!("rust-bot failed to connect: {err}");
            return;
        }
    };
    let (event_tx, mut event_rx) = mpsc::channel::<BotEvent>(64);

    let join_tx = event_tx.clone();
    let on_joined = bot.register("UserJoined", move |ctx| {
        if let (Ok(user), Ok(joined_room)) = (ctx.argument::<String>(0), ctx.argument::<String>(1))
        {
            if user != "rust-bot" {
                let _ = join_tx.try_send(BotEvent::Joined {
                    user,
                    room: joined_room,
                });
            }
        }
    });

    let msg_tx = event_tx.clone();
    let on_msg = bot.register_typed("ReceiveMessage", move |_ctx, (msg,): (ChatMessage,)| {
        if msg.sender != "rust-bot" {
            let _ = msg_tx.try_send(BotEvent::Message(msg));
        }
    });

    if let Ok(history) = bot
        .invoke_with_args::<Vec<ChatMessage>, _>("JoinRoom".to_string(), |args| {
            args.argument(&room).argument("rust-bot");
        })
        .await
    {
        log::info!(
            "rust-bot joined #{room} (conn={:?}, history={} msgs).",
            bot.connection_id(),
            history.len()
        );
    }

    let _ = bot
        .send_with_args("SendMessage".to_string(), |args| {
            args.argument(&room)
                .argument("rust-bot")
                .argument("rust-bot is online! Send any message or try /stats, /whoami, or /ping.");
        })
        .await;

    let mut heartbeat = tokio::time::interval(Duration::from_secs(30));
    heartbeat.tick().await;

    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => break,
            _ = heartbeat.tick() => {
                if let Ok(stats) = bot.invoke_with_args::<RoomStats, _>("RoomStats".to_string(), |args| {
                    args.argument(&room);
                }).await {
                    log::info!(
                        "[rust-bot heartbeat] #{} active_connections={} members={:?} messages={}",
                        stats.room,
                        stats.active_connections,
                        stats.members,
                        stats.message_count
                    );
                }
            }
            Some(ev) = event_rx.recv() => {
                match ev {
                    BotEvent::Joined { user, room: joined_room } => {
                        let greeting = format!(
                            "Welcome @{user}! I am rust-bot running live on a second Rust dxn-signalr-client peer. Try /stats, /whoami, or /ping."
                        );
                        let _ = bot.send_with_args("SendMessage".to_string(), |args| {
                            args.argument(&joined_room)
                                .argument("rust-bot")
                                .argument(&greeting);
                        }).await;
                    }
                    BotEvent::Message(msg) => {
                        let trimmed = msg.text.trim();
                        let reply = if trimmed.eq_ignore_ascii_case("/ping") {
                            format!("Pong from rust-bot (conn={})!", bot.connection_id().unwrap_or_default())
                        } else if trimmed.eq_ignore_ascii_case("/stats") {
                            match bot.invoke_with_args::<RoomStats, _>("RoomStats".to_string(), |args| {
                                args.argument(&msg.room);
                            }).await {
                                Ok(stats) => format!(
                                    "Room #{} stats: {} messages, {} active connections, members: {}",
                                    stats.room,
                                    stats.message_count,
                                    stats.active_connections,
                                    stats.members.join(", ")
                                ),
                                Err(err) => format!("Failed to fetch RoomStats: {err}"),
                            }
                        } else if trimmed.eq_ignore_ascii_case("/whoami") {
                            match bot.invoke::<CallerInfo>("WhoAmI".to_string()).await {
                                Ok(info) => format!(
                                    "I am {} on protocol '{}' (conn={})",
                                    info.username, info.protocol, info.connection_id
                                ),
                                Err(err) => format!("WhoAmI error: {err}"),
                            }
                        } else if trimmed.eq_ignore_ascii_case("/help") {
                            "Commands: /ping, /stats, /whoami, or say anything and I'll reply from Rust!".to_string()
                        } else {
                            format!(
                                "Hey @{}, rust-bot received your message ({} chars) over SignalR!",
                                msg.sender,
                                trimmed.len()
                            )
                        };

                        let _ = bot.send_with_args("SendMessage".to_string(), |args| {
                            args.argument(&msg.room)
                                .argument("rust-bot")
                                .argument(&reply);
                        }).await;
                    }
                }
            }
        }
    }

    on_msg.unregister();
    on_joined.unregister();
    let _ = bot
        .invoke_with_args::<(), _>("LeaveRoom".to_string(), |args| {
            args.argument(&room).argument("rust-bot");
        })
        .await;
    bot.stop().await;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let base_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or pass SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let endpoint = parse_endpoint(&base_url)?;
    let room = "lobby";

    run_startup_verification(&endpoint, room).await?;
    if once_mode {
        log::info!("01-basic-chat-cli (--once) completed cleanly.");
        return Ok(());
    }

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let (events_tx, _) = broadcast::channel::<(String, String)>(128);
    let (shutdown_tx, _) = broadcast::channel::<()>(4);

    let bot_task = tokio::spawn(run_companion_bot(
        endpoint.clone(),
        room.to_string(),
        shutdown_tx.subscribe(),
    ));

    let app_state = Arc::new(UiAppState {
        endpoint,
        web_root,
        session: AsyncMutex::new(None),
        subscribed: Mutex::new(true),
        messages: Mutex::new(Vec::new()),
        last_stats: Mutex::new(None),
        events_tx,
    });

    // Auto-connect the primary interactive Rust client on startup so the UI is live immediately.
    if let Err(err) = app_state
        .connect_user("rust-user".to_string(), room.to_string())
        .await
    {
        log::warn!("Initial interactive client connect failed: {err}");
    }

    let router = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/", get(serve_index))
        .route("/app.js", get(serve_app_js))
        .route("/style.css", get(serve_style_css))
        .route("/api/state", get(api_state))
        .route("/events", get(api_events))
        .route("/api/connect", post(api_connect))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/send", post(api_send))
        .route("/api/whoami", post(api_whoami))
        .route("/api/stats", post(api_stats))
        .route("/api/history", post(api_history))
        .route("/api/subscription", post(api_subscription))
        .route("/api/hub-exception", post(api_hub_exception))
        .with_state(app_state.clone());

    let addr = SocketAddr::from(([127, 0, 0, 1], client_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!("chat-client interactive UI listening on http://{bound} (powered by Rust dxn-signalr-client)");

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = shutdown_tx.send(());
        })
        .await?;

    if let Some(mut sess) = app_state.session.lock().await.take() {
        if let Some(unreg) = sess.on_message.take() {
            unreg();
        }
        (sess.on_joined)();
        (sess.on_left)();
        let _ = sess
            .client
            .invoke_with_args::<(), _>("LeaveRoom".to_string(), |args| {
                args.argument(&sess.room).argument(&sess.username);
            })
            .await;
        sess.client.stop().await;
    }
    let _ = bot_task.await;
    log::info!("01-basic-chat-cli stopped cleanly.");
    Ok(())
}
