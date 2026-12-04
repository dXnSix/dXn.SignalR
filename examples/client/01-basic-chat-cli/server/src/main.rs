use std::{
    collections::{HashMap, HashSet},
    future::Future,
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_macros::hub;
use dxn_signalr_server::{
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, GroupManager, Hub,
    HubCallerClients, HubCallerContext, HubConnectionHandler, HubException, HubMethodContext,
    HubOptions, ServerError, ServiceProvider, SystemClock,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatMessage {
    pub room: String,
    pub sender: String,
    pub text: String,
    pub sent_at_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CallerInfo {
    pub connection_id: String,
    pub username: String,
    pub room: String,
    pub protocol: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomStats {
    pub room: String,
    pub message_count: usize,
    pub members: Vec<String>,
    pub active_connections: usize,
}

#[derive(Clone)]
struct StaticAssets {
    web_root: PathBuf,
    vendor_dir: PathBuf,
}

#[derive(Default)]
struct ChatState {
    history: Mutex<HashMap<String, Vec<ChatMessage>>>,
    /// Maps connection_id -> (username, current_room)
    sessions: Mutex<HashMap<String, (String, String)>>,
    /// Maps room -> set of connection_ids
    room_members: Mutex<HashMap<String, HashSet<String>>>,
}

impl ChatState {
    fn append(&self, message: ChatMessage) {
        let mut guard = self.history.lock().expect("chat history lock");
        let list = guard.entry(message.room.clone()).or_default();
        list.push(message);
        if list.len() > 200 {
            let drain = list.len() - 200;
            list.drain(0..drain);
        }
    }

    fn messages(&self, room: &str) -> Vec<ChatMessage> {
        let guard = self.history.lock().expect("chat history lock");
        guard.get(room).cloned().unwrap_or_default()
    }

    fn record_join(&self, conn_id: &str, room: &str, username: &str) {
        self.sessions.lock().expect("sessions lock").insert(
            conn_id.to_string(),
            (username.to_string(), room.to_string()),
        );
        self.room_members
            .lock()
            .expect("room_members lock")
            .entry(room.to_string())
            .or_default()
            .insert(conn_id.to_string());
    }

    fn record_leave(&self, conn_id: &str, room: &str) {
        if let Some(members) = self
            .room_members
            .lock()
            .expect("room_members lock")
            .get_mut(room)
        {
            members.remove(conn_id);
        }
    }

    fn remove_connection(&self, conn_id: &str) -> Option<(String, String)> {
        let removed = self.sessions.lock().expect("sessions lock").remove(conn_id);
        let mut rooms = self.room_members.lock().expect("room_members lock");
        for members in rooms.values_mut() {
            members.remove(conn_id);
        }
        removed
    }

    fn caller_session(&self, conn_id: &str) -> (String, String) {
        self.sessions
            .lock()
            .expect("sessions lock")
            .get(conn_id)
            .cloned()
            .unwrap_or_else(|| ("anonymous".to_string(), "none".to_string()))
    }

    fn room_stats(&self, room: &str) -> RoomStats {
        let message_count = self
            .history
            .lock()
            .expect("chat history lock")
            .get(room)
            .map(Vec::len)
            .unwrap_or(0);
        let sessions = self.sessions.lock().expect("sessions lock");
        let member_ids = self
            .room_members
            .lock()
            .expect("room_members lock")
            .get(room)
            .cloned()
            .unwrap_or_default();
        let mut members: Vec<String> = member_ids
            .iter()
            .filter_map(|id| sessions.get(id).map(|(user, _)| user.clone()))
            .collect();
        members.sort();
        members.dedup();
        RoomStats {
            room: room.to_string(),
            message_count,
            members,
            active_connections: sessions.len(),
        }
    }
}

pub struct ChatHub {
    state: Arc<ChatState>,
}

impl ChatHub {
    fn new(state: Arc<ChatState>) -> Self {
        Self { state }
    }
}

impl Hub for ChatHub {
    fn on_disconnected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
        _error: Option<ServerError>,
    ) -> Pin<Box<dyn Future<Output = Result<(), ServerError>> + Send + 'a>> {
        Box::pin(async move {
            let conn_id = ctx.context.connection_id().to_string();
            if let Some((username, room)) = self.state.remove_connection(&conn_id) {
                let args = [
                    EncodedArg::from(username.as_str()),
                    EncodedArg::from(room.as_str()),
                ];
                let _ = ctx.clients.group(room).send_core("UserLeft", &args).await;
            }
            Ok(())
        })
    }
}

#[hub]
impl ChatHub {
    #[hub_method("JoinRoom")]
    pub async fn join_room(
        &self,
        ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
        groups: Arc<dyn GroupManager>,
        room: String,
        username: String,
    ) -> Result<Vec<ChatMessage>, ServerError> {
        if room.trim().is_empty() || username.trim().is_empty() {
            return Err(ServerError::Hub(HubException::new(
                "Room and username must not be empty.",
            )));
        }

        groups.add_to_group(ctx.connection_id(), &room).await?;
        self.state
            .record_join(ctx.connection_id(), &room, &username);
        log::info!(
            "chat-server: '{username}' ({}) joined room '{room}'",
            ctx.connection_id()
        );

        let args = [
            EncodedArg::from(username.as_str()),
            EncodedArg::from(room.as_str()),
        ];
        clients
            .group(room.clone())
            .send_core("UserJoined", &args)
            .await?;

        Ok(self.state.messages(&room))
    }

    #[hub_method("SendMessage")]
    pub async fn send_message(
        &self,
        clients: Arc<dyn HubCallerClients>,
        room: String,
        sender: String,
        text: String,
    ) -> Result<(), ServerError> {
        if text.trim().is_empty() {
            return Err(ServerError::Hub(HubException::new(
                "Message text cannot be empty.",
            )));
        }
        if text.to_ascii_lowercase().contains("forbidden") {
            return Err(ServerError::Hub(HubException::new(
                "Message blocked by room moderation policy.",
            )));
        }

        let sent_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let message = ChatMessage {
            room: room.clone(),
            sender,
            text,
            sent_at_ms,
        };
        self.state.append(message.clone());

        let payload = EncodedArg::from_serialize(&message)?;
        clients
            .group(room)
            .send_core("ReceiveMessage", &[payload])
            .await
    }

    #[hub_method("GetHistory")]
    pub fn get_history(&self, room: String) -> Vec<ChatMessage> {
        self.state.messages(&room)
    }

    #[hub_method("WhoAmI")]
    pub fn who_am_i(&self, ctx: &HubCallerContext) -> CallerInfo {
        let (username, room) = self.state.caller_session(ctx.connection_id());
        let protocol = ctx
            .connection()
            .protocol()
            .map(|p| p.name().to_string())
            .unwrap_or_else(|| "json".to_string());
        CallerInfo {
            connection_id: ctx.connection_id().to_string(),
            username,
            room,
            protocol,
        }
    }

    #[hub_method("RoomStats")]
    pub fn room_stats(&self, room: String) -> RoomStats {
        self.state.room_stats(&room)
    }

    #[hub_method("LeaveRoom")]
    pub async fn leave_room(
        &self,
        ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
        groups: Arc<dyn GroupManager>,
        room: String,
        username: String,
    ) -> Result<(), ServerError> {
        groups.remove_from_group(ctx.connection_id(), &room).await?;
        self.state.record_leave(ctx.connection_id(), &room);
        log::info!(
            "chat-server: '{username}' ({}) left room '{room}'",
            ctx.connection_id()
        );
        let args = [
            EncodedArg::from(username.as_str()),
            EncodedArg::from(room.as_str()),
        ];
        let _ = clients.group(room).send_core("UserLeft", &args).await;
        Ok(())
    }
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

async fn serve_index(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("index.html")).await
}

async fn serve_app_js(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("app.js")).await
}

async fn serve_style_css(State(assets): State<StaticAssets>) -> Response {
    serve_file(assets.web_root.join("style.css")).await
}

async fn serve_signalr_vendor(State(assets): State<StaticAssets>) -> Response {
    serve_file(
        assets
            .vendor_dir
            .join("@microsoft")
            .join("signalr")
            .join("dist")
            .join("browser")
            .join("signalr.min.js"),
    )
    .await
}

async fn serve_msgpack_vendor(State(assets): State<StaticAssets>) -> Response {
    serve_file(
        assets
            .vendor_dir
            .join("@microsoft")
            .join("signalr-protocol-msgpack")
            .join("dist")
            .join("browser")
            .join("signalr-protocol-msgpack.min.js"),
    )
    .await
}

fn env_port() -> u16 {
    std::env::var("PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let web_root = std::env::var("WEB_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("web"));
    let vendor_dir = std::env::var("SIGNALR_VENDOR_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("../../../tools-node/node_modules"));
    let assets = StaticAssets {
        web_root,
        vendor_dir,
    };

    let state = Arc::new(ChatState::default());
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let hub = Arc::new(ChatHub::new(state.clone()));
    let descriptor = Arc::new(ChatHub::build_hub_descriptor("ChatHub", hub.clone())?);

    let services = Arc::new(ServiceProvider::new());
    services.register_arc(hub);

    let activator_state = state.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        ChatHub::new(activator_state.clone())
    }));

    let mut hub_options = HubOptions::new();
    hub_options.enable_detailed_errors = Some(true);

    let dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));
    let handler = Arc::new(HubConnectionHandler::new(
        dispatcher,
        lifetime,
        Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        Arc::new(DefaultUserIdProvider),
        hub_options,
        Arc::new(SystemClock),
    ));

    let manager = Arc::new(HttpConnectionManager::new(
        ConnectionOptions::default(),
        Arc::new(SystemClock),
    ));
    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });

    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager));

    let static_router = Router::new()
        .route("/", get(serve_index))
        .route("/app.js", get(serve_app_js))
        .route("/style.css", get(serve_style_css))
        .route("/vendor/signalr.min.js", get(serve_signalr_vendor))
        .route(
            "/vendor/signalr-protocol-msgpack.min.js",
            get(serve_msgpack_vendor),
        )
        .with_state(assets);

    let app = Router::new()
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({
                    "status": "ready",
                    "hub": "/chat",
                    "ui": "/"
                }))
            }),
        )
        .merge(static_router)
        .map_connection_handler(
            "/chat",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!("chat-server listening on http://{bound} (UI: /, hub: /chat)");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    Ok(())
}
