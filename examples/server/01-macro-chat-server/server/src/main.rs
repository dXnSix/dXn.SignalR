use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use dxn_signalr_server::{
    hub, hub_client, protocol::BoxFuture, DefaultHubActivator, DefaultHubDispatcher,
    DefaultHubLifetimeManager, DefaultHubProtocolResolver, DefaultUserIdProvider, GroupManager,
    Hub, HubCallerClients, HubCallerContext, HubConnectionHandler, HubMethodContext, HubOptions,
    ServerError, ServiceProvider, SystemClock, TypedClient, TypedHubCallerClients,
};
use dxn_signalr_server_tokio::{
    ConnectionOptions, HttpConnectionDispatcher, HttpConnectionDispatcherOptions,
    HttpConnectionManager, SignalRRouterExt,
};
use serde::Serialize;
use tokio::net::TcpListener;

/// Strongly-typed client contract generated via `#[hub_client]`.
///
/// The macro emits `ChatClientProxy`, implementing both `ChatClient` and `TypedClient` so hub
/// methods can target `caller()`, `others_in_group(...)`, `all()`, and `all_except(...)` with
/// compile-time checked method names and parameter types.
#[hub_client]
pub trait ChatClient {
    #[hub_method("UserJoined")]
    fn user_joined(&self, room: &str, user: &str) -> BoxFuture<'_, Result<(), ServerError>>;

    #[hub_method("UserLeft")]
    fn user_left(&self, room: &str, user: &str) -> BoxFuture<'_, Result<(), ServerError>>;

    #[hub_method("ReceiveMessage")]
    fn receive_message(
        &self,
        room: &str,
        user: &str,
        text: &str,
    ) -> BoxFuture<'_, Result<(), ServerError>>;

    #[hub_method("RoomNotice")]
    fn room_notice(&self, text: &str) -> BoxFuture<'_, Result<(), ServerError>>;

    #[hub_method("SystemAnnouncement")]
    fn system_announcement(&self, text: &str) -> BoxFuture<'_, Result<(), ServerError>>;
}

/// Shared room membership state used for diagnostics and member counts.
#[derive(Clone, Default)]
struct RoomDirectory {
    rooms: Arc<Mutex<HashMap<String, HashSet<String>>>>,
}

impl RoomDirectory {
    fn join(&self, room: &str, connection_id: &str) -> usize {
        let mut guard = self.rooms.lock().unwrap_or_else(PoisonError::into_inner);
        let members = guard.entry(room.to_string()).or_default();
        members.insert(connection_id.to_string());
        members.len()
    }

    fn leave(&self, room: &str, connection_id: &str) -> usize {
        let mut guard = self.rooms.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(members) = guard.get_mut(room) {
            members.remove(connection_id);
            let len = members.len();
            if len == 0 {
                guard.remove(room);
            }
            len
        } else {
            0
        }
    }

    fn remove_connection(&self, connection_id: &str) {
        let mut guard = self.rooms.lock().unwrap_or_else(PoisonError::into_inner);
        guard.retain(|_, members| {
            members.remove(connection_id);
            !members.is_empty()
        });
    }

    fn snapshot(&self) -> Vec<RoomInfo> {
        let guard = self.rooms.lock().unwrap_or_else(PoisonError::into_inner);
        let mut list: Vec<RoomInfo> = guard
            .iter()
            .map(|(name, members)| RoomInfo {
                name: name.clone(),
                member_count: members.len(),
            })
            .collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomInfo {
    pub name: String,
    pub member_count: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JoinResult {
    pub room: String,
    pub connection_id: String,
    pub member_count: usize,
}

pub struct ChatHub {
    directory: RoomDirectory,
}

impl ChatHub {
    fn new(directory: RoomDirectory) -> Self {
        Self { directory }
    }
}

impl Hub for ChatHub {
    fn on_connected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            log::info!("chat client connected: {}", ctx.context.connection_id());
            Ok(())
        })
    }

    fn on_disconnected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
        error: Option<ServerError>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            self.directory
                .remove_connection(ctx.context.connection_id());
            log::info!(
                "chat client disconnected: {} (error={:?})",
                ctx.context.connection_id(),
                error.map(|e| e.to_string())
            );
            Ok(())
        })
    }
}

#[hub]
impl ChatHub {
    #[hub_method("WhoAmI")]
    pub fn who_am_i(&self, ctx: &HubCallerContext) -> String {
        ctx.connection_id().to_string()
    }

    #[hub_method("GetRooms")]
    pub fn get_rooms(&self) -> Vec<RoomInfo> {
        self.directory.snapshot()
    }

    #[hub_method("JoinRoom")]
    pub async fn join_room(
        &self,
        ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
        groups: Arc<dyn GroupManager>,
        room: String,
        display_name: String,
    ) -> Result<JoinResult, ServerError> {
        let connection_id = ctx.connection_id().to_string();
        groups.add_to_group(&connection_id, &room).await?;
        let member_count = self.directory.join(&room, &connection_id);

        let typed = TypedHubCallerClients::<ChatClientProxy>::new(clients);
        typed
            .caller()
            .room_notice(&format!(
                "Welcome to #{room}, {display_name}! ({member_count} member(s) online)"
            ))
            .await?;
        typed
            .others_in_group(room.clone())
            .user_joined(&room, &display_name)
            .await?;

        log::info!("{display_name} ({connection_id}) joined #{room}");
        Ok(JoinResult {
            room,
            connection_id,
            member_count,
        })
    }

    #[hub_method("LeaveRoom")]
    pub async fn leave_room(
        &self,
        ctx: &HubCallerContext,
        clients: Arc<dyn HubCallerClients>,
        groups: Arc<dyn GroupManager>,
        room: String,
        display_name: String,
    ) -> Result<usize, ServerError> {
        let connection_id = ctx.connection_id().to_string();
        groups.remove_from_group(&connection_id, &room).await?;
        let remaining = self.directory.leave(&room, &connection_id);

        let typed = TypedHubCallerClients::<ChatClientProxy>::new(clients);
        typed
            .others_in_group(room.clone())
            .user_left(&room, &display_name)
            .await?;
        typed
            .caller()
            .room_notice(&format!("You left #{room}."))
            .await?;

        log::info!("{display_name} ({connection_id}) left #{room}");
        Ok(remaining)
    }

    #[hub_method("SendToRoom")]
    pub async fn send_to_room(
        &self,
        clients: Arc<dyn HubCallerClients>,
        room: String,
        user: String,
        text: String,
    ) -> Result<(), ServerError> {
        let typed = TypedHubCallerClients::<ChatClientProxy>::new(clients);
        typed
            .others_in_group(room.clone())
            .receive_message(&room, &user, &text)
            .await?;
        typed
            .caller()
            .room_notice(&format!("Delivered to #{room}: {text}"))
            .await?;
        Ok(())
    }

    #[hub_method("BroadcastExcept")]
    pub async fn broadcast_except(
        &self,
        clients: Arc<dyn HubCallerClients>,
        excluded_connection_id: String,
        announcement: String,
    ) -> Result<(), ServerError> {
        let proxy = ChatClientProxy::from_client_proxy(
            clients.all_except(vec![excluded_connection_id.clone()]),
        );
        proxy.system_announcement(&announcement).await?;
        log::info!("broadcast announcement (excluded {excluded_connection_id}): {announcement}");
        Ok(())
    }
}

#[derive(Clone)]
struct WebAssets {
    web_root: PathBuf,
    vendor_dir: PathBuf,
}

impl WebAssets {
    fn from_env() -> Self {
        let web_root = std::env::var("WEB_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("web"));
        let vendor_dir = std::env::var("SIGNALR_VENDOR_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("../../../tools-node/node_modules"));
        Self {
            web_root,
            vendor_dir,
        }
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
}

fn env_port() -> u16 {
    for key in ["PORT", "ASPNETCORE_HTTP_PORTS"] {
        if let Ok(raw) = std::env::var(key) {
            if let Ok(port) = raw.trim().parse::<u16>() {
                return port;
            }
        }
    }
    0
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let directory = RoomDirectory::default();
    let hub = Arc::new(ChatHub::new(directory.clone()));
    let descriptor = Arc::new(ChatHub::build_hub_descriptor("ChatHub", hub)?);
    log::info!(
        "registered ChatHub methods: {:?}",
        ChatHub::discovered_hub_methods()
    );

    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let services = Arc::new(ServiceProvider::new());
    let hub_options = HubOptions::new();

    let dir_for_activator = directory.clone();
    let activator = Arc::new(DefaultHubActivator::new(move || {
        ChatHub::new(dir_for_activator.clone())
    }));

    let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        activator,
        lifetime.clone(),
        hub_options.clone(),
        services,
    ));

    let handler = Arc::new(HubConnectionHandler::new(
        hub_dispatcher,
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
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(manager.clone()));

    let scan_manager = manager.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            let _ = scan_manager.scan().await;
        }
    });

    let assets = WebAssets::from_env();
    let idx_path = assets.web_root.join("index.html");
    let app_js_path = assets.web_root.join("app.js");
    let css_path = assets.web_root.join("style.css");
    let signalr_js_path = assets
        .vendor_dir
        .join("@microsoft/signalr/dist/browser/signalr.min.js");
    let msgpack_js_path = assets
        .vendor_dir
        .join("@microsoft/signalr-protocol-msgpack/dist/browser/signalr-protocol-msgpack.min.js");

    let app = Router::new()
        .route(
            "/",
            get(move || WebAssets::serve_file(idx_path.clone(), "text/html; charset=utf-8")),
        )
        .route(
            "/app.js",
            get(move || {
                WebAssets::serve_file(app_js_path.clone(), "application/javascript; charset=utf-8")
            }),
        )
        .route(
            "/style.css",
            get(move || WebAssets::serve_file(css_path.clone(), "text/css; charset=utf-8")),
        )
        .route(
            "/vendor/signalr.min.js",
            get(move || {
                WebAssets::serve_file(
                    signalr_js_path.clone(),
                    "application/javascript; charset=utf-8",
                )
            }),
        )
        .route(
            "/vendor/signalr-protocol-msgpack.min.js",
            get(move || {
                WebAssets::serve_file(
                    msgpack_js_path.clone(),
                    "application/javascript; charset=utf-8",
                )
            }),
        )
        .route(
            "/health",
            get(|| async {
                Json(serde_json::json!({ "status": "ready", "example": "01-macro-chat-server" }))
            }),
        )
        .map_hub(
            "/hubs/chat",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    log::info!("macro-chat-server listening on http://{local_addr} (hub at /hubs/chat)");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            log::info!("shutdown signal received, draining connections...");
        })
        .await?;

    let _ = manager.close_connections().await;
    Ok(())
}
