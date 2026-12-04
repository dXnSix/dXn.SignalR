use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{routing::get, Json, Router};
use dxn_signalr_macros::hub;
use dxn_signalr_server::{
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, EncodedArg, GroupManager, Hub,
    HubCallerClients, HubCallerContext, HubConnectionHandler, HubException, HubOptions,
    ServerError, ServiceProvider, SystemClock,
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

#[derive(Default)]
struct ChatState {
    history: Mutex<HashMap<String, Vec<ChatMessage>>>,
}

impl ChatState {
    fn append(&self, message: ChatMessage) {
        let mut guard = self.history.lock().expect("chat history lock");
        guard.entry(message.room.clone()).or_default().push(message);
    }

    fn messages(&self, room: &str) -> Vec<ChatMessage> {
        let guard = self.history.lock().expect("chat history lock");
        guard.get(room).cloned().unwrap_or_default()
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

impl Hub for ChatHub {}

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
        if text.contains("forbidden") {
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

    #[hub_method("LeaveRoom")]
    pub async fn leave_room(
        &self,
        ctx: &HubCallerContext,
        groups: Arc<dyn GroupManager>,
        room: String,
        username: String,
    ) -> Result<(), ServerError> {
        groups.remove_from_group(ctx.connection_id(), &room).await?;
        log::info!(
            "chat-server: '{username}' ({}) left room '{room}'",
            ctx.connection_id()
        );
        Ok(())
    }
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
    let app = Router::new()
        .route(
            "/",
            get(|| async {
                Json(serde_json::json!({
                    "example": "01-basic-chat-cli",
                    "status": "ready",
                    "hub": "/chat",
                    "health": "/health"
                }))
            }),
        )
        .route(
            "/health",
            get(|| async { Json(serde_json::json!({ "status": "ready", "hub": "/chat" })) }),
        )
        .map_connection_handler(
            "/chat",
            http_dispatcher,
            handler,
            HttpConnectionDispatcherOptions::new(),
        );

    let addr = SocketAddr::from(([127, 0, 0, 1], env_port()));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    log::info!("chat-server listening on http://{bound} (hub: /chat)");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    Ok(())
}
