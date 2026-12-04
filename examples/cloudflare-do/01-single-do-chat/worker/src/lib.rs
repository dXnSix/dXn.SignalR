//! Example 01: Minimal Production Single-Shard `SignalRHubDO`.
//!
//! Demonstrates:
//! - Stateless Edge Worker `EdgeWorkerRouter` with WebSockets-only `/negotiate` (zero DO wake).
//! - Immutable `cid:` / `uid:` WebSocket tags via `build_immutable_tags`.
//! - SQLite-backed `SignalRHubDO` (`new_sqlite_classes`) with WebSocket Hibernation.
//! - Zero-wake edge JSON ping auto-response (`{"type":6}\x1e`) configured by `SignalRHubDoCore`,
//!   plus zero-allocation MessagePack `[0x02, 0x91, 0x06]` ping fast-path.
//! - Mixed JSON + MessagePack clients broadcasting seamlessly via `SerializedHubMessage`.

#![allow(clippy::arc_with_non_send_sync)]

use std::{collections::BTreeMap, sync::Arc};

use dxn_signalr_cloudflare::{
    build_immutable_tags,
    edge::worker_bridge::handle_worker_request,
    is_internal_dispatch_path,
    platform::worker_impl::{WorkerDoState, WorkerWebSocket},
    CloudflareHubOptions, ConnectionTokenSigner, CorsConfig, DoState, DoWebSocket,
    EdgeWorkerRouter, HubControlCommand, SignalRHubDoCore, SingleShardRouter, UpgradeMetadata,
    JSON_PING_PAYLOAD,
};
use dxn_signalr_protocol::BoxFuture;
use dxn_signalr_server::{
    DefaultHubActivator, EncodedArg, Hub, HubBuilder, HubDescriptor, HubMethodContext, RawFrame,
    ServerError, ServiceProvider,
};
use serde::{Deserialize, Serialize};
use worker::*;

const DEFAULT_SIGNING_SECRET: &str = "dxn-signalr-ex-01-local-dev-signing-secret-change-in-prod";
const CHAT_SHARD_NAME: &str = "chat-lobby";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectionInfo {
    connection_id: String,
    shard: String,
    tags: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DoStatus {
    shard: String,
    connection_id: String,
    tags: Vec<String>,
    live_websockets: usize,
    edge_json_ping_auto_response: String,
}

struct DoStateHolder {
    state: Arc<WorkerDoState>,
}

#[derive(Default)]
struct ChatHub;

impl Hub for ChatHub {
    fn on_connected<'a>(
        &'a self,
        ctx: &'a HubMethodContext,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async move {
            ctx.clients
                .caller()
                .send_core(
                    "SystemNotice",
                    &[EncodedArg::from(format!(
                        "Welcome to shard '{CHAT_SHARD_NAME}' (cid={})",
                        ctx.context.connection_id()
                    ))],
                )
                .await?;
            Ok(())
        })
    }
}

fn build_chat_descriptor() -> Arc<HubDescriptor> {
    Arc::new(
        HubBuilder::new("ChatHub")
            .method("Echo", |_ctx, args, _| {
                Box::pin(async move { Ok(args.into_iter().next()) })
            })
            .expect("register Echo")
            .method("WhoAmI", |ctx, _args, _| {
                Box::pin(async move {
                    let cid = ctx.context.connection_id().to_string();
                    let tags = build_immutable_tags(&cid, ctx.context.user_identifier().as_deref())
                        .unwrap_or_else(|_| vec![format!("cid:{cid}")]);
                    let info = ConnectionInfo {
                        connection_id: cid,
                        shard: CHAT_SHARD_NAME.to_string(),
                        tags,
                    };
                    Ok(Some(EncodedArg::from_serialize(&info)?))
                })
            })
            .expect("register WhoAmI")
            .method("DoStatus", |ctx, _args, _| {
                Box::pin(async move {
                    let cid = ctx.context.connection_id().to_string();
                    let tags = build_immutable_tags(&cid, ctx.context.user_identifier().as_deref())
                        .unwrap_or_else(|_| vec![format!("cid:{cid}")]);
                    let live_websockets = ctx
                        .services
                        .get::<DoStateHolder>()
                        .map(|h| h.state.get_websockets().len())
                        .unwrap_or(0);
                    let status = DoStatus {
                        shard: CHAT_SHARD_NAME.to_string(),
                        connection_id: cid,
                        tags,
                        live_websockets,
                        edge_json_ping_auto_response: JSON_PING_PAYLOAD.to_string(),
                    };
                    Ok(Some(EncodedArg::from_serialize(&status)?))
                })
            })
            .expect("register DoStatus")
            .method("SendMessage", |ctx, args, _| {
                Box::pin(async move {
                    let user: String = args[0].decode()?;
                    let text: String = args[1].decode()?;
                    let sender_cid = ctx.context.connection_id().to_string();
                    ctx.clients
                        .all()
                        .send_core(
                            "ReceiveMessage",
                            &[
                                EncodedArg::from(user),
                                EncodedArg::from(text),
                                EncodedArg::from(sender_cid),
                            ],
                        )
                        .await?;
                    Ok(None)
                })
            })
            .expect("register SendMessage")
            .build(),
    )
}

fn signing_secret(env: &Env) -> Vec<u8> {
    env.secret("SIGNALR_TOKEN_SECRET")
        .or_else(|_| env.var("SIGNALR_TOKEN_SECRET"))
        .map(|s| s.to_string().into_bytes())
        .unwrap_or_else(|_| DEFAULT_SIGNING_SECRET.as_bytes().to_vec())
}

#[event(fetch)]
pub async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let path = req.url()?.path().to_string();

    if is_internal_dispatch_path(&path) {
        return Response::error("Forbidden", 403);
    }

    if req.method() == Method::Get && (path == "/" || path == "/api/info") {
        return Response::from_json(&serde_json::json!({
            "example": "01-single-do-chat",
            "status": "ready",
            "shard": CHAT_SHARD_NAME,
            "hub": "/hubs/chat",
            "health": "/health"
        }));
    }

    if req.method() == Method::Get && path == "/health" {
        return Response::ok("ok");
    }

    if !path.starts_with("/hubs/chat") {
        return Response::error("Not Found", 404);
    }

    let signer = ConnectionTokenSigner::new(signing_secret(&env)).map_err(worker::Error::from)?;
    let router = EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new(CHAT_SHARD_NAME)))
        .with_cors(CorsConfig::default());

    handle_worker_request(&router, req, &env, "SIGNALR_HUB")
        .await
        .map_err(worker::Error::from)
}

#[durable_object]
pub struct SignalRHubDO {
    worker_state: Arc<WorkerDoState>,
    core: SignalRHubDoCore<ChatHub>,
}

impl DurableObject for SignalRHubDO {
    fn new(state: State, _env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let services = Arc::new(ServiceProvider::new());
        services.register(DoStateHolder {
            state: worker_state.clone(),
        });
        let core = SignalRHubDoCore::new(
            worker_state.clone(),
            build_chat_descriptor(),
            Arc::new(DefaultHubActivator::<ChatHub>::default()),
            services,
            CloudflareHubOptions::default(),
        )
        .expect("initialize SignalRHubDoCore");

        Self { worker_state, core }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let url = req.url()?;
        if req.method() == Method::Post && url.path() == "/__dispatch" {
            let cmd: HubControlCommand = req.json().await?;
            let resp = self
                .core
                .handle_internal_dispatch(cmd)
                .await
                .map_err(worker::Error::from)?;
            return Response::from_json(&resp);
        }

        let mut headers_map = BTreeMap::new();
        for (k, v) in req.headers().entries() {
            headers_map.insert(k.to_ascii_lowercase(), v);
        }
        let mut query_map = BTreeMap::new();
        for (k, v) in url.query_pairs() {
            query_map.insert(k.into_owned(), v.into_owned());
        }
        let meta =
            UpgradeMetadata::from_headers(&headers_map, query_map).map_err(worker::Error::from)?;

        let pair = WebSocketPair::new()?;
        let tags = build_immutable_tags(&meta.connection_id, meta.user_id.as_deref())
            .map_err(worker::Error::from)?;
        let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();
        let accepted_ws = self
            .worker_state
            .accept_worker_websocket(pair.server, &meta.connection_id, &tag_refs)
            .map_err(worker::Error::from)?;
        self.core
            .initialize_accepted_websocket(accepted_ws, meta)
            .await
            .map_err(worker::Error::from)?;

        Response::from_websocket(pair.client)
    }

    async fn websocket_message(
        &self,
        ws: WebSocket,
        message: WebSocketIncomingMessage,
    ) -> Result<()> {
        let wrapped: Arc<dyn DoWebSocket> =
            Arc::new(WorkerWebSocket::from_state(self.worker_state.inner(), ws));
        let frame = match message {
            WebSocketIncomingMessage::String(s) => RawFrame::Text(s),
            WebSocketIncomingMessage::Binary(b) => RawFrame::Binary(b),
        };
        self.core
            .websocket_message(wrapped, frame)
            .await
            .map_err(worker::Error::from)
    }

    async fn websocket_close(
        &self,
        ws: WebSocket,
        code: usize,
        reason: String,
        was_clean: bool,
    ) -> Result<()> {
        let wrapped: Arc<dyn DoWebSocket> =
            Arc::new(WorkerWebSocket::from_state(self.worker_state.inner(), ws));
        self.core
            .websocket_close(wrapped, code as u16, &reason, was_clean)
            .await
            .map_err(worker::Error::from)
    }

    async fn websocket_error(&self, ws: WebSocket, error: Error) -> Result<()> {
        let wrapped: Arc<dyn DoWebSocket> =
            Arc::new(WorkerWebSocket::from_state(self.worker_state.inner(), ws));
        self.core
            .websocket_error(wrapped, &error.to_string())
            .await
            .map_err(worker::Error::from)
    }

    async fn alarm(&self) -> Result<Response> {
        self.core.alarm().await.map_err(worker::Error::from)?;
        Response::ok("ok")
    }
}
