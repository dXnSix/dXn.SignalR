//! Example 04: Global Multi-Shard SignalR with `StickyPoolShardRouter` & `SignalRCoordinatorDO`.
//!
//! Demonstrates:
//! - `StickyPoolShardRouter` distributing clients across a 3-shard DO pool (`pool-0`..`pool-2`)
//!   with HMAC-signed `connectionToken` stickiness.
//! - `SignalRCoordinatorDO` SQLite shard directory (`coord_shards`, `coord_connections`,
//!   `coord_group_shards`, `coord_user_shards`).
//! - `MultiShardCloudflareLifetimeManager` fanning out `All`, `Group`, and `User` sends across
//!   shards in parallel.
//! - Cross-shard `InvokeAsync` client results (`ctx.clients.client(target_cid).invoke_core(...)`)
//!   forwarding `WireCompletionOutcome` across Durable Objects.
//! - External `CloudflareHubContext::global_from_env` broadcasting from `POST /admin/announce`.

#![allow(clippy::arc_with_non_send_sync)]

use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
};

use dxn_signalr_cloudflare::{
    build_immutable_tags,
    edge::worker_bridge::handle_worker_request,
    extract_bearer_or_query_token, is_internal_dispatch_path,
    platform::worker_impl::{WorkerDoState, WorkerShardClient, WorkerWebSocket},
    AuthOutcome, CloudflareHubContext, CloudflareHubOptions, ConnectionTokenSigner,
    CoordinatorCommand, CorsConfig, DoWebSocket, EdgeAuthValidator, EdgeHttpRequest,
    EdgeWorkerRouter, HubControlCommand, SignalRCoordinatorCore, SignalRHubDoCore,
    StickyPoolShardRouter, UpgradeMetadata, HEADER_SHARD_ID,
};
use dxn_signalr_server::{
    DefaultHubActivator, DynamicHub, EncodedArg, HubBuilder, HubDescriptor, HubLifetimeManager,
    RawFrame, ServerError, ServiceProvider,
};
use serde::{Deserialize, Serialize};
use worker::*;

const DEFAULT_SIGNING_SECRET: &str = "dxn-signalr-ex-04-local-dev-signing-secret-change-in-prod";
const SHARD_POOL_SIZE: usize = 3;

static STICKY_ROUTER: OnceLock<Arc<StickyPoolShardRouter>> = OnceLock::new();

fn sticky_pool_router() -> Arc<StickyPoolShardRouter> {
    STICKY_ROUTER
        .get_or_init(|| Arc::new(StickyPoolShardRouter::new("pool", SHARD_POOL_SIZE)))
        .clone()
}

/// Simple identity extractor for the multi-shard demo: accepts `Authorization: Bearer user:<id>`
/// or `?access_token=user:<id>` so every connection gets an immutable `uid:<id>` tag.
struct DemoUserValidator;

impl EdgeAuthValidator for DemoUserValidator {
    fn authenticate(&self, req: &EdgeHttpRequest, _now_ms: i64) -> AuthOutcome {
        if let Some((token, _source)) = extract_bearer_or_query_token(req) {
            if let Some(uid) = token.strip_prefix("user:") {
                if !uid.is_empty() {
                    return AuthOutcome::Authenticated {
                        user_id: uid.to_string(),
                        auth_type: "Bearer".to_string(),
                        claims: vec![("sub".to_string(), uid.to_string())],
                    };
                }
            }
        }
        AuthOutcome::Anonymous
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShardIdentity {
    connection_id: String,
    user_id: Option<String>,
    shard_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AnnounceRequest {
    title: String,
    body: String,
}

fn build_global_hub_descriptor() -> Arc<HubDescriptor> {
    Arc::new(
        HubBuilder::new("GlobalHub")
            .method("ShardIdentity", |ctx, _args, _| {
                Box::pin(async move {
                    let shard_id = ctx
                        .context
                        .get_http_context()
                        .and_then(|h| h.headers.get(HEADER_SHARD_ID).cloned())
                        .unwrap_or_else(|| "unknown".to_string());
                    let info = ShardIdentity {
                        connection_id: ctx.context.connection_id().to_string(),
                        user_id: ctx.context.user_identifier(),
                        shard_id,
                    };
                    Ok(Some(EncodedArg::from_serialize(&info)?))
                })
            })
            .expect("register ShardIdentity")
            .method("JoinGlobalGroup", |ctx, args, _| {
                Box::pin(async move {
                    let group: String = args[0].decode()?;
                    ctx.groups
                        .add_to_group(ctx.context.connection_id(), &group)
                        .await?;
                    Ok(None)
                })
            })
            .expect("register JoinGlobalGroup")
            .method("BroadcastGlobal", |ctx, args, _| {
                Box::pin(async move {
                    let message: String = args[0].decode()?;
                    let sender = ctx
                        .context
                        .user_identifier()
                        .unwrap_or_else(|| ctx.context.connection_id().to_string());
                    ctx.clients
                        .all()
                        .send_core(
                            "GlobalBroadcast",
                            &[EncodedArg::from(sender), EncodedArg::from(message)],
                        )
                        .await?;
                    Ok(None)
                })
            })
            .expect("register BroadcastGlobal")
            .method("SendGlobalGroup", |ctx, args, _| {
                Box::pin(async move {
                    let group: String = args[0].decode()?;
                    let message: String = args[1].decode()?;
                    ctx.clients
                        .group(group.clone())
                        .send_core(
                            "GroupBroadcast",
                            &[EncodedArg::from(group), EncodedArg::from(message)],
                        )
                        .await?;
                    Ok(None)
                })
            })
            .expect("register SendGlobalGroup")
            .method("SendUserDirect", |ctx, args, _| {
                Box::pin(async move {
                    let target_user: String = args[0].decode()?;
                    let message: String = args[1].decode()?;
                    ctx.clients
                        .user(target_user)
                        .send_core("UserDirect", &[EncodedArg::from(message)])
                        .await?;
                    Ok(None)
                })
            })
            .expect("register SendUserDirect")
            .method("AskPeerClient", |ctx, args, _| {
                Box::pin(async move {
                    let target_conn_id: String = args[0].decode()?;
                    let question: String = args[1].decode()?;
                    let payload = ctx
                        .clients
                        .client(target_conn_id)
                        .invoke_core("ApproveQuestion", &[EncodedArg::from(question)])
                        .await?;
                    let answer: String = payload
                        .decode()
                        .map_err(|e| ServerError::InvalidArguments(e.to_string()))?;
                    Ok(Some(EncodedArg::from(answer)))
                })
            })
            .expect("register AskPeerClient")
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
pub async fn fetch(mut req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let path = req.url()?.path().to_string();

    if is_internal_dispatch_path(&path) {
        return Response::error("Forbidden", 403);
    }

    if req.method() == Method::Get && path == "/" {
        return Response::from_json(&serde_json::json!({
            "example": "04-multi-shard-coordinator-fanout",
            "status": "ready",
            "hub": "/hubs/global",
            "announce": "/admin/announce",
            "health": "/health"
        }));
    }

    if req.method() == Method::Get && path == "/health" {
        return Response::ok("ok");
    }

    // External `CloudflareHubContext` global fan-out via `SignalRCoordinatorDO`.
    if req.method() == Method::Post && path == "/admin/announce" {
        let payload: AnnounceRequest = req.json().await?;
        let hub_ctx =
            CloudflareHubContext::global_from_env(&env, "SIGNALR_HUB", "SIGNALR_COORDINATOR");
        hub_ctx
            .send_all(
                "SystemAnnouncement",
                &[
                    EncodedArg::from(payload.title),
                    EncodedArg::from(payload.body),
                ],
            )
            .await
            .map_err(|e| worker::Error::RustError(e.to_string()))?;
        return Response::ok("announced");
    }

    if !path.starts_with("/hubs/global") {
        return Response::error("Not Found", 404);
    }

    let signer = ConnectionTokenSigner::new(signing_secret(&env)).map_err(worker::Error::from)?;
    let router = EdgeWorkerRouter::new(signer, sticky_pool_router())
        .with_auth(Arc::new(DemoUserValidator), false)
        .with_cors(CorsConfig::default());

    handle_worker_request(&router, req, &env, "SIGNALR_HUB")
        .await
        .map_err(worker::Error::from)
}

#[durable_object]
pub struct SignalRHubDO {
    worker_state: Arc<WorkerDoState>,
    core: SignalRHubDoCore<DynamicHub>,
}

impl DurableObject for SignalRHubDO {
    fn new(state: State, env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let shard_client = Arc::new(WorkerShardClient::new(
            env,
            "SIGNALR_HUB",
            Some("SIGNALR_COORDINATOR".to_string()),
        ));

        let core = SignalRHubDoCore::with_multi_shard(
            worker_state.clone(),
            build_global_hub_descriptor(),
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(ServiceProvider::new()),
            CloudflareHubOptions::default(),
            shard_client,
        )
        .expect("initialize multi-shard SignalRHubDoCore");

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

#[durable_object]
pub struct SignalRCoordinatorDO {
    core: SignalRCoordinatorCore,
}

impl DurableObject for SignalRCoordinatorDO {
    fn new(state: State, env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let shard_client = Arc::new(WorkerShardClient::new(
            env,
            "SIGNALR_HUB",
            Some("SIGNALR_COORDINATOR".to_string()),
        ));
        let core = SignalRCoordinatorCore::new(worker_state, Some(shard_client))
            .expect("initialize SignalRCoordinatorCore");
        Self { core }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let cmd: CoordinatorCommand = req.json().await?;
        let resp = self
            .core
            .handle_command(cmd)
            .await
            .map_err(worker::Error::from)?;
        Response::from_json(&resp)
    }
}
