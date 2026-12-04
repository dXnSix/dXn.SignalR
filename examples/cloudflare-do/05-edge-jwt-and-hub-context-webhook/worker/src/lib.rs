//! Example 05: Edge HS256 JWT Authentication & External `CloudflareHubContext` Webhook Push.
//!
//! Demonstrates:
//! - Stateless Edge Worker HS256 JWT verification (`JwtHs256Validator`) before waking any DO.
//! - Automatic `X-SignalR-*` header stripping preventing client identity spoofing.
//! - HMAC-SHA256–signed `connectionToken` on `/negotiate` (0 DO wake!).
//! - Public blocking of internal `/__dispatch` (`403 Forbidden`).
//! - External `POST /webhooks/order-event` pushing real-time SignalR alerts via
//!   `CloudflareHubContext::for_partition` to specific authenticated users or merchant groups.

#![allow(clippy::arc_with_non_send_sync)]

use std::{collections::BTreeMap, sync::Arc};

use dxn_signalr_cloudflare::{
    build_immutable_tags,
    edge::worker_bridge::handle_worker_request,
    is_internal_dispatch_path,
    platform::worker_impl::{WorkerDoState, WorkerWebSocket},
    CloudflareHubContext, CloudflareHubOptions, ConnectionTokenSigner, CorsConfig, DoWebSocket,
    EdgeWorkerRouter, HubControlCommand, JwtHs256Validator, SignalRHubDoCore, SingleShardRouter,
    UpgradeMetadata,
};
use dxn_signalr_server::{
    DefaultHubActivator, DynamicHub, EncodedArg, HubBuilder, HubDescriptor, HubLifetimeManager,
    RawFrame, ServiceProvider,
};
use serde::{Deserialize, Serialize};
use worker::*;

const DEFAULT_TOKEN_SECRET: &str = "dxn-signalr-ex-05-token-signing-secret-change-in-prod";
const DEFAULT_JWT_SECRET: &str = "dxn-signalr-ex-05-jwt-hs256-secret-change-in-prod";
const DEFAULT_WEBHOOK_KEY: &str = "dxn-signalr-ex-05-webhook-key-change-in-prod";
const ORDERS_SHARD: &str = "orders-main";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuthProfile {
    connection_id: String,
    user_id: Option<String>,
    auth_type: Option<String>,
    role: Option<String>,
    auth_source: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderWebhookEvent {
    order_id: String,
    customer_id: String,
    merchant: String,
    status: String,
}

fn build_orders_descriptor() -> Arc<HubDescriptor> {
    Arc::new(
        HubBuilder::new("OrdersHub")
            .method("WhoAmI", |ctx, _args, _| {
                Box::pin(async move {
                    let principal = ctx.context.user();
                    let auth_type = principal
                        .identities
                        .first()
                        .and_then(|i| i.authentication_type.clone());
                    let role = principal.find_first("role").map(|c| c.value.clone());
                    let auth_source = principal.find_first("auth_source").map(|c| c.value.clone());
                    let profile = AuthProfile {
                        connection_id: ctx.context.connection_id().to_string(),
                        user_id: ctx.context.user_identifier(),
                        auth_type,
                        role,
                        auth_source,
                    };
                    Ok(Some(EncodedArg::from_serialize(&profile)?))
                })
            })
            .expect("register WhoAmI")
            .method("SubscribeMerchant", |ctx, args, _| {
                Box::pin(async move {
                    let merchant: String = args[0].decode()?;
                    let group = format!("merchant:{merchant}");
                    ctx.groups
                        .add_to_group(ctx.context.connection_id(), &group)
                        .await?;
                    Ok(Some(EncodedArg::from(group)))
                })
            })
            .expect("register SubscribeMerchant")
            .build(),
    )
}

fn env_secret_or_default(env: &Env, name: &str, fallback: &str) -> Vec<u8> {
    env.secret(name)
        .or_else(|_| env.var(name))
        .map(|s| s.to_string().into_bytes())
        .unwrap_or_else(|_| fallback.as_bytes().to_vec())
}

#[event(fetch)]
pub async fn fetch(mut req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let path = req.url()?.path().to_string();

    // 1. Strictly block public access to internal DO `/__dispatch` and `/__coordinator`.
    if is_internal_dispatch_path(&path) {
        return Response::error("Forbidden: internal dispatch endpoint", 403);
    }

    if req.method() == Method::Get && (path == "/" || path == "/api/info") {
        return Response::from_json(&serde_json::json!({
            "example": "05-edge-jwt-and-hub-context-webhook",
            "status": "ready",
            "hub": "/hubs/orders",
            "webhook": "/webhooks/order-event",
            "health": "/health"
        }));
    }

    // 2. Health endpoint for Aspire and uptime probes.
    if req.method() == Method::Get && path == "/health" {
        return Response::ok("ok");
    }

    // 3. External webhook endpoint pushing real-time order events via `CloudflareHubContext`.
    if req.method() == Method::Post && path == "/webhooks/order-event" {
        let expected_key = String::from_utf8_lossy(&env_secret_or_default(
            &env,
            "WEBHOOK_API_KEY",
            DEFAULT_WEBHOOK_KEY,
        ))
        .into_owned();
        let supplied = req.headers().get("x-webhook-key")?.unwrap_or_default();
        if supplied != expected_key {
            return Response::error("Unauthorized webhook caller", 401);
        }

        let event: OrderWebhookEvent = req.json().await?;
        let hub_ctx = CloudflareHubContext::for_partition(&env, "SIGNALR_HUB", ORDERS_SHARD);

        // Push directly to the authenticated customer (`uid:<customer_id>`).
        hub_ctx
            .send_user(
                &event.customer_id,
                "OrderStatusChanged",
                &[
                    EncodedArg::from(event.order_id.clone()),
                    EncodedArg::from(event.status.clone()),
                ],
            )
            .await
            .map_err(|e| worker::Error::RustError(e.to_string()))?;

        // Also notify any dashboard subscribed to the merchant's SQLite group.
        let merchant_group = format!("merchant:{}", event.merchant);
        hub_ctx
            .send_group(
                &merchant_group,
                "MerchantOrderAlert",
                &[
                    EncodedArg::from(event.order_id),
                    EncodedArg::from(event.customer_id),
                    EncodedArg::from(event.status),
                ],
            )
            .await
            .map_err(|e| worker::Error::RustError(e.to_string()))?;

        return Response::ok("dispatched");
    }

    if !path.starts_with("/hubs/orders") {
        return Response::error("Not Found", 404);
    }

    // 4. Stateless Edge Worker HS256 JWT validation + HMAC-signed `connectionToken` (0 DO wake!).
    let token_secret = env_secret_or_default(&env, "SIGNALR_TOKEN_SECRET", DEFAULT_TOKEN_SECRET);
    let jwt_secret = env_secret_or_default(&env, "JWT_HS256_SECRET", DEFAULT_JWT_SECRET);

    let signer = ConnectionTokenSigner::new(token_secret).map_err(worker::Error::from)?;
    let jwt_validator = Arc::new(JwtHs256Validator::new(jwt_secret, true));
    let router = EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new(ORDERS_SHARD)))
        .with_auth(jwt_validator, true)
        .with_cors(CorsConfig::default());

    handle_worker_request(&router, req, &env, "SIGNALR_HUB")
        .await
        .map_err(worker::Error::from)
}

#[durable_object]
pub struct OrdersHubDO {
    worker_state: Arc<WorkerDoState>,
    core: SignalRHubDoCore<DynamicHub>,
}

impl DurableObject for OrdersHubDO {
    fn new(state: State, _env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let core = SignalRHubDoCore::new(
            worker_state.clone(),
            build_orders_descriptor(),
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            Arc::new(ServiceProvider::new()),
            CloudflareHubOptions::default(),
        )
        .expect("initialize OrdersHubDO core");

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
