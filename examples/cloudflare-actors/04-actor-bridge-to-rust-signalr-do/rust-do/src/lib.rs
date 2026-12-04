//! Rust `dxn-signalr-cloudflare` (`SignalRHubDO`) Worker paired with the TypeScript
//! `@cloudflare/actors` `OrderWorkflowActor`.
//!
//! - Public `/__dispatch` and `/__coordinator` are strictly blocked (`403 Forbidden`).
//! - Public SignalR clients connect over `/hubs/events` using either JSON or MessagePack.
//! - The `@cloudflare/actors` Worker pushes `HubControlCommand` messages through the
//!   token-authenticated `/internal/bridge/dispatch` endpoint (or via a Cloudflare Service / DO
//!   binding in production), which forwards directly to `SignalRHubDO`'s internal `/__dispatch`.

#![allow(clippy::arc_with_non_send_sync)]

use std::{collections::BTreeMap, sync::Arc};

use dxn_signalr_cloudflare::{
    build_immutable_tags,
    edge::worker_bridge::{from_worker_request, handle_worker_request, to_worker_response},
    is_internal_dispatch_path,
    platform::worker_impl::{WorkerDoState, WorkerWebSocket},
    CloudflareHubOptions, ConnectionTokenSigner, CorsConfig, DoWebSocket, EdgeHttpResponse,
    EdgeWorkerRouter, HubControlCommand, SignalRHubDoCore, SingleShardRouter, UpgradeMetadata,
    INTERNAL_DISPATCH_URL,
};
use dxn_signalr_server::{DynamicHub, EncodedArg, HubBuilder, RawFrame};
use serde::Deserialize;
use worker::*;

const SIGNING_SECRET: &[u8] = b"dxn-signalr-example-04-hybrid-bridge-signing-secret";
const DEFAULT_SHARD: &str = "events-default";

#[derive(Deserialize)]
struct BridgeDispatchEnvelope {
    shard: Option<String>,
    command: HubControlCommand,
}

#[event(fetch)]
pub async fn fetch(mut req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let url = req.url()?;
    let path = url.path().to_string();

    // 1. Strictly reject public access to internal Durable Object control paths.
    //    Apply CORS headers so browser probes (e.g. the Order Console UI) receive a readable 403.
    if is_internal_dispatch_path(&path) {
        let edge_req = from_worker_request(&req).map_err(worker::Error::from)?;
        let mut resp = if req.method() == Method::Options {
            EdgeHttpResponse::empty(204)
        } else {
            EdgeHttpResponse::text(403, "Forbidden: internal Durable Object control path")
        };
        CorsConfig::default().apply(&edge_req, &mut resp);
        return to_worker_response(resp).map_err(worker::Error::from);
    }

    if req.method() == Method::Get && path == "/" {
        return Response::from_json(&serde_json::json!({
            "example": "04-actor-bridge-to-rust-signalr-do",
            "role": "rust-signalr-do",
            "status": "ready",
            "hub": "/hubs/events",
            "health": "/health"
        }));
    }

    // 2. Health endpoint for Aspire readiness checks.
    if req.method() == Method::Get && path == "/health" {
        return Response::ok("ok");
    }

    // 3. Authenticated internal bridge called by the TypeScript `@cloudflare/actors` Worker.
    if req.method() == Method::Post && path == "/internal/bridge/dispatch" {
        if let Ok(expected) = env.var("BRIDGE_TOKEN") {
            let expected_str = expected.to_string();
            let provided = req.headers().get("x-bridge-token")?.unwrap_or_default();
            if !expected_str.is_empty() && provided != expected_str {
                return Response::error("Unauthorized bridge caller", 401);
            }
        }

        let envelope: BridgeDispatchEnvelope = req.json().await?;
        let shard = envelope
            .shard
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_SHARD.to_string());

        let ns = env.durable_object("SIGNALR_HUB")?;
        let stub = ns.id_from_name(&shard)?.get_stub()?;
        let body = serde_json::to_string(&envelope.command)
            .map_err(|err| worker::Error::RustError(err.to_string()))?;

        let headers = Headers::new();
        headers.set("content-type", "application/json")?;
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(headers)
            .with_body(Some(body.into()));
        let internal_req = Request::new_with_init(INTERNAL_DISPATCH_URL, &init)?;
        return stub.fetch_with_request(internal_req).await;
    }

    // 4. Stateless Edge Worker routing for JSON & MessagePack SignalR clients at `/hubs/events`.
    if path.starts_with("/hubs/events") {
        let signer =
            ConnectionTokenSigner::new(SIGNING_SECRET.to_vec()).map_err(worker::Error::from)?;
        let router = EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new(DEFAULT_SHARD)))
            .with_cors(CorsConfig::default());
        return handle_worker_request(&router, req, &env, "SIGNALR_HUB")
            .await
            .map_err(worker::Error::from);
    }

    let edge_req = from_worker_request(&req).map_err(worker::Error::from)?;
    let mut resp = EdgeHttpResponse::text(404, "Not Found");
    CorsConfig::default().apply(&edge_req, &mut resp);
    to_worker_response(resp).map_err(worker::Error::from)
}

#[durable_object]
pub struct SignalRHubDO {
    worker_state: Arc<WorkerDoState>,
    core: SignalRHubDoCore<DynamicHub>,
}

impl DurableObject for SignalRHubDO {
    fn new(state: State, _env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let descriptor = Arc::new(
            HubBuilder::new("EventsHub")
                .method("PingHub", |_ctx, _args, _| {
                    Box::pin(async move { Ok(Some(EncodedArg::from("pong-from-rust-signalr-do"))) })
                })
                .expect("PingHub method")
                .method("JoinTopic", |ctx, args, _| {
                    Box::pin(async move {
                        let topic: String = args
                            .first()
                            .map(|arg| arg.decode())
                            .transpose()?
                            .unwrap_or_else(|| "default".to_string());
                        ctx.groups
                            .add_to_group(ctx.context.connection_id(), &topic)
                            .await?;
                        Ok(Some(EncodedArg::from(topic)))
                    })
                })
                .expect("JoinTopic method")
                .build(),
        );

        let core = SignalRHubDoCore::<DynamicHub>::with_default_activator(
            worker_state.clone(),
            descriptor,
            CloudflareHubOptions::default(),
            None,
        )
        .expect("initialize SignalRHubDoCore");

        Self { worker_state, core }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let url = req.url()?;
        let path = url.path();

        if req.method() == Method::Get && path == "/health" {
            return Response::ok("ok");
        }

        if req.method() == Method::Post && path == "/__dispatch" {
            let cmd: HubControlCommand = req.json().await?;
            let resp = self
                .core
                .handle_internal_dispatch(cmd)
                .await
                .map_err(worker::Error::from)?;
            return Response::from_json(&resp);
        }

        let headers_map: BTreeMap<String, String> = req
            .headers()
            .entries()
            .map(|(k, v)| (k.to_ascii_lowercase(), v))
            .collect();
        let query_map: BTreeMap<String, String> = url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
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
