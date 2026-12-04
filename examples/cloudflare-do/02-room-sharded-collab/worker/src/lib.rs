//! Example 02: Room/Tenant-Partitioned Collaborative Workspace (`PathPartitionShardRouter`).
//!
//! Demonstrates:
//! - `PathPartitionShardRouter` isolating each room (`/hubs/rooms/{room}`) into its own SQLite DO.
//! - Sub-channels inside a room backed by SQLite `signalr_groups`.
//! - Hibernation-safe `HubCallerContext.Items` stored in <= 16 KiB WebSocket `ConnectionSnapshot`
//!   attachments with automatic, transparent spill into SQLite `signalr_connection_items`.

#![allow(clippy::arc_with_non_send_sync)]

use std::{collections::BTreeMap, sync::Arc};

use dxn_signalr_cloudflare::{
    build_immutable_tags,
    edge::worker_bridge::handle_worker_request,
    is_internal_dispatch_path,
    platform::worker_impl::{WorkerDoState, WorkerWebSocket},
    CloudflareHubOptions, ConnectionTokenSigner, CorsConfig, DoState, DoWebSocket,
    EdgeWorkerRouter, HubControlCommand, PathPartitionShardRouter, SignalRHubDoCore,
    SqliteHubStore, UpgradeMetadata, HEADER_SHARD_ID,
};
use dxn_signalr_server::{
    DefaultHubActivator, DynamicHub, EncodedArg, HubBuilder, HubDescriptor, RawFrame,
    ServiceProvider,
};
use serde::{Deserialize, Serialize};
use worker::*;

const DEFAULT_SIGNING_SECRET: &str = "dxn-signalr-ex-02-local-dev-signing-secret-change-in-prod";
/// Lowered spill threshold (2 KiB, well under Cloudflare's 16 KiB hard ceiling) so the live demo
/// clearly exercises automatic spill into SQLite `signalr_connection_items`.
const DEMO_ATTACHMENT_SPILL_BYTES: usize = 2_048;

struct RoomStorageInspector {
    store: SqliteHubStore,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StorageInspection {
    room_shard: String,
    connection_id: String,
    joined_channels: Vec<String>,
    spilled_item_keys: Vec<String>,
    in_memory_item_count: usize,
    spill_threshold_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DraftSaved {
    key: String,
    bytes: usize,
}

fn build_collab_descriptor() -> Arc<HubDescriptor> {
    Arc::new(
        HubBuilder::new("RoomCollabHub")
            .method("RoomInfo", |ctx, _args, _| {
                Box::pin(async move {
                    let room = ctx
                        .context
                        .get_http_context()
                        .and_then(|h| h.headers.get(HEADER_SHARD_ID).cloned())
                        .unwrap_or_else(|| "unknown".to_string());
                    Ok(Some(EncodedArg::from(room)))
                })
            })
            .expect("register RoomInfo")
            .method("JoinChannel", |ctx, args, _| {
                Box::pin(async move {
                    let channel: String = args[0].decode()?;
                    ctx.groups
                        .add_to_group(ctx.context.connection_id(), &channel)
                        .await?;
                    Ok(None)
                })
            })
            .expect("register JoinChannel")
            .method("LeaveChannel", |ctx, args, _| {
                Box::pin(async move {
                    let channel: String = args[0].decode()?;
                    ctx.groups
                        .remove_from_group(ctx.context.connection_id(), &channel)
                        .await?;
                    Ok(None)
                })
            })
            .expect("register LeaveChannel")
            .method("PublishToChannel", |ctx, args, _| {
                Box::pin(async move {
                    let channel: String = args[0].decode()?;
                    let author: String = args[1].decode()?;
                    let update: String = args[2].decode()?;
                    ctx.clients
                        .group(channel.clone())
                        .send_core(
                            "ChannelUpdate",
                            &[
                                EncodedArg::from(channel),
                                EncodedArg::from(author),
                                EncodedArg::from(update),
                            ],
                        )
                        .await?;
                    Ok(None)
                })
            })
            .expect("register PublishToChannel")
            .method("SaveDraft", |ctx, args, _| {
                Box::pin(async move {
                    let key: String = args[0].decode()?;
                    let content: String = args[1].decode()?;
                    let bytes = content.len();
                    ctx.context
                        .set_item(key.clone(), serde_json::Value::String(content));
                    let summary = DraftSaved { key, bytes };
                    Ok(Some(EncodedArg::from_serialize(&summary)?))
                })
            })
            .expect("register SaveDraft")
            .method("LoadDraft", |ctx, args, _| {
                Box::pin(async move {
                    let key: String = args[0].decode()?;
                    let text = ctx
                        .context
                        .get_item(&key)
                        .and_then(|v| v.as_str().map(ToString::to_string));
                    Ok(Some(EncodedArg::from_serialize(&text)?))
                })
            })
            .expect("register LoadDraft")
            .method("InspectStorage", |ctx, _args, _| {
                Box::pin(async move {
                    let cid = ctx.context.connection_id().to_string();
                    let room_shard = ctx
                        .context
                        .get_http_context()
                        .and_then(|h| h.headers.get(HEADER_SHARD_ID).cloned())
                        .unwrap_or_else(|| "unknown".to_string());
                    let (joined_channels, spilled_item_keys) =
                        if let Some(insp) = ctx.services.get::<RoomStorageInspector>() {
                            let groups = insp.store.groups_for_connection(&cid).unwrap_or_default();
                            let spilled = insp
                                .store
                                .load_connection_items(&cid)
                                .unwrap_or_default()
                                .into_keys()
                                .collect();
                            (groups, spilled)
                        } else {
                            (Vec::new(), Vec::new())
                        };
                    let in_memory_item_count = ctx.context.items().len();
                    let report = StorageInspection {
                        room_shard,
                        connection_id: cid,
                        joined_channels,
                        spilled_item_keys,
                        in_memory_item_count,
                        spill_threshold_bytes: DEMO_ATTACHMENT_SPILL_BYTES,
                    };
                    Ok(Some(EncodedArg::from_serialize(&report)?))
                })
            })
            .expect("register InspectStorage")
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
            "example": "02-room-sharded-collab",
            "status": "ready",
            "hubPattern": "/hubs/rooms/{room}",
            "spillThresholdBytes": DEMO_ATTACHMENT_SPILL_BYTES,
            "health": "/health"
        }));
    }

    if req.method() == Method::Get && path == "/health" {
        return Response::ok("ok");
    }

    if !path.starts_with("/hubs/rooms/") {
        return Response::error("Not Found", 404);
    }

    let signer = ConnectionTokenSigner::new(signing_secret(&env)).map_err(worker::Error::from)?;
    let router = EdgeWorkerRouter::new(
        signer,
        Arc::new(PathPartitionShardRouter::new("/hubs/rooms/", "lobby")),
    )
    .with_cors(CorsConfig::default());

    handle_worker_request(&router, req, &env, "SIGNALR_HUB")
        .await
        .map_err(worker::Error::from)
}

#[durable_object]
pub struct RoomHubDO {
    worker_state: Arc<WorkerDoState>,
    core: SignalRHubDoCore<DynamicHub>,
}

impl DurableObject for RoomHubDO {
    fn new(state: State, _env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let store = SqliteHubStore::new(worker_state.sql()).expect("init SqliteHubStore");

        let services = Arc::new(ServiceProvider::new());
        services.register(RoomStorageInspector { store });

        let options = CloudflareHubOptions {
            attachment_spill_threshold_bytes: DEMO_ATTACHMENT_SPILL_BYTES,
            ..Default::default()
        };

        let core = SignalRHubDoCore::new(
            worker_state.clone(),
            build_collab_descriptor(),
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            services,
            options,
        )
        .expect("initialize RoomHubDO core");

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
