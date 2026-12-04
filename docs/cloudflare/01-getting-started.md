# Getting started with Cloudflare Durable Objects

This chapter walks through creating a Cloudflare Worker + SQLite Durable Object (`cdylib`) crate
that hosts a `dxn-signalr-server` hub on the Cloudflare edge.

## Installation

All six workspace crates move in lockstep under git tags `vX.Y.Z` (see [Releasing](../releasing.md)).
Pin a release tag from the [Releases page](https://github.com/dXnSix/dXn.SignalR/releases):

```toml
[lib]
crate-type = ["cdylib"]

[dependencies]
dxn-signalr-server = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["macros", "messagepack"] }
dxn-signalr-cloudflare = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["messagepack"] }
worker = "0.9"
```

### Cargo features (`dxn-signalr-cloudflare`)

| Feature | Default | Effect |
|---|---|---|
| `messagepack` | off | Enables MessagePack hub protocol support (including the zero-allocation MessagePack ping fast path and cross-shard raw MessagePack client-result forwarding). |

## `wrangler.toml` configuration

Cloudflare Durable Objects require explicit SQLite class migrations (`new_sqlite_classes`) so
`SignalRHubDO` and (when using multi-shard fan-out) `SignalRCoordinatorDO` get embedded SQLite
storage (`state.storage().sql()`):

```toml
name = "my-signalr-worker"
main = "build/worker/shim.mjs"
compatibility_date = "2026-01-01"

[build]
command = "worker-build --release"

[[durable_objects.bindings]]
name = "SIGNALR_HUB"
class_name = "SignalRHubDO"

[[durable_objects.bindings]]
name = "SIGNALR_COORDINATOR"
class_name = "SignalRCoordinatorDO"

[[migrations]]
tag = "v1"
new_sqlite_classes = ["SignalRHubDO", "SignalRCoordinatorDO"]
```

## Building with `worker-build`

Install `worker-build` and compile the Worker WASM bundle:

```bash
cargo install worker-build
worker-build --release
```

(When running end-to-end tests in this repository, Aspire auto-provisions `worker-build` under
`artifacts-temp/tools/worker-build/<version>`.)

## Edge Worker and `SignalRHubDO` quickstart

A Cloudflare SignalR deployment has two pieces inside the same Worker crate:

1. **Stateless Edge Worker (`EdgeWorkerRouter`):** Handles `OPTIONS` CORS preflight, validates
   authentication, runs `POST <hub>/negotiate` without waking any Durable Object, blocks external
   access to `/__dispatch` and `/__coordinator`, sanitizes client `X-SignalR-*` headers, and
   forwards validated WebSocket upgrades to the target DO shard.
2. **Hibernation-first Durable Object (`SignalRHubDoCore`):** Accepts the WebSocket with immutable
   `cid:`/`uid:` tags, persists `ConnectionSnapshot` attachments, drives `dxn-signalr-server`'s
   Sans-I/O state machine on `websocket_message`, and cleans up SQLite rows on `websocket_close` /
   `websocket_error` / `alarm`.

First, define the stateless Edge Worker router configuration (runs identically on native tests and
on Cloudflare Workers):

```rust
use std::sync::Arc;
use dxn_signalr_cloudflare::{
    ConnectionTokenSigner, CorsConfig, EdgeWorkerRouter, SingleShardRouter,
};

fn build_edge_router(secret: &[u8]) -> Result<EdgeWorkerRouter, dxn_signalr_cloudflare::CloudflareError> {
    let signer = ConnectionTokenSigner::new(secret.to_vec())?;
    Ok(
        EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new("chat-default")))
            .with_cors(CorsConfig::default()),
    )
}
```

Then wire the `worker` crate's `#[event(fetch)]` and `#[durable_object]` entrypoints around
`EdgeWorkerRouter` and `SignalRHubDoCore` (`tests/cloudflare-fixture/src/lib.rs` is a complete,
tested reference):

```rust
use std::{collections::BTreeMap, sync::Arc};
use dxn_signalr_cloudflare::{
    build_immutable_tags,
    edge::worker_bridge::handle_worker_request,
    is_internal_dispatch_path,
    platform::worker_impl::{WorkerDoState, WorkerWebSocket},
    CloudflareHubOptions, ConnectionTokenSigner, CorsConfig, DoWebSocket, EdgeWorkerRouter,
    HubControlCommand, SignalRHubDoCore, SingleShardRouter, UpgradeMetadata,
};
use dxn_signalr_server::{DynamicHub, EncodedArg, HubBuilder, RawFrame};
use worker::*;

#[event(fetch)]
pub async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let path = req.url()?.path().to_string();
    if is_internal_dispatch_path(&path) {
        return Response::error("Forbidden", 403);
    }

    let secret = env.secret("SIGNALR_TOKEN_SECRET")?.to_string();
    let signer = ConnectionTokenSigner::new(secret.into_bytes()).map_err(worker::Error::from)?;
    let router = EdgeWorkerRouter::new(signer, Arc::new(SingleShardRouter::new("default")))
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
    fn new(state: State, _env: Env) -> Self {
        let worker_state = Arc::new(WorkerDoState::new(state));
        let descriptor = Arc::new(
            HubBuilder::new("ChatHub")
                .method("Echo", |_ctx, args, _| {
                    Box::pin(async move { Ok(args.into_iter().next()) })
                })
                .expect("Echo method")
                .build(),
        );
        let core = SignalRHubDoCore::<DynamicHub>::with_default_activator(
            worker_state.clone(),
            descriptor,
            CloudflareHubOptions::default(),
            None,
        )
        .expect("SignalRHubDoCore");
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

        let headers: BTreeMap<String, String> = req
            .headers()
            .entries()
            .map(|(k, v)| (k.to_ascii_lowercase(), v))
            .collect();
        let query: BTreeMap<String, String> = url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        let meta = UpgradeMetadata::from_headers(&headers, query).map_err(worker::Error::from)?;

        let pair = WebSocketPair::new()?;
        let tags = build_immutable_tags(&meta.connection_id, meta.user_id.as_deref())
            .map_err(worker::Error::from)?;
        let tag_refs: Vec<&str> = tags.iter().map(String::as_str).collect();
        let accepted = self
            .worker_state
            .accept_worker_websocket(pair.server, &meta.connection_id, &tag_refs)
            .map_err(worker::Error::from)?;
        self.core
            .initialize_accepted_websocket(accepted, meta)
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
```

## Where to go next

- [Hibernation and storage](02-hibernation-and-storage.md) explains the hibernation architecture,
  immutable tags, attachment spill, SQLite tables, and multiplexed alarms.
- [Sharding and `HubContext`](04-sharding-and-hub-context.md) covers room/tenant sharding and
  multi-shard global fan-out.
