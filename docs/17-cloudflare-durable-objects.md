# Cloudflare Workers and Durable Objects

`dxn-signalr-cloudflare` hosts ASP.NET Core SignalR hubs on Cloudflare Workers and SQLite-backed
Durable Objects using the WebSocket Hibernation API. It builds on the runtime-agnostic
`dxn-signalr-protocol` and `dxn-signalr-server` crates so the exact same `#[hub]` / `HubBuilder`
definitions run on native Tokio and on the Cloudflare edge.

## Installation

Pin a release tag from the [Releases page](https://github.com/dXnSix/dXn.SignalR/releases):

```toml
[lib]
crate-type = ["cdylib"]

[dependencies]
dxn-signalr-server = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["macros", "messagepack"] }
dxn-signalr-cloudflare = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["messagepack"] }
worker = "0.9"
```

Browser `wasm32` (`dxn-signalr-client` with `gloo`/`web-sys`) and Cloudflare Workers `wasm32`
(`dxn-signalr-cloudflare` with `worker`) are completely isolated crates and never share runtime
dependencies.

## Architecture and Hibernation

Durable Objects hibernate between WebSocket frames when no open HTTP streams keep them pinned in
memory:

1. **WebSockets-only by default:** `/negotiate` advertises only
   `availableTransports: [{ transport: "WebSockets", transferFormats: ["Text", "Binary"] }]`.
   Open Server-Sent Events streams and long-lived Long Polling fetches prevent Durable Object
   hibernation and incur continuous GB-s duration billing.
2. **Hibernatable WebSockets:** Connections are accepted with
   `state.accept_websocket_with_tags(&ws, &tags)` using immutable `cid:<connection_id>` and
   `uid:<user_id>` tags for O(1) `Client(...)` and `User(...)` lookups after wake-up.
3. **Compact attachments + SQLite spill:** `ConnectionSnapshot` is serialized into
   `ws.serialize_attachment(...)` (kept under Cloudflare's 16 KiB attachment cap). When
   `HubCallerContext::items` grows past the threshold, overflow entries spill automatically into
   the DO's SQLite table `signalr_connection_items`.
4. **Dynamic groups in SQLite:** Group memberships live in the DO SQLite table `signalr_groups`
   (`(group_name, connection_id)`), surviving hibernation and eviction without recreating sockets.
5. **Multiplexed DO Alarm:** Handshake timeouts, client inactivity timeouts, and client-result
   deadlines are scheduled in the SQLite table `signalr_timers` and driven by the Durable Object's
   single `alarm()` handler.
6. **Zero-wake Ping handling:**
   - **JSON:** `state.set_websocket_auto_response(WebSocketRequestResponsePair::new("{\"type\":6}\u{1e}", "{\"type\":6}\u{1e}"))`
     answers SignalR JSON pings at the edge with zero DO wakeups and zero GB-s cost.
   - **MessagePack:** Binary ping `[0x02, 0x91, 0x06]` is answered on a zero-allocation fast path
     inside `websocket_message`.

## `wrangler.toml` configuration

Declare SQLite migrations for both the hub shard DO and (for global multi-shard fan-out) the
coordinator DO:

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

## Edge routing and sharding

`dxn-signalr-cloudflare` supports three deployment topologies with one API:

- **Single-shard hub:** Route `/hub` and `/hub/negotiate` to a single named DO shard (suitable for
  small/medium hubs).
- **Room / tenant-sharded hub:** Route `/hubs/sharded/{shard}` and
  `/hubs/sharded/{shard}/negotiate` to `SIGNALR_HUB.id_from_name(shard)` so each room or tenant
  scales horizontally in its own isolated DO.
- **Global multi-shard fan-out:** Use `CloudflareHubContext` together with
  `SignalRCoordinatorDO` to broadcast across all active shards (`All`, `Group`, `User`,
  `AllExcept`, `GroupExcept`, `Clients`). The internal DO dispatch route
  (`https://signalr.internal/__dispatch`) is strictly internal — the public Edge Worker router
  rejects external `/__dispatch` requests with `403`/`404`.

```rust,ignore
use dxn_signalr_cloudflare::{
    CloudflareEdgeRouter, CloudflareHubContext, CloudflareHubOptions,
};

// Edge Worker entrypoint routing `/test` and `/hubs/sharded/{shard}` into Durable Objects,
// while rejecting any external request to `/__dispatch`.
#[worker::event(fetch)]
async fn fetch(
    req: worker::Request,
    env: worker::Env,
    _ctx: worker::Context,
) -> worker::Result<worker::Response> {
    let router = CloudflareEdgeRouter::new(CloudflareHubOptions::default())
        .map_hub("/test", "SIGNALR_HUB", "default")
        .map_sharded_hub("/hubs/sharded", "SIGNALR_HUB");
    router.handle(req, env).await
}
```

## Building and testing locally

Build the Worker WASM bundle with `worker-build` (which Aspire also auto-provisions under
`artifacts-temp/tools/worker-build/<version>`):

```bash
worker-build --release
```

Run the full Aspire bidirectional E2E suite (official `.NET` `Microsoft.AspNetCore.SignalR.Client`,
`@microsoft/signalr` JS client, and `dxn-signalr-client` against `wrangler dev`):

```bash
DXN_SIGNALR_E2E_SERVERS=cloudflare dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
```

Run the `workerd` hibernation, auto-response ping, and `runDurableObjectAlarm` tests via Vitest:

```bash
pnpm --dir tools-node run test:workerd
```
