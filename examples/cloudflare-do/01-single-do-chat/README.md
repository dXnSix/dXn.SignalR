# Example 01: Single-Shard Cloudflare Durable Object Chat

Minimal production single-shard `SignalRHubDO` powered by `dxn-signalr-cloudflare` and Rust `worker`, with a live interactive web console served from the Worker origin and an always-running Rust `dxn-signalr-client` companion.

## What this demonstrates

- **Stateless Edge Worker (`EdgeWorkerRouter`)**: handles CORS preflight and `POST /hubs/chat/negotiate` with HMAC-SHA256 signed `connectionToken` without waking any Durable Object, advertising WebSockets only.
- **SQLite-backed `SignalRHubDO`**: declared with `new_sqlite_classes = ["SignalRHubDO"]` and immutable `cid:` / `uid:` WebSocket tags via `build_immutable_tags`.
- **Zero-wake ping handling**: edge JSON ping auto-response (`{"type":6}\x1e`) plus zero-allocation MessagePack `[0x02, 0x91, 0x06]` fast-path.
- **Mixed-protocol fan-out**: browser (`@microsoft/signalr` JSON or MessagePack) and Rust (`dxn-signalr-client` JSON + MessagePack) peers connected to the same Durable Object broadcast to each other seamlessly.

## Run with Aspire

```bash
cd examples/cloudflare-do/01-single-do-chat
aspire run
```

Aspire provisions `worker-build 0.9.0` (if needed), builds the Worker WASM bundle, stages `web/` plus local `@microsoft/signalr` and `@microsoft/signalr-protocol-msgpack` bundles into `artifacts-temp/wrangler-assets/01-single-do-chat/`, starts `wrangler dev --local --assets` on a dynamic port, waits for `GET /health`, and launches the always-running Rust `signalr-client-demo` companion (pass `--once` to run only the startup verification).

### Try the interactive UI

1. Open the **`cf-single-do-chat`** endpoint URL from the Aspire Dashboard (`GET /`).
2. Switch between **JSON** and **MessagePack** in the Hub Protocol selector and reconnect to verify cross-protocol fan-out.
3. Send a chat message — the live Rust `bob-msgpack` companion client replies in real time, and periodic Rust heartbeats appear automatically.
4. Click **Send Edge Ping** to send a raw `{"type":6}\x1e` SignalR ping frame and observe Cloudflare's zero-wake edge auto-response RTT, or click **Inspect WhoAmI & DO** to view immutable `cid:` tags and live WebSocket counts.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/01-single-do-chat/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
