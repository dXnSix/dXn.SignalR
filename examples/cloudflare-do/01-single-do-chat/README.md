# Example 01: Single-Shard Cloudflare Durable Object Chat

Minimal production single-shard `SignalRHubDO` powered by `dxn-signalr-cloudflare` and Rust `worker`.

## What this demonstrates

- **Stateless Edge Worker (`EdgeWorkerRouter`)**: handles CORS preflight and `POST /hubs/chat/negotiate` with HMAC-SHA256 signed `connectionToken` without waking any Durable Object, advertising WebSockets only.
- **SQLite-backed `SignalRHubDO`**: declared with `new_sqlite_classes = ["SignalRHubDO"]` and immutable `cid:` / `uid:` WebSocket tags via `build_immutable_tags`.
- **Zero-wake ping handling**: edge JSON ping auto-response (`{"type":6}\x1e`) plus zero-allocation MessagePack `[0x02, 0x91, 0x06]` fast-path.
- **Mixed-protocol fan-out**: JSON and MessagePack `dxn-signalr-client` peers connected to the same Durable Object broadcast to each other seamlessly.

## Run with Aspire

```bash
cd examples/cloudflare-do/01-single-do-chat
aspire run
```

Aspire provisions `worker-build 0.9.0` (if needed), builds the Worker WASM bundle, starts `wrangler dev --local` on a dynamic port, waits for `GET /health`, and runs the companion Rust client demo.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/01-single-do-chat/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
