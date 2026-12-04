# Example 01: Single-Shard Cloudflare Durable Object Chat

Minimal production single-shard `SignalRHubDO` powered by `dxn-signalr-cloudflare` and Rust `worker`, paired with a dedicated Rust `dxn-signalr-client` interactive web console (`signalr-client-demo`) on its own Aspire HTTP endpoint.

## What this demonstrates

- **Pure Cloudflare DO Backend (`cf-single-do-chat`)**: stateless `EdgeWorkerRouter` handling CORS preflight, `GET /` JSON metadata, `GET /health`, and WebSockets-only `POST /hubs/chat/negotiate` with HMAC-SHA256 signed `connectionToken` (zero DO wake, zero static asset bundling).
- **SQLite-backed `SignalRHubDO`**: declared with `new_sqlite_classes = ["SignalRHubDO"]` and immutable `cid:` / `uid:` WebSocket tags via `build_immutable_tags`.
- **Zero-wake ping handling**: edge JSON ping auto-response (`{"type":6}\x1e`) plus zero-allocation MessagePack `[0x02, 0x91, 0x06]` fast-path.
- **Mixed-protocol fan-out driven by Rust `dxn-signalr-client`**: switch the primary Rust client live between JSON and MessagePack while chatting with the live Rust `bob-msgpack` peer on the same Durable Object.

## Run with Aspire

```bash
cd examples/cloudflare-do/01-single-do-chat
aspire run
```

Aspire builds and starts the pure Cloudflare DO backend (`cf-single-do-chat`, `GET /` returns JSON info), then builds and launches the interactive Rust client UI (`signalr-client-demo` on its own `http://localhost:<port>` endpoint; pass `--once` to run only the startup verification).

### Try the interactive UI

1. In the Aspire Dashboard, click the **`signalr-client-demo`** HTTP endpoint URL (`GET /`) to open the interactive console powered by Rust `dxn-signalr-client` (while `cf-single-do-chat` stays a pure JSON/SignalR DO backend).
2. Switch between **JSON** and **MessagePack** in the protocol selector and reconnect to verify live cross-protocol fan-out via Rust `dxn-signalr-client`.
3. Send a chat message — the live Rust `bob-msgpack` peer replies in real time over MessagePack and SSE `/events` streams updates to the browser.
4. Click **Send Edge Ping** to measure a raw `{"type":6}\x1e` zero-wake edge auto-response RTT, or invoke **Echo** and **Inspect WhoAmI & DO** to view immutable `cid:` tags and live WebSocket counts.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/01-single-do-chat/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
