# Example 06: SignalR Client Inside a Cloudflare Durable Object Bridge

A Cloudflare Durable Object (`BridgeHubDO`) acting as an **outbound SignalR client** (using `dxn-signalr-protocol` + `worker::WebSocket::connect`) subscribing to an upstream native Tokio SignalR server (`upstream-server/`), caching received domain events in DO SQLite, and re-broadcasting them to downstream hibernating edge clients — paired with a dedicated Rust `dxn-signalr-client` interactive Bridge Console UI (`signalr-client-demo`) on its own Aspire HTTP endpoint.

## Architecture & Hibernation Tradeoff

```text
[Upstream Tokio SignalR Server] <-- outbound WS (does NOT hibernate) -- [BridgeHubDO + SQLite] <-- hibernatable WSs -- [Downstream Rust dxn-signalr-client UI]
```

> **Important Cloudflare Hibernation Tradeoff:**
> Cloudflare Durable Objects only hibernate incoming WebSockets accepted via `state.accept_web_socket`. While an **outgoing** `worker::WebSocket::connect` stream is open inside a Durable Object, **that DO cannot hibernate** and accrues active duration billing.
>
> Production strategies to control cost:
> 1. **Amortize one bridge DO across many downstream viewers** (fan-out hub pattern: 1 upstream connection feeds hundreds or thousands of edge clients).
> 2. **Cache domain state in DO SQLite (`bridge_events`)** so cold/waking downstream clients can read snapshots even when the upstream socket is closed.
> 3. **Use Alarm-driven reconnects (`MultiplexedAlarmScheduler`)** when the upstream socket closes or disconnects, instead of busy-looping in memory.

## Run with Aspire

```bash
cd examples/cloudflare-do/06-do-signalr-client-bridge
aspire run
```

Aspire builds and launches `upstream-signalr-server` (dynamic `PORT`), launches the pure Cloudflare DO bridge backend `cf-do-signalr-bridge` (`wrangler dev --local`, `GET /` returns JSON info) with `--var UPSTREAM_SIGNALR_URL:<url>`, and launches the interactive Rust `dxn-signalr-client` Bridge Console (`signalr-client-demo` on its own `http://localhost:<port>` endpoint; pass `--once` to exit after startup verification).

### Try the interactive UI

1. In the Aspire Dashboard, click the **`signalr-client-demo`** HTTP endpoint URL (`GET /`) to open the Bridge Console powered by Rust `dxn-signalr-client`.
2. Publish custom quotes into the upstream Tokio SignalR server using **Publish Upstream Quote** (`POST /api/upstream/publish` -> Tokio `MarketFeedHub` -> DO outbound SignalR client -> SQLite `bridge_events` -> downstream `EdgeQuote` received by Rust `dxn-signalr-client`).
3. Inspect the live **`bridge_events`** DO SQLite cache table and watch both your published quotes and periodic upstream ticks stream in real time over SSE `/events`.
4. Click **ConnectUpstream** to retarget the DO's outbound SignalR client subscription to any ticker symbol.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/06-do-signalr-client-bridge/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy --var UPSTREAM_SIGNALR_URL:https://your-upstream-signalr.example.com
```
