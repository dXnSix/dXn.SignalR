# Example 06: SignalR Client Inside a Cloudflare Durable Object Bridge

A Cloudflare Durable Object (`BridgeHubDO`) acting as an **outbound SignalR client** (using `dxn-signalr-protocol` + `worker::WebSocket::connect`) subscribing to an upstream native Tokio SignalR server (`upstream-server/`), caching received domain events in DO SQLite, and re-broadcasting them to downstream hibernating edge clients.

## Architecture & Hibernation Tradeoff

```text
[Upstream Tokio SignalR Server] <-- outbound WS (does NOT hibernate) -- [BridgeHubDO + SQLite] <-- hibernatable WSs -- [Downstream Edge Clients]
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

Aspire builds and launches `upstream-server` (dynamic `PORT`), builds and launches `wrangler dev --local` with `--var UPSTREAM_SIGNALR_URL:<url>`, and runs the live driver that verifies upstream publish -> DO outbound SignalR client -> DO SQLite cache -> downstream edge SignalR broadcast.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/06-do-signalr-client-bridge/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy --var UPSTREAM_SIGNALR_URL:https://your-upstream-signalr.example.com
```
