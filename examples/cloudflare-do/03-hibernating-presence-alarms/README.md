# Example 03: Hibernating Presence & Multiplexed DO Alarms

Cost-optimized Cloudflare Durable Object hibernation showcase demonstrating zero-wake edge JSON pings, single multiplexed DO alarms (`signalr_timers`), and cold-start orphan SQLite reconciliation, paired with a dedicated Rust `dxn-signalr-client` interactive console (`signalr-client-demo`) on its own Aspire HTTP endpoint.

## What this demonstrates

- **Pure Cloudflare DO Backend (`cf-hibernating-presence`)**: `SignalRHubDoCore` registers `setWebSocketAutoResponse` for `{"type":6}\x1e` so client keep-alives are answered at the edge without waking the DO (0 GB-s idle compute; `GET /` returns JSON metadata).
- **Multiplexed single DO Alarm (`signalr_timers`)**: combines SignalR handshake timeouts, periodic orphan sweeps, and application-level `presence_sweep` idle checks on Cloudflare's single per-DO alarm slot.
- **Cold-start orphan reconciliation**: `SignalRHubDoCore::new` reconciles `signalr_groups`, `signalr_connection_items`, and `presence_members` against `state.get_websockets()` whenever the DO cold-starts.

## Run with Aspire

```bash
cd examples/cloudflare-do/03-hibernating-presence-alarms
aspire run
```

Aspire launches the pure Cloudflare DO backend (`cf-hibernating-presence`) and the interactive Rust `dxn-signalr-client` web UI (`signalr-client-demo` on its own `http://localhost:<port>` endpoint with 1s zero-wake JSON keep-alive pings; pass `--once` to exit after startup verification).

### Try the interactive UI

1. In the Aspire Dashboard, click the **`signalr-client-demo`** HTTP endpoint URL (`GET /`) to open the console powered by Rust `dxn-signalr-client`.
2. View the live DO presence roster (`presence_members`) and update status with **CheckIn**.
3. Schedule a custom DO timer into `signalr_timers` using **SchedulePresenceSweep** (or **Quick Sweep**), watch it appear in Pending Multiplexed Timers, and observe `PresenceSweepCompleted` fire when `PresenceHubDO::alarm()` wakes the DO and transitions idle users to `idle`.
4. Click **Trigger Edge JSON Ping (0 DO Wake)** to send `{"type":6}\x1e` from Rust directly to Cloudflare's edge auto-response pair and inspect cold-start orphan reconciliation metrics.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/03-hibernating-presence-alarms/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
