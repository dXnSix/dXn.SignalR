# Example 03: Hibernating Presence & Multiplexed DO Alarms

Cost-optimized Cloudflare Durable Object hibernation showcase demonstrating zero-wake edge JSON pings, single multiplexed DO alarms (`signalr_timers`), and cold-start orphan SQLite reconciliation, paired with an interactive Hibernation & Alarm Console and an always-running Rust client.

## What this demonstrates

- **Zero-wake edge JSON ping auto-response (`{"type":6}\x1e`)**: `SignalRHubDoCore` registers `setWebSocketAutoResponse` so client keep-alives are answered at the edge without waking the DO (0 GB-s idle compute).
- **Multiplexed single DO Alarm (`signalr_timers`)**: combines SignalR handshake timeouts, periodic orphan sweeps, and application-level `presence_sweep` idle checks on Cloudflare's single per-DO alarm slot.
- **Cold-start orphan reconciliation**: `SignalRHubDoCore::new` reconciles `signalr_groups`, `signalr_connection_items`, and `presence_members` against `state.get_websockets()` whenever the DO cold-starts.

## Run with Aspire

```bash
cd examples/cloudflare-do/03-hibernating-presence-alarms
aspire run
```

Aspire launches `cf-hibernating-presence` with the interactive console staged at `GET /` and keeps the Rust `signalr-client-demo` companion connected live with 1s zero-wake edge pings (pass `--once` to exit after initial verification).

### Try the interactive UI

1. Open the **`cf-hibernating-presence`** endpoint URL from the Aspire Dashboard (`GET /`).
2. View the live DO presence roster (`presence_members`) showing both the Rust `alice` companion and your browser session, and update your status with **CheckIn**.
3. Schedule a custom DO timer into `signalr_timers` using **SchedulePresenceSweep** (or **Quick Sweep**), watch it appear in Pending Multiplexed Timers, and observe `PresenceSweepCompleted` fire when `PresenceHubDO::alarm()` wakes the DO and transitions idle users to `idle`.
4. Click **Trigger Edge JSON Ping (0 DO Wake)** to send `{"type":6}\x1e` directly to Cloudflare's edge auto-response pair and inspect cold-start orphan reconciliation metrics.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/03-hibernating-presence-alarms/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
