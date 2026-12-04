# Example 03: Hibernating Presence & Multiplexed DO Alarms

Cost-optimized Cloudflare Durable Object hibernation showcase demonstrating zero-wake edge JSON pings, single multiplexed DO alarms (`signalr_timers`), and cold-start orphan SQLite reconciliation.

## What this demonstrates

- **Zero-wake edge JSON ping auto-response (`{"type":6}\x1e`)**: `SignalRHubDoCore` registers `setWebSocketAutoResponse` so client keep-alives are answered at the edge without waking the DO (0 GB-s idle compute).
- **Multiplexed single DO Alarm (`signalr_timers`)**: combines SignalR handshake timeouts, periodic orphan sweeps, and application-level `presence_sweep` idle checks on Cloudflare's single per-DO alarm slot.
- **Cold-start orphan reconciliation**: `SignalRHubDoCore::new` reconciles `signalr_groups`, `signalr_connection_items`, and `presence_members` against `state.get_websockets()` whenever the DO cold-starts.

## Run with Aspire

```bash
cd examples/cloudflare-do/03-hibernating-presence-alarms
aspire run
```

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/03-hibernating-presence-alarms/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler deploy
```
