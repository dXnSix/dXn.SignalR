# 02 — `@cloudflare/actors` Multi-Alarm Scheduler (`AlertSchedulerActor`)

Full-stack interactive multi-alarm scheduler pairing a pure Cloudflare `@cloudflare/actors` backend (`this.alarms.schedule` for delay seconds, `Date` timestamps, and 5-field cron expressions; SQLite migrations; hibernating SignalR WebSockets) with a client-hosted Scheduler UI powered directly by Rust `dxn-signalr-client`.

## Architecture

- **`actor-alert-scheduler` (Pure Cloudflare Actor Backend):** Runs `wrangler dev --local` with no static assets. `GET /` returns a `200 OK` JSON discovery document (`/alerts`, `/schedules`, `/health`), while `AlertSchedulerActor` multiplexes unlimited logical alarms over Cloudflare's single DO alarm slot and persists `alert_subscriptions` / `fired_alerts` in SQLite.
- **`client-driver` (Rust `dxn-signalr-client` + Interactive Scheduler UI):** Verifies all three alarm modes (delayed seconds, `Date` timestamp, 5-field cron) plus `ListSchedules`, `ListFiredAlerts`, and `CancelSchedule`, then stays **`Running (Healthy)`** serving the interactive Scheduler UI on its own Aspire HTTP endpoint (`GET /`, `/api/state`, `/events` SSE, `/api/subscribe`, `/api/schedule/delayed`, `/api/schedule/timestamp`, `/api/schedule/cron`, `/api/schedule/cancel`, `/api/schedules`, `/api/history`, `/api/reconnect`). Pass `--once` to run headless verification and exit.

## Run with Aspire

```bash
cd examples/cloudflare-actors/02-actor-scheduled-alerts-alarms
aspire run
```

## Interactive Workflows to Try

Click the **`client-driver`** endpoint URL in the Aspire Dashboard to open the interactive Scheduler UI:

1. **Schedule a Delayed Alarm:** Enter an alert message and delay (e.g., `3` seconds), click **Schedule Delayed Alarm** (executes `ScheduleDelayedAlert` via Rust `dxn-signalr-client`), watch it appear in `getSchedules()`, and watch the `AlertFired` push arrive live via SSE.
2. **Schedule a `Date` Timestamp Alarm:** Set an offset in seconds (previewing the exact ISO target `Date`) and watch `AlertSchedulerActor` wake and broadcast `AlertFired` (`kind: "scheduled"`).
3. **Register & Cancel Cron Heartbeats:** Click a 5-field cron preset (`* * * * *`, `*/2 * * * *`), verify it appears in `getSchedules()`, watch `StatusHeartbeat` frames arrive, and click **Cancel** to invoke `CancelSchedule(id)` via Rust `dxn-signalr-client`.
4. **Switch Channels & Reload SQLite History:** Switch between `ops`, `deploys`, and `billing` and reload persisted `fired_alerts` rows from SQLite.

## Manual checks

```bash
cd actor
pnpm install --prefer-offline --no-lockfile
pnpm exec tsc --noEmit

cd ../client
cargo fmt --check
cargo clippy --all-targets -- -D warnings

cd ../apphost
dotnet build AppHost.csproj
```
