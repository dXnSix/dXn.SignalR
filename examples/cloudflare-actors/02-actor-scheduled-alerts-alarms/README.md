# 02 — `@cloudflare/actors` Multi-Alarm Scheduler (`AlertSchedulerActor`)

Full-stack interactive multi-alarm scheduler built with `@cloudflare/actors` (`this.alarms.schedule` for delay seconds, `Date` timestamps, and 5-field cron expressions), SQLite schema migrations (`this.storage.migrations`), hibernating SignalR WebSocket push notifications, a live browser Scheduler UI, and an always-running Rust `dxn-signalr-client` subscriber.

## What this example demonstrates

- **Interactive Multi-Alarm Scheduler UI (`GET /`)**: schedule delayed, `Date` timestamp, and 5-field cron alarms from the browser, inspect the live `this.alarms.getSchedules()` table, cancel individual schedules, and watch `AlertFired` & `StatusHeartbeat` pushes arrive in real time (zero CDN dependencies).
- **Three `@cloudflare/actors` alarm modes** multiplexed over Cloudflare's single Durable Object alarm:
  - Delayed alarm (`this.alarms.schedule(delaySeconds, "onAlertTriggered", payload)`)
  - Timestamp alarm (`this.alarms.schedule(targetDate, "onAlertTriggered", payload)`)
  - Recurring cron alarm (`this.alarms.schedule("* * * * *", "onHeartbeatCron", payload)`)
- **Alarm management** via `this.alarms.getSchedules()` and `this.alarms.cancelSchedule(id)`.
- **SQLite schema migrations** via `this.storage.migrations` and `this.storage.runMigrations()` for `alert_subscriptions` and `fired_alerts`.
- **Always-running Rust `dxn-signalr-client` subscriber** staying **`Running`** in Aspire on channel `ops` after initial verification to log every browser-triggered `AlertFired` and `StatusHeartbeat` push in real time (pass `--once` to exit after verification).

## Run with Aspire

```bash
cd examples/cloudflare-actors/02-actor-scheduled-alerts-alarms
aspire run
```

## Interactive Workflows to Try

Open the `actor-alert-scheduler` endpoint URL from the Aspire Dashboard in your browser:

1. **Schedule a Delayed Alarm:** Enter an alert message and delay (e.g., `3` seconds), click **Schedule Delayed Alarm**, watch it appear in the live `getSchedules()` queue, and see the `AlertFired` SignalR push arrive in both the browser and the Aspire `client-driver` logs.
2. **Schedule a `Date` Timestamp Alarm:** Set an offset in seconds (previewing the exact ISO target `Date`) and watch `AlertSchedulerActor` wake and broadcast `AlertFired` (`kind: "scheduled"`).
3. **Register & Cancel Cron Heartbeats:** Click a 5-field cron preset (`* * * * *`, `*/2 * * * *`), verify it appears in `getSchedules()`, watch `StatusHeartbeat` frames arrive, and click **Cancel** to invoke `this.alarms.cancelSchedule(id)`.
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
