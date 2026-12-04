# 02 — `@cloudflare/actors` Multi-Alarm Scheduler (`AlertSchedulerActor`)

Demonstrates `@cloudflare/actors` multi-alarm scheduling (`this.alarms.schedule` with delay in seconds, `Date` timestamp, and cron expressions) combined with SQLite migrations (`this.storage.migrations`) and hibernating SignalR WebSocket push notifications.

## What this example demonstrates

- **Three `@cloudflare/actors` alarm modes** multiplexed over Cloudflare's single Durable Object alarm:
  - Delayed alarm (`this.alarms.schedule(delaySeconds, "onAlertTriggered", payload)`)
  - Timestamp alarm (`this.alarms.schedule(targetDate, "onAlertTriggered", payload)`)
  - Recurring cron alarm (`this.alarms.schedule("* * * * *", "onHeartbeatCron", payload)`)
- **Alarm management** via `this.alarms.getSchedules()` and `this.alarms.cancelSchedule(id)`.
- **SQLite schema migrations** via `this.storage.migrations` and `this.storage.runMigrations()` for `alert_subscriptions` and `fired_alerts`.
- **Hibernating SignalR subscribers** receiving pushed `AlertFired` and `StatusHeartbeat` SignalR invocations when alarms wake the Actor.

## Run with Aspire

```bash
cd examples/cloudflare-actors/02-actor-scheduled-alerts-alarms
aspire run
```

## Manual checks

```bash
cd actor
pnpm install
pnpm exec tsc --noEmit

cd ../client
cargo fmt --check
cargo clippy --all-targets -- -D warnings
```
