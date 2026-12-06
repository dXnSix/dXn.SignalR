---
title: Cloudflare Actors examples
description: Four Aspire-orchestrated examples pairing TypeScript @cloudflare/actors with dxn-signalr-client and Rust SignalRHubDO.
group: Example Tracks
order: 50
---

Four self-contained, Aspire-orchestrated examples under `examples/cloudflare-actors/` pair Cloudflare's TypeScript `@cloudflare/actors` framework with Rust `dxn-signalr-client` UI drivers — including a hybrid polyglot bridge into a Rust `dxn-signalr-cloudflare` `SignalRHubDO`.

## Choosing between Rust DO, `@cloudflare/actors`, and Hybrid Bridge

| Criterion | Rust DO (`dxn-signalr-cloudflare`) | TypeScript `@cloudflare/actors` | Hybrid Bridge (Example 04) |
|---|---|---|---|
| SignalR protocols | Full JSON **and** MessagePack (`SerializedHubMessage`, streaming, client results) | JSON Hub Protocol v1 (`0x1e` text framing) | Full JSON **and** MessagePack via Rust `SignalRHubDO` |
| Negotiation cost | Stateless Edge HMAC-SHA256 `/negotiate` (**0 DO wakes**) | Handled inside Actor `onRequest` (wakes Actor) | Stateless Edge HMAC-SHA256 `/negotiate` (**0 DO wakes**) |
| Persistence | Direct `DoSqlStorage` / `SqliteHubStore` in Rust | `@Persist` proxied fields, `this.storage.migrations`, tagged `this.sql` | TS `@Persist`/migrations for domain workflows, Rust SQLite for SignalR fan-out |
| Scheduling & RPC | `MultiplexedAlarmScheduler` + `/__dispatch` | `this.alarms.schedule` (delay / `Date` / cron) + `Actor.get(id)` RPC | `@cloudflare/actors` alarms/RPC pushing into Rust `SignalRHubDO` |

## 01 — Actor chat hub (`01-actor-chat-hub`)

```bash
cd examples/cloudflare-actors/01-actor-chat-hub
aspire run
```

`ChatHubActor` combines `@Persist` counters, SQLite migrations, WebSocket hibernation, and zero-wake JSON ping auto-response (`{"type":6}\x1e`). Click **`client-driver`** in the Aspire Dashboard to chat with live second Rust peer `bob` and inspect `@Persist` and SQLite state in real time.

## 02 — Scheduled alerts & cron alarms (`02-actor-scheduled-alerts-alarms`)

```bash
cd examples/cloudflare-actors/02-actor-scheduled-alerts-alarms
aspire run
```

`AlertSchedulerActor` multiplexes delayed seconds, explicit `Date` timestamps, and 5-field cron schedules via `this.alarms.schedule` and pushes `AlertFired` / `StatusHeartbeat` events to Rust `dxn-signalr-client`. Click **`client-driver`** to schedule alarms, watch live countdowns from `getSchedules()`, and cancel individual schedules.

## 03 — Inter-actor RPC multi-room fan-out (`03-actor-rpc-multi-room-fanout`)

```bash
cd examples/cloudflare-actors/03-actor-rpc-multi-room-fanout
aspire run
```

Per-room `RoomActor` instances register presence with singleton `DirectoryActor` via typed `Actor.get(id)` RPC, support parallel global announcements across all rooms, and send direct peer room whispers. Click **`client-driver`** to switch rooms and interact with autonomous Rust peers `alice` (`alpha`) and `bob` (`beta`).

## 04 — Hybrid TS Actor bridged to Rust `SignalRHubDO` (`04-actor-bridge-to-rust-signalr-do`)

```bash
rustup target add wasm32-unknown-unknown
cd examples/cloudflare-actors/04-actor-bridge-to-rust-signalr-do
aspire run
```

```mermaid
flowchart TB
  UI["client-driver\nDual JSON + MessagePack Rust Client + UI"] -->|SignalR WS| RustDO["rust-signalr-do\nRust SignalRHubDO"]
  UI -->|REST /orders| Actor["actor-order-workflow\nTS OrderWorkflowActor (@Persist + alarms)"]
  Actor -->|HubControlCommand\nX-Bridge-Token / Service Binding| RustDO
```

TypeScript `OrderWorkflowActor` owns order persistence (`@Persist`, SQLite migrations, 2 s follow-up alarms, `tryN` retries) and pushes `HubControlCommand` messages to Rust `SignalRHubDO`, which fans them out simultaneously over JSON and binary MessagePack (`SerializedHubMessage`). Click **`client-driver`** to submit orders, switch between JSON and MessagePack, and probe the `403 Forbidden` guard on public `/__dispatch`.

In production on Cloudflare, replace the local Aspire HTTP bridge with a zero-egress **Service Binding** or cross-worker **Durable Object `script_name` binding** in `actor/wrangler.toml`:

```toml
[[durable_objects.bindings]]
name = "SIGNALR_HUB"
class_name = "SignalRHubDO"
script_name = "dxn-signalr-actor-bridge-rust-do"
```

Next: [Examples overview](./overview.md) or [Cloudflare Durable Objects getting started](../cloudflare/getting-started.md).
