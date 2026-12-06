---
title: Sans-I/O and parity
description: Drive the panic-free ConnectionMachine state machine on custom runtimes, implement runtime adapter traits, and run the 797-test ASP.NET Core parity suite.
group: Internals
order: 70
---

`dxn-signalr-server` separates SignalR protocol state transitions from runtime I/O so one server core powers native Tokio hosts, Cloudflare Durable Objects, and custom async runtimes.

## Pure Sans-I/O `ConnectionMachine`

`ConnectionMachine` (and the stateless helper `step_connection`) performs zero I/O and denies `unwrap`, `expect`, `panic`, and unchecked indexing outside tests:

```rust
use dxn_signalr_server::{
    ConnectionMachine, ConnectionSnapshot, HubOptions, RawFrame, ServerAction,
};

fn step_handshake() -> Result<bool, dxn_signalr_server::ServerError> {
    let snapshot = ConnectionSnapshot::new("conn-1", 1_700_000_000_000);
    let mut machine = ConnectionMachine::new(snapshot, HubOptions::new());

    let actions = machine.step_frame(
        RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".to_string()),
        1_700_000_000_050,
    )?;

    let acked = actions
        .iter()
        .any(|a| matches!(a, ServerAction::SendFrame(RawFrame::Text(t)) if t == "{}\x1e"));
    Ok(acked && machine.snapshot().handshake_completed)
}
```

### Core types

- **`ConnectionSnapshot`:** Serde-serializable connection state (`schema_version`, `connection_id`, negotiated `protocol` and `protocol_version`, `handshake_completed`, `user_id`, `claims`, `items`, `items_spilled_to_sql`, `connected_at_ms`, `last_activity_ms`). Tokio holds it in RAM; Cloudflare Durable Objects persist it in `ws.serialize_attachment()`.
- **`RawFrame`:** `RawFrame::Text(String)` or `RawFrame::Binary(Vec<u8>)`.
- **`ServerAction`:** Deterministic outputs emitted from `step_frame` or `step_tick`: `SendFrame`, `PersistSnapshot`, `InvokeHub`, `StartServerStream`, `PushClientStreamItem`, `CompleteClientStream`, `CancelInvocation`, `ResolveClientResult`, `AckReceived`, `SequenceReceived`, and `CloseConnection`.

```mermaid
flowchart TB
  Frame["RawFrame + now_ms"] --> Machine["ConnectionMachine\n(Sans-I/O, zero I/O)"]
  Snap["ConnectionSnapshot\n(RAM or DO Attachment)"] <--> Machine
  Machine --> Actions["Vec&lt;ServerAction&gt;"]
  Actions --> Tokio["dxn-signalr-server-tokio\n(Tokio / Hyper / Axum)"]
  Actions --> CF["dxn-signalr-cloudflare\n(Workers & SQLite DO)"]
```

## Runtime adapter traits

Host `dxn-signalr-server` on any custom runtime or transport by implementing four traits:

| Trait | Role |
|---|---|
| `FrameSink` | Sends outbound `RawFrame` values (`send_frame`) and closes the transport (`close(code, reason)`). |
| `GroupStore` | Persists and queries connection-to-group memberships (`HubGroupList` in RAM natively; SQLite `signalr_groups` on Cloudflare DO). |
| `Clock` | Supplies epoch timestamps in milliseconds (`SystemClock` in production, `ManualClock` in deterministic tests). |
| `TimerScheduler` | Schedules and cancels per-connection deadlines (handshake timeout, client inactivity timeout, client-result timeout). |

## Upstream ASP.NET Core parity suite (797 tests)

Server semantics are validated against upstream ASP.NET Core SignalR (`dotnet/aspnetcore` commit `d9f12370740b5a2a09b9f878d7ce77bf9c02dbb3`) via a machine-checked manifest at `tests/parity/test-parity-manifest.json`:

- `crates/dxn-signalr-server/tests/parity_manifest_check.rs` verifies all **797** upstream test entries have zero duplicates, every `"ported"` entry maps to a real Rust test function in `crates/dxn-signalr-server/tests/` or `crates/dxn-signalr-server-tokio/tests/`, and every `"excluded"` entry records its `.NET`-only rationale.

```bash
cargo test -p dxn-signalr-server -p dxn-signalr-server-tokio --all-features
```

## Reusable `Specification.Tests` runners (`test-support`)

Enabling `test-support` on `dxn-signalr-server` exposes two reusable upstream test runners under `dxn_signalr_server::test_support`:

- `run_lifetime_manager_spec` — 12 upstream `HubLifetimeManagerTests` specifications.
- `run_scaleout_lifetime_manager_spec` — 23 upstream `ScaleoutHubLifetimeManagerTests` specifications (cross-node fan-out, groups, users, `AllExcept`, `GroupExcept`, client results, failure isolation).

Both `DefaultHubLifetimeManager` and `MultiShardCloudflareLifetimeManager` pass the exact same specification runners.

Next: see how this Sans-I/O core powers [Cloudflare Durable Objects](../cloudflare/getting-started.md) or read [Architecture](../project/architecture.md).
