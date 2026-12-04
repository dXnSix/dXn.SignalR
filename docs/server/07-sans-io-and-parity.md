# Sans-I/O architecture and ASP.NET Core parity

`dxn-signalr-server` cleanly separates protocol state transitions from runtime I/O so the exact
same server core powers native Tokio hosts, Cloudflare Durable Objects, and custom runtimes.

## Pure Sans-I/O `ConnectionMachine`

`ConnectionMachine` (and the stateless helper `step_connection`) is strictly panic-free
(`#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing))]`)
and performs zero I/O:

- **`ConnectionSnapshot`:** Serializable (`serde::Serialize` / `Deserialize`) snapshot of a
  connection's protocol state (`schema_version`, `connection_id`, negotiated `protocol` and
  `protocol_version`, `handshake_completed`, `user_id`, `claims`, `items`, `items_spilled_to_sql`,
  `connected_at_ms`, `last_activity_ms`). Tokio keeps it in memory; Cloudflare Durable Objects
  persist it into `ws.serialize_attachment()`.
- **`RawFrame`:** Either `RawFrame::Text(String)` or `RawFrame::Binary(Vec<u8>)`.
- **`ServerAction`:** Deterministic actions emitted when stepping a frame or timer tick:
  - `SendFrame(RawFrame)`
  - `PersistSnapshot`
  - `InvokeHub { invocation_id, target, arguments, headers, stream_ids }`
  - `StartServerStream { invocation_id, target, arguments, headers, stream_ids }`
  - `PushClientStreamItem { stream_id, item }`
  - `CompleteClientStream { stream_id, error }`
  - `CancelInvocation { invocation_id }`
  - `ResolveClientResult { invocation_id, outcome }`
  - `AckReceived { sequence_id }`
  - `SequenceReceived { sequence_id }`
  - `CloseConnection { error, allow_reconnect, send_close_frame }`

```rust
use dxn_signalr_server::{
    ConnectionMachine, ConnectionSnapshot, HubOptions, RawFrame, ServerAction,
};

fn step_handshake_example() -> Result<bool, dxn_signalr_server::ServerError> {
    let snapshot = ConnectionSnapshot::new("conn-1", 1_700_000_000_000);
    let mut machine = ConnectionMachine::new(snapshot, HubOptions::new());

    let actions = machine.step_frame(
        RawFrame::Text("{\"protocol\":\"json\",\"version\":1}\x1e".to_string()),
        1_700_000_000_050,
    )?;

    let sent_handshake_ack = actions
        .iter()
        .any(|action| matches!(action, ServerAction::SendFrame(RawFrame::Text(t)) if t == "{}\x1e"));
    Ok(sent_handshake_ack && machine.snapshot().handshake_completed)
}
```

## Runtime adapter traits

To host `dxn-signalr-server` on any custom async runtime or transport, implement four traits:

| Trait | Role |
|---|---|
| `FrameSink` | Sends outbound `RawFrame`s (`send_frame`) and closes the transport (`close(code, reason)`). |
| `GroupStore` | Persists and queries connection-to-group memberships (in-memory `HubGroupList` natively, SQLite `signalr_groups` on Cloudflare DO). |
| `Clock` | Supplies monotonic/epoch timestamps in milliseconds (`SystemClock` in production, `ManualClock` in deterministic tests). |
| `TimerScheduler` | Schedules and cancels per-connection deadlines (handshake timeout, client inactivity timeout, client-result timeout). |

## Upstream ASP.NET Core parity suite (797 tests)

Server behavior is validated against upstream ASP.NET Core SignalR (`dotnet/aspnetcore` commit
`d9f12370740b5a2a09b9f878d7ce77bf9c02dbb3`) through a machine-checked parity manifest at
`tests/parity/test-parity-manifest.json`:

- `crates/dxn-signalr-server/tests/parity_manifest_check.rs` verifies all **797** upstream test
  entries have zero duplicates, every `"ported"` entry resolves to an actual Rust test function in
  `crates/dxn-signalr-server/tests/` or `crates/dxn-signalr-server-tokio/tests/`, and every
  `"excluded"` entry documents its `.NET`-runtime-only rationale.
- Run the full parity test suite with:

```bash
cargo test -p dxn-signalr-server -p dxn-signalr-server-tokio --all-features
```

## Reusable `Specification.Tests` runners (`test-support`)

Enabling the `test-support` feature on `dxn-signalr-server` exposes two reusable upstream
specification suites (`dxn_signalr_server::test_support`):

- `run_lifetime_manager_spec` — 12 upstream `HubLifetimeManagerTests` specifications.
- `run_scaleout_lifetime_manager_spec` — 23 upstream `ScaleoutHubLifetimeManagerTests`
  specifications (cross-node fan-out, groups, users, `AllExcept`, `GroupExcept`, client results,
  failure isolation).

Both `DefaultHubLifetimeManager` (in `crates/dxn-signalr-server/tests/scaleout_spec.rs`) and
`MultiShardCloudflareLifetimeManager` (in `crates/dxn-signalr-cloudflare/tests/scaleout_23_spec.rs`)
run and pass the exact same specification runners.
