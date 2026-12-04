# Hibernation and storage

Cloudflare Durable Objects hibernate between WebSocket frames only when no open HTTP streams keep
the isolate pinned in memory, and any in-memory Rust state is wiped when the DO evicts.
`dxn-signalr-cloudflare` is designed from the ground up so `SignalRHubDoCore` can be dropped and
reconstructed on every single frame without losing connections, groups, items, or timers.

## WebSockets-only `/negotiate`

`EdgeWorkerRouter` advertises only WebSockets in `/negotiate` responses:

```json
{
  "negotiateVersion": 1,
  "connectionId": "...",
  "connectionToken": "...",
  "availableTransports": [
    { "transport": "WebSockets", "transferFormats": ["Text", "Binary"] }
  ]
}
```

Open Server-Sent Events streams and long-lived Long Polling fetches hold an active HTTP response
open, which prevents Durable Object hibernation and incurs continuous GB-s duration billing.
WebSockets over the Hibernation API allow thousands of idle connections to stay open at zero active
compute cost.

## Immutable WebSocket tags (`cid:` and `uid:`)

Cloudflare enforces hard limits on WebSocket tags (`MAX_WS_TAGS = 10`, `MAX_WS_TAG_LEN = 256`),
and tags are immutable after `acceptWebSocket`. `dxn-signalr-cloudflare` **never** stores dynamic
groups in WebSocket tags. Instead, `build_immutable_tags` attaches at most two tags:

- `cid:<connection_id>` — O(1) lookup via `state.get_websockets_with_tag("cid:...")` for
  `Clients.Client(id)`.
- `uid:<user_id>` — O(1) lookup via `state.get_websockets_with_tag("uid:...")` for
  `Clients.User(id)` (present only when authenticated).

```rust
use dxn_signalr_cloudflare::{
    build_immutable_tags, connection_id_from_tags, user_id_from_tags,
};

fn inspect_tags() -> Result<(), dxn_signalr_cloudflare::CloudflareError> {
    let tags = build_immutable_tags("conn-42", Some("alice"))?;
    assert_eq!(connection_id_from_tags(&tags), Some("conn-42"));
    assert_eq!(user_id_from_tags(&tags), Some("alice"));
    Ok(())
}
```

## `ConnectionSnapshot` attachments and SQLite spill

After handshake and whenever connection metadata updates, `save_connection_snapshot` serializes
`ConnectionSnapshot` into `ws.serialize_attachment(...)`:

- Cloudflare enforces a hard cap of **`MAX_ATTACHMENT_BYTES = 16_384` (16 KiB)** per WebSocket
  attachment.
- When the serialized snapshot exceeds `CloudflareHubOptions::attachment_spill_threshold_bytes`
  (default **`DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES = 12_288`** = 12 KiB),
  `save_connection_snapshot` automatically moves `HubCallerContext::items` out of the attachment
  into the Durable Object's SQLite table `signalr_connection_items`, sets
  `snapshot.items_spilled_to_sql = true`, and keeps the WebSocket attachment well under 16 KiB.
- On the next wake-up, `load_connection_snapshot` transparently rehydrates spilled items from
  `signalr_connection_items`.
- On disconnect, all rows for that `connection_id` are deleted cleanly.

## Dynamic groups (`signalr_groups`) and cold-start orphan reconciliation

Dynamic group memberships live exclusively in the Durable Object's embedded SQLite table
`signalr_groups` (`(group_name, connection_id)`):

- `add_to_group` and `remove_from_group` return a `GroupTransition` indicating whether the shard
  crossed a `0 -> 1` or `1 -> 0` local member count boundary (used by
  `MultiShardCloudflareLifetimeManager` to update `SignalRCoordinatorDO` only when a shard joins or
  leaves a group for the first time/last time).
- **Cold-start orphan reconciliation:** When a Durable Object wakes from eviction,
  `SignalRHubDoCore::new` inspects `state.get_websockets()` and calls
  `SqliteHubStore::reconcile_orphans(&live_ids)` to purge any stale rows in `signalr_groups`,
  `signalr_connection_items`, `signalr_timers`, `signalr_upload_streams`, and
  `signalr_pending_results` left behind by an unclean process termination. You can also set
  `CloudflareHubOptions::orphan_sweep_interval_ms` to schedule periodic sweeps.

## Single multiplexed DO alarm (`signalr_timers`)

A Cloudflare Durable Object supports only **one** active alarm timestamp at a time
(`storage.setAlarm(ms)`). `MultiplexedAlarmScheduler` multiplexes all SignalR deadlines into the
SQLite table `signalr_timers` and always arms the DO alarm for `MIN(fire_at_ms)`:

| `TimerKind` | Purpose |
|---|---|
| `TimerKind::HandshakeTimeout` | Evicts a WebSocket that does not complete the SignalR handshake within `HubOptions::handshake_timeout` (`15s`). Cleared as soon as the handshake completes. |
| `TimerKind::ClientTimeout` | Checks client inactivity (honoring `ws.auto_response_timestamp_ms()` from zero-wake edge pings) against `HubOptions::client_timeout_interval` (`30s`). |
| `TimerKind::ClientResultTimeout` | Fails an unanswered `InvokeAsync` call after `CloudflareHubOptions::client_result_timeout_ms`. |
| `TimerKind::OrphanSweep` | Runs periodic `reconcile_orphans` if `orphan_sweep_interval_ms` is configured. |

When `alarm()` fires, `SignalRHubDoCore::alarm()` processes every due row in `signalr_timers`,
removes fired rows, and re-arms the single DO alarm to the next earliest remaining deadline (or
clears it when no timers remain).
