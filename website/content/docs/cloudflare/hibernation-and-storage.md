---
title: Hibernation and storage
description: WebSockets-only negotiate, immutable cid/uid tags, 16 KiB ConnectionSnapshot attachments with SQLite spill, signalr_groups, orphan reconciliation, and multiplexed DO alarms.
group: Runtime
order: 20
---

Cloudflare Durable Objects hibernate between WebSocket frames only when no open HTTP responses pin the isolate in memory, and eviction wipes all ephemeral Rust RAM. `dxn-signalr-cloudflare` persists every required piece of connection state in WebSocket attachments and DO SQLite so `SignalRHubDoCore` can be dropped and reconstructed on any frame.

## WebSockets-only `/negotiate`

`EdgeWorkerRouter` advertises only WebSockets so Durable Objects can always hibernate:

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

:::warning Why SSE and Long Polling are disabled
Open Server-Sent Events streams and long-lived Long Polling fetches hold an HTTP response open, which prevents Durable Object hibernation and incurs continuous GB-s duration billing. WebSockets over the Hibernation API keep thousands of idle connections open at zero active compute cost.
:::

## Immutable WebSocket tags (`cid:` and `uid:`)

Cloudflare caps WebSocket tags at `MAX_WS_TAGS = 10` and `MAX_WS_TAG_LEN = 256`, and tags cannot change after `acceptWebSocket`. `dxn-signalr-cloudflare` never stores dynamic groups in tags. Instead, `build_immutable_tags` attaches at most two tags:

- `cid:<connection_id>` — O(1) lookup via `state.get_websockets_with_tag("cid:...")` for `Clients.Client(id)`.
- `uid:<user_id>` — O(1) lookup via `state.get_websockets_with_tag("uid:...")` for `Clients.User(id)` (only when authenticated).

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

After handshake and whenever connection metadata changes, `save_connection_snapshot` writes `ConnectionSnapshot` into `ws.serialize_attachment(...)`:

- Cloudflare enforces a hard limit of **`MAX_ATTACHMENT_BYTES = 16_384` (16 KiB)** per WebSocket attachment.
- When the serialized snapshot exceeds `CloudflareHubOptions::attachment_spill_threshold_bytes` (default **`DEFAULT_ATTACHMENT_SPILL_THRESHOLD_BYTES = 12_288`** = 12 KiB), `save_connection_snapshot` automatically moves `HubCallerContext::items` into the SQLite table `signalr_connection_items`, marks `snapshot.items_spilled_to_sql = true`, and keeps the attachment well under 16 KiB.
- On the next wake-up, `load_connection_snapshot` rehydrates spilled items transparently from SQLite.
- On disconnect, all rows for that `connection_id` are deleted.

## Dynamic groups (`signalr_groups`) and orphan reconciliation

Dynamic group memberships live in the Durable Object's embedded SQLite table `signalr_groups` (`(group_name, connection_id)`):

- `add_to_group` and `remove_from_group` return a `GroupTransition` reporting whether the shard crossed a `0 -> 1` or `1 -> 0` local member count boundary so `MultiShardCloudflareLifetimeManager` notifies `SignalRCoordinatorDO` only when a shard joins or leaves a group.
- **Cold-start orphan reconciliation:** Whenever a Durable Object wakes from eviction, `SignalRHubDoCore::new` compares `state.get_websockets()` against SQLite and calls `SqliteHubStore::reconcile_orphans(&live_ids)` to purge stale rows in `signalr_groups`, `signalr_connection_items`, `signalr_timers`, `signalr_upload_streams`, and `signalr_pending_results`. Configure `CloudflareHubOptions::orphan_sweep_interval_ms` for periodic sweeps as well.

## Single multiplexed DO alarm (`signalr_timers`)

Cloudflare provides only **one** active alarm timestamp per Durable Object (`storage.setAlarm(ms)`). `MultiplexedAlarmScheduler` stores all logical deadlines in SQLite `signalr_timers` and always arms the DO alarm for `MIN(fire_at_ms)`:

| `TimerKind` | Purpose |
|---|---|
| `TimerKind::HandshakeTimeout` | Closes a WebSocket that fails to finish the SignalR handshake within `HubOptions::handshake_timeout` (`15s`). Cleared on handshake completion. |
| `TimerKind::ClientTimeout` | Checks inactivity (honoring `ws.auto_response_timestamp_ms()` from zero-wake edge pings) against `HubOptions::client_timeout_interval` (`30s`). |
| `TimerKind::ClientResultTimeout` | Fails an unanswered `InvokeAsync` call after `CloudflareHubOptions::client_result_timeout_ms`. |
| `TimerKind::OrphanSweep` | Runs periodic `reconcile_orphans` when `orphan_sweep_interval_ms` is set. |

When `alarm()` fires, `SignalRHubDoCore::alarm()` processes every due row, deletes fired rows, and re-arms the DO alarm for the next earliest deadline.

Next: [Ping, streaming, and client results](./ping-streaming-and-client-results.md) or [Sharding and HubContext](./sharding-and-hub-context.md).
