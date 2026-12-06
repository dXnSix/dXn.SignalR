---
title: Ping, streaming, and client results
description: Zero-wake edge JSON ping auto-response, zero-allocation MessagePack ping fast path, streaming on Durable Objects, and hibernation-safe InvokeAsync.
group: Runtime
order: 30
---

`dxn-signalr-cloudflare` eliminates unnecessary Durable Object wake-ups on keep-alive pings and supports bidirectional streaming and `InvokeAsync` client results safely on single-threaded WebAssembly isolates.

## Zero-wake JSON ping auto-response

SignalR clients send keep-alive pings (`{"type":6}\x1e`, `JSON_PING_PAYLOAD`) every 15 seconds by default. Waking a Durable Object every 15 seconds per idle connection would defeat hibernation and multiply duration billing.

During `SignalRHubDoCore::new`, the adapter registers Cloudflare's WebSocket auto-response pair on `DoState`:

- **Request:** `{"type":6}\x1e` (`JSON_PING_PAYLOAD`)
- **Response:** `{"type":6}\x1e` (`JSON_PING_PAYLOAD`)

The Cloudflare edge intercepts matching text frames and echoes the ping without waking the Durable Object (**0 DO wake-ups, 0 GB-s idle compute**). During inactivity checks, `DoWebSocket::auto_response_timestamp_ms()` lets `SignalRHubDoCore` observe recent edge ping activity so healthy hibernating clients never time out.

## Zero-allocation MessagePack ping fast path

Cloudflare WebSocket auto-response matches UTF-8 text frames only; binary frames invoke `websocket_message`. To minimize overhead for MessagePack clients, `SignalRHubDoCore::websocket_message` checks incoming binary frames against `MSGPACK_PING_BYTES` (`&[0x02, 0x91, 0x06]` — varint length `0x02`, 1-element fixarray `0x91`, ping type `0x06`) before loading snapshots, touching SQLite, or constructing `ConnectionMachine`. On an exact match, it echoes `ws.send_bytes(MSGPACK_PING_BYTES)` immediately with zero heap allocations and zero SQLite queries.

```rust
use dxn_signalr_cloudflare::{JSON_PING_PAYLOAD, MSGPACK_PING_BYTES};

fn verify_ping_constants() {
    assert_eq!(JSON_PING_PAYLOAD, "{\"type\":6}\x1e");
    assert_eq!(MSGPACK_PING_BYTES, &[0x02, 0x91, 0x06]);
}
```

## Streaming on Durable Objects

Both server-to-client and client-to-server streaming work over JSON and MessagePack:

- **Server-to-client streaming (`ServerStream`):** `StreamInvocation` (type `4`) runs the hub's streaming method and emits `StreamItem` (type `2`) frames followed by `Completion` (type `3`). Keep in mind that a Durable Object cannot hibernate while a long-running stream future (or `ctx.wait_until(...)` task) is active.
- **Client-to-server upload streaming (`ClientStreamReceiver`):** Active upload channels stay in ephemeral memory while frames arrive continuously. To survive DO hibernation mid-upload across slow pauses, set `CloudflareHubOptions::durable_upload_streams = true`, mirroring incoming `StreamItem` payloads into the SQLite table `signalr_upload_streams`.

## Hibernation-safe client results (`InvokeAsync`)

On `wasm32`, Durable Objects run on a single-threaded event loop where `RefCell` borrows cannot cross `.await` points, and a DO can hibernate while waiting for a client's answer:

- `SignalRHubDoCore` never holds a `Mutex` or `RefCell` guard across `.await`.
- Local `InvokeAsync` calls within a shard resolve when the client sends its `Completion` frame (`ServerAction::ResolveClientResult`) on a later `websocket_message` event.
- Cross-shard `InvokeAsync` calls via `MultiShardCloudflareLifetimeManager` persist pending invocations in SQLite (`signalr_pending_results`) with a TTL (`client_result_timeout_ms`, default `DEFAULT_CROSS_SHARD_RESULT_TTL_MS = 60_000` ms) and forward the client's raw JSON or MessagePack payload back across DO boundaries via `WireCompletionOutcome` without losing wire types.

Next: [Sharding and HubContext](./sharding-and-hub-context.md) or [Testing and deployment](./testing-and-deployment.md).
