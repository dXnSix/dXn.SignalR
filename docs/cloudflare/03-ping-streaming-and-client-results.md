# Ping handling, streaming, and client results

This chapter explains how `dxn-signalr-cloudflare` minimizes Durable Object wake-ups for keep-alive
pings, handles server and client streaming, and implements `InvokeAsync` safely on single-threaded
WebAssembly Durable Objects.

## Zero-wake JSON ping auto-response

SignalR clients send periodic keep-alive pings (`{"type":6}\x1e`, `JSON_PING_PAYLOAD`) every 15
seconds by default. Waking a Durable Object every 15 seconds per idle client would defeat
hibernation and multiply duration billing.

During `SignalRHubDoCore::new`, the engine registers Cloudflare's WebSocket auto-response pair on
`DoState`:

- **Request:** `{"type":6}\x1e` (`JSON_PING_PAYLOAD`)
- **Response:** `{"type":6}\x1e` (`JSON_PING_PAYLOAD`)

The Cloudflare edge intercepts matching text frames and echoes the SignalR JSON ping directly
without waking the Durable Object (**0 DO wake-ups, 0 GB-s idle cost**). When an inactivity check
runs, `DoWebSocket::auto_response_timestamp_ms()` lets `SignalRHubDoCore` observe recent edge ping
activity so active hibernating clients are never falsely timed out.

## Zero-allocation MessagePack ping fast path

Cloudflare WebSocket auto-response matches UTF-8 text strings only; binary frames wake
`websocket_message`. To keep MessagePack keep-alive overhead minimal, `SignalRHubDoCore::websocket_message`
checks incoming binary frames against `MSGPACK_PING_BYTES` (`&[0x02, 0x91, 0x06]` — length prefix
`0x02`, 1-element fixarray `0x91`, ping type `0x06`) **before** loading snapshots, touching SQLite,
or invoking `ConnectionMachine`:

- On an exact match, it immediately replies with `ws.send_bytes(MSGPACK_PING_BYTES)` and returns
  with zero heap allocations and zero SQLite queries.

```rust
use dxn_signalr_cloudflare::{JSON_PING_PAYLOAD, MSGPACK_PING_BYTES};

fn verify_wire_ping_constants() {
    assert_eq!(JSON_PING_PAYLOAD, "{\"type\":6}\x1e");
    assert_eq!(MSGPACK_PING_BYTES, &[0x02, 0x91, 0x06]);
}
```

## Streaming on Durable Objects

Both server-to-client and client-to-server streaming work on `dxn-signalr-cloudflare` over JSON and
MessagePack:

- **Server-to-client streaming (`ServerStream`):** When a client sends `StreamInvocation` (type
  `4`), `SignalRHubDoCore` runs the hub's streaming method and emits `StreamItem` (type `2`) frames
  followed by `Completion` (type `3`). For long-running streams on Workers, avoid blocking
  `websocket_message` indefinitely; drive background stream pumps carefully and note that a DO
  cannot hibernate while an active stream future (or `ctx.wait_until(...)` task) is running.
- **Client-to-server upload streaming (`ClientStreamReceiver`):** By default, active upload stream
  channels stay in ephemeral memory while frames arrive continuously. To survive hibernation
  mid-upload across slow pauses, set `CloudflareHubOptions::durable_upload_streams = true`, which
  mirrors incoming `StreamItem` payloads into the SQLite table `signalr_upload_streams`.

## Hibernation-safe client results (`InvokeAsync`)

On `wasm32`, Durable Objects execute on a single-threaded event loop where `RefCell` borrows cannot
be held across `.await` points, and a DO may even hibernate while waiting for a client to answer an
`InvokeAsync` call:

- `SignalRHubDoCore` never holds a `Mutex` or `RefCell` lock across `.await`.
- Local `InvokeAsync` calls within a single DO shard resolve when the client sends its `Completion`
  frame (`ServerAction::ResolveClientResult`) on a subsequent `websocket_message` callback.
- Cross-shard `InvokeAsync` calls (via `MultiShardCloudflareLifetimeManager`) record pending
  invocations in SQLite (`signalr_pending_results`) with a TTL (`client_result_timeout_ms`, default
  `DEFAULT_CROSS_SHARD_RESULT_TTL_MS = 60_000` ms) and forward the client's raw JSON or
  MessagePack payload back across DO boundaries via `WireCompletionOutcome` (`RawResult`
  forwarding) without losing wire types.
