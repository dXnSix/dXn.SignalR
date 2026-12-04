# 02 — Macro-Free Stock Ticker (`HubBuilder`, `ServerStream`, `HubContext`, MessagePack)

A live market-ticker server built **without procedural macros** using `HubBuilder`,
demonstrating server-to-client streaming with `CancelInvocation`, simultaneous JSON and
MessagePack clients with `SerializedHubMessage` broadcast deduplication, and an out-of-band
`HubContext` background publisher.

## What this example demonstrates

- Macro-free hub registration (`dxn-signalr-server` with `default-features = false`).
- `HubBuilder::method` and `HubBuilder::stream_method` returning `ServerStream`.
- Immediate server-side stream cancellation when a client drops `ManualStream` (`CancelInvocation`).
- `SerializedHubMessage` per-protocol serialization caching across simultaneous JSON and
  MessagePack clients.
- Out-of-band `HubContext` background Tokio task publishing `"MarketTick"` updates.

## Run with Aspire

```bash
cd examples/server/02-builder-stock-ticker
aspire run
```
