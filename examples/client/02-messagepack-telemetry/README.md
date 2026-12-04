# 02 — MessagePack Telemetry

Demonstrates high-throughput binary SignalR communication with `dxn-signalr-client`'s `messagepack` feature, typed PascalCase and camelCase DTOs, batch invocations, fire-and-forget live samples, and server-pushed threshold alerts.

## Demonstrated Features

- `dxn-signalr-client` with `features = ["messagepack"]` and `c.with_messagepack_protocol()`
- PascalCase (`#[serde(rename_all = "PascalCase")]`) and camelCase (`#[serde(rename_all = "camelCase")]`) typed payloads
- `SignalRClient::new` + callback registration prior to `start().await`
- Batch `invoke_with_args` (`IngestBatch`) and fire-and-forget `send_with_args` (`PushSample`)
- Live server push alerts via `register_typed("MetricAlert", ...)`
- Protocol verification (`messagepack`) and throughput measurement

## Run with Aspire

```bash
cd examples/client/02-messagepack-telemetry
aspire run
```
