# 02 — Live MessagePack Telemetry Dashboard

Full-stack binary MessagePack telemetry dashboard pairing an interactive browser dashboard (`MessagePackHubProtocol`) served at `GET /` with an always-running Rust `dxn-signalr-client` MessagePack sensor pushing live samples every 2 seconds, orchestrated with .NET Aspire.

## Demonstrated Features

- `dxn-signalr-client` with `features = ["messagepack"]` and `c.with_messagepack_protocol()`
- PascalCase (`TelemetrySample`) and camelCase (`BatchSummary`, `MetricAlert`, `ServerStats`, `TelemetryUpdate`) typed DTOs
- `SignalRClient::new` + callback registration (`MetricAlert`, `ThresholdChanged`) prior to `start().await`
- Batch `invoke_with_args` (`IngestBatch`), dynamic threshold tuning (`SetAlertThreshold`), and fire-and-forget `send_with_args` (`PushSample`)
- Always-running live Rust MessagePack telemetry sensor streaming to the browser sparkline and alert feed (pass `--once` for one-shot verification)

## Run with Aspire

```bash
cd examples/client/02-messagepack-telemetry
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal — both `telemetry-server` and `telemetry-client` stay **Running** (green).
2. Click the `telemetry-server` HTTP URL to open the **Live MessagePack Telemetry Dashboard** at `/`.
3. Try these interactive controls in your browser:
   - Watch the live CPU sparkline, KPI cards, and alerts log update every 2 seconds from the Rust MessagePack client.
   - Click **Send MessagePack Batch** (with or without the 96% spike) to invoke `IngestBatch` over binary MessagePack.
   - Drag the **Alert Threshold** slider and click **Apply Server Threshold** to move the red threshold line and trigger live alerts from both browser and Rust sensor pushes.
   - Push a single custom sample via **Push Sample (Fire & Forget)**.
