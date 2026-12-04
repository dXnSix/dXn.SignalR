# 02 — Live MessagePack Telemetry Dashboard

Full-stack binary MessagePack telemetry dashboard with a clean Aspire separation between the pure SignalR backend API (`telemetry-server`) and the live Rust `dxn-signalr-client` MessagePack app (`telemetry-client`) hosting its own interactive dark-mode dashboard.

## Demonstrated Features

- Clean client/server separation in Aspire: `telemetry-server` is a pure SignalR backend API (`GET /` returns JSON service metadata; `/telemetry` hosts `TelemetryHub`), while `telemetry-client` connects over binary MessagePack (`with_messagepack_protocol()`) and serves the live dashboard at its own clickable `http://localhost:<port>` endpoint
- `dxn-signalr-client` with `features = ["messagepack"]` and `c.with_messagepack_protocol()`
- PascalCase (`TelemetrySample`) and camelCase (`BatchSummary`, `MetricAlert`, `ServerStats`, `TelemetryUpdate`) typed DTOs
- `SignalRClient::new` + callback registration (`TelemetryUpdate`, `MetricAlert`, `ThresholdChanged`) prior to `start().await`, pushed live to the browser via SSE (`/events`)
- Batch `invoke_with_args` (`IngestBatch`), dynamic threshold tuning (`SetAlertThreshold`), and fire-and-forget `send_with_args` (`PushSample`) executed over binary MessagePack by Rust `dxn-signalr-client` (pass `--once` for one-shot verification)

## Run with Aspire

```bash
cd examples/client/02-messagepack-telemetry
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal — both `telemetry-server` (pure SignalR backend) and `telemetry-client` (interactive Rust MessagePack UI) stay **Running (Healthy)**.
2. Click the **`telemetry-client`** HTTP URL to open the **Live MessagePack Telemetry Dashboard** at `/`.
3. Try these interactive controls in your browser (all executed over binary MessagePack by Rust `dxn-signalr-client`):
   - Watch the live CPU sparkline, KPI cards, and alerts log update every 2 seconds from the Rust MessagePack sensor.
   - Click **Send MessagePack Batch** (with or without the 96% spike) to invoke `IngestBatch`.
   - Drag the **Alert Threshold** slider and click **Apply Server Threshold** to call `SetAlertThreshold` and move the live alert line.
   - Push a single custom sample via **Push Sample (Fire & Forget)**.
