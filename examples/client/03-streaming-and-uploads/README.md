# 03 — Interactive Streaming & Approval Console

Full-stack streaming and bidirectional `ClientResult` console with a clean Aspire separation between the pure SignalR backend API (`streaming-server`) and the interactive Rust `dxn-signalr-client` app (`streaming-client`) hosting its own dark-mode web workbench.

## Demonstrated Features

1. **Clean client/server separation in Aspire**: `streaming-server` is a pure SignalR backend API (`GET /` returns JSON service metadata; `/streaming` hosts `StreamingHub`), while `streaming-client` hosts the interactive console at its own clickable `http://localhost:<port>` endpoint and executes every streaming & approval action directly in Rust `dxn-signalr-client`.
2. **Server-to-client streaming (`enumerate_with_args`)** with early cancellation (dropping the Rust `ManualStream` sends `CancelInvocation`, tracked by `CanceledStreamCount`).
3. **Client-to-server bounded upload streaming** (`ArgumentConfiguration::stream` backed by `futures::channel::mpsc`) with live SSE progress updates and server-aggregated `UploadSummary`.
4. **Bidirectional server-to-client `ClientResult`** (`register("ApproveOrder", ...)` + `ctx.expects_result()` + `InvocationContext::spawn` + `ctx.complete(decision)`) in both interactive operator mode and auto-risk-policy worker mode (pass `--once` for one-shot verification).

## Run with Aspire

```bash
cd examples/client/03-streaming-and-uploads
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal — both `streaming-server` (pure SignalR backend) and `streaming-client` (interactive Rust client UI) stay **Running (Healthy)**.
2. Click the **`streaming-client`** HTTP URL to launch the **Interactive Streaming & Approval Console** at `/`.
3. Try these interactive controls in your browser (all executed live by Rust `dxn-signalr-client`):
   - **Live `PriceTick` Stream**: click **Start Rust Stream**, watch prices stream via `enumerate_with_args`, then click **Cancel Stream (drop)** mid-stream to drop the Rust `ManualStream` and watch `Canceled` increment.
   - **Chunked `UploadReadings`**: configure sensor ID / chunks and click **Start Rust Streaming Upload** to stream `SensorReading` items via `ArgumentConfiguration::stream`.
   - **Bidirectional `ApproveOrder` (`ClientResult`)**: click **Interactive Approval (Operator)** to resolve the Rust `ctx.complete(decision)` handler from the UI popup, or click **Auto Risk Policy (Rust Worker)** to evaluate `qty <= 100 && limit <= $200` on the Rust worker peer.
