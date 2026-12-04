# 03 — Interactive Streaming & Approval Console

Full-stack streaming and bidirectional RPC console pairing a dark-mode browser workbench served at `GET /` with an always-running Rust `dxn-signalr-client` worker (`ApproveOrder` + periodic uploads), orchestrated with .NET Aspire.

## Demonstrated Features

1. **Server-to-client streaming (`enumerate_with_args`)** with early cancellation (`CancelInvocation` tracked by `CanceledStreamCount`).
2. **Client-to-server bounded upload streaming** (`ArgumentConfiguration::stream` backed by `futures::channel::mpsc` in Rust and `signalR.Subject` in the browser).
3. **Bidirectional server-to-client `ClientResult`** (`register("ApproveOrder", ...)` + `ctx.expects_result()` + `InvocationContext::spawn` + `ctx.complete(decision)`).
4. Always-running Rust client staying connected to handle live `ApproveOrder` calls routed from the browser UI (pass `--once` for one-shot verification).

## Run with Aspire

```bash
cd examples/client/03-streaming-and-uploads
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal — both `streaming-server` and `streaming-client` stay **Running** (green).
2. Click the `streaming-server` HTTP URL to launch the **Interactive Streaming & Approval Console** at `/`.
3. Try these interactive controls in your browser:
   - **Live `PriceTick` Stream**: click **Start Stream**, watch prices stream in real time, then click **Cancel Stream** mid-stream and watch the server's `Canceled` counter increment.
   - **Chunked `UploadReadings`**: configure sensor ID / chunks and click **Start Streaming Upload** to watch the live progress bar and resulting `UploadSummary`.
   - **Bidirectional `ApproveOrder` (`ClientResult`)**: click **Request Interactive Browser Approval** to pop up an Approve/Reject operator card, or click **Route to Live Rust Client** to send the `ClientResult` to the always-running Rust `dxn-signalr-client` (auto-approves `qty <= 100 && limit <= $200`).
