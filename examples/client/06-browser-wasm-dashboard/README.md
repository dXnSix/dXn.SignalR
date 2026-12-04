# 06 — Browser WASM Live Dashboard

Full-stack browser dashboard powered directly by `dxn-signalr-client` compiled to WebAssembly (`wasm32-unknown-unknown`, `cdylib`) with zero Tokio dependencies and zero JavaScript SignalR SDK, orchestrated with .NET Aspire.

## Demonstrated Features

- `dxn-signalr-client` compiled to `wasm32-unknown-unknown` with `features = ["messagepack"]` and zero Tokio
- Automatic `wasm-bindgen` CLI provisioning into `artifacts-temp/tools/wasm-bindgen/` by Aspire
- Instant live toggle between **JSON** and **MessagePack (Binary)** wire protocols in the browser UI
- Typed server-to-client callbacks (`ReceiveMetric`, `ReceiveEvent`) updating metric cards, animated meter bars, and `#event-feed` directly from Rust via `web-sys`
- Interactive `GetSnapshot`, `Ping` RPC, `BroadcastMessage` cross-tab broadcast, and graceful `stop().await`

## Run with Aspire

```bash
cd examples/client/06-browser-wasm-dashboard
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal.
2. Click the `dashboard-server` HTTP endpoint to launch the live WebAssembly dashboard at `/`.
3. Switch between **JSON** and **MessagePack (Binary)**, click **Invoke GetSnapshot**, send a **Ping** RPC, or broadcast a message across open browser tabs.
