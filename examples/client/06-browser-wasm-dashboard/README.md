# 06 — Browser WASM Live Dashboard

Full-stack browser dashboard powered directly by `dxn-signalr-client` compiled to WebAssembly (`wasm32-unknown-unknown`, `cdylib`) with zero Tokio dependencies and zero JavaScript SignalR SDK, orchestrated in .NET Aspire as two cleanly separated runtime resources: `dashboard-server` (pure SignalR backend) and `wasm-web-client` (clickable browser WASM frontend host).

## Demonstrated Features

- Clean client/server separation in Aspire:
  - `dashboard-server`: pure SignalR backend API (`GET /` returns JSON service metadata; `/dashboard` serves JSON & MessagePack SignalR with CORS enabled; zero HTML served)
  - `wasm-web-client`: lightweight Rust web host (`web-host/`) serving `www/*`, compiled `/pkg/*` WASM bindings, `/health`, and `/config.json` (`{ "signalrUrl": "<dashboard-server-url>" }`) so the browser WASM `dxn-signalr-client` connects directly to `dashboard-server`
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

1. Open the Aspire Dashboard URL printed in your terminal — both `dashboard-server` (pure SignalR backend) and `wasm-web-client` (clickable WASM dashboard) stay **Running (Healthy)**.
2. Click the **`wasm-web-client`** HTTP URL to launch the live WebAssembly dashboard at `/`.
3. Switch between **JSON** and **MessagePack (Binary)**, click **Invoke GetSnapshot**, send a **Ping** RPC, or broadcast a message across open browser tabs.
