# 06 — Browser WASM Live Dashboard

Demonstrates `dxn-signalr-client` compiled to browser WebAssembly (`wasm32-unknown-unknown`, `cdylib`) with zero Tokio dependencies, browser WebSockets, both JSON and MessagePack hub protocols, and live DOM updates via `web-sys`.

## Demonstrated Features

- `dxn-signalr-client` on `wasm32-unknown-unknown` with `features = ["messagepack"]` and zero Tokio
- Automatic `wasm-bindgen` toolchain provisioning into `artifacts-temp/tools/wasm-bindgen/` by Aspire
- Switching between JSON and MessagePack live in the browser UI
- Typed server-to-client callbacks (`ReceiveMetric`, `ReceiveEvent`) rendered directly into the DOM via `web-sys`
- Client-to-server `invoke_with_args("Ping", ...)` and graceful `stop().await`

## Run with Aspire

```bash
cd examples/client/06-browser-wasm-dashboard
aspire run
```

Open the Aspire Dashboard URL printed in the terminal, then click the `dashboard-server` HTTP endpoint to launch the live WebAssembly dashboard in your browser.
