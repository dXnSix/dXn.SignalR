# 04 — Resilient Stateful Reconnect Workbench

Full-stack resilience and fault-injection workbench with a clean Aspire separation between the pure SignalR backend API (`resilient-server`) and the live Rust `dxn-signalr-client` app (`resilient-client`) hosting its own interactive dark-mode workbench.

## Demonstrated Features

- Clean client/server separation in Aspire: `resilient-server` is a pure SignalR backend API (`GET /` returns JSON service metadata; `/resilient` and `/standard` host `ResilientHub` behind an abortable TCP wrapper), while `resilient-client` hosts the interactive workbench at its own clickable `http://localhost:<port>` endpoint
- `StatefulReconnectConfig::new(256 * 1024)` for zero-message-loss message buffering and replay
- `DefaultRetryPolicy` (`0s, 2s, 10s, 30s`) on `/resilient` and custom `ReconnectionPolicy` (`BoundedBackoffPolicy::next_retry_delay_with(&RetryContext)`) on `/standard`
- Lifecycle hooks: `on_reconnecting`, `on_reconnected`, and `on_closed` streamed live to the UI via SSE (`/events`)
- Interactive `client.pause().await` and `client.resume().await` buttons executing directly on the live Rust `dxn-signalr-client`
- Abrupt TCP socket sever (`SimulateNetworkDrop`) comparing `/resilient` (same `ConnectionId`, zero loss) vs `/standard` (fresh `ConnectionId`) alongside a background Rust peer running periodic resilience cycles (pass `--once` for one-shot verification)

## Run with Aspire

```bash
cd examples/client/04-resilient-stateful-reconnect
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal — both `resilient-server` (pure SignalR backend) and `resilient-client` (interactive Rust client UI) stay **Running (Healthy)**.
2. Click the **`resilient-client`** HTTP URL to open the **Stateful Reconnect & Fault-Injection Workbench** at `/`.
3. Try these interactive controls in your browser (all executed live by Rust `dxn-signalr-client`):
   - Click **Pause (`client.pause()`)** and **Resume (`client.resume()`)** to exercise mobile background/foreground transitions while preserving the same `ConnectionId`.
   - On `/resilient`, click **Schedule 5 Events + Force TCP Drop** and watch all 5 events replay in order with `0` sequence gaps and an **identical `ConnectionId`**.
   - Disconnect, switch the hub selector to `/standard`, reconnect, and click **Force TCP Drop Now** to observe the custom `BoundedBackoffPolicy` negotiating a fresh `ConnectionId`.
   - Watch the right-hand **Background Rust Peer Resilience Feed** log ongoing cycles from the second Rust client.
