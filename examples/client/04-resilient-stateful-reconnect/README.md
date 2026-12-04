# 04 — Resilient Stateful Reconnect Workbench

Full-stack resilience and fault-injection workbench pairing an interactive browser console served at `GET /` with an always-running Rust `dxn-signalr-client` running periodic `pause()`/`resume()` and TCP drop-recovery cycles, orchestrated with .NET Aspire.

## Demonstrated Features

- `StatefulReconnectConfig::new(256 * 1024)` for zero-message-loss message buffering and replay
- `DefaultRetryPolicy` (`0s, 2s, 10s, 30s`) and custom `ReconnectionPolicy` (`next_retry_delay_with(&RetryContext)`)
- Lifecycle hooks: `on_reconnecting`, `on_reconnected`, and `on_closed`
- `client.pause().await` and `client.resume().await` preserving the logical connection ID and replaying messages emitted while paused
- Abrupt TCP socket sever (`SimulateNetworkDrop`) comparing `/resilient` (same `ConnectionId`, zero loss) vs `/standard` (fresh `ConnectionId`)
- Always-running Rust client executing live resilience cycles visible in the browser feed (pass `--once` for one-shot verification)

## Run with Aspire

```bash
cd examples/client/04-resilient-stateful-reconnect
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal — both `resilient-server` and `resilient-client` stay **Running** (green).
2. Click the `resilient-server` HTTP URL to open the **Stateful Reconnect & Fault-Injection Workbench** at `/`.
3. Try these interactive controls in your browser:
   - On `/resilient`, click **Schedule 5 Events + Force TCP Drop** and watch all 5 events replay in order with `0` sequence gaps and an **identical `ConnectionId`**.
   - Switch the hub selector to `/standard`, reconnect, and click **Force TCP Drop Now** to contrast non-stateful reconnect negotiating a fresh `ConnectionId`.
   - Watch the right-hand **Live Rust Client Resilience Feed** log ongoing `pause()`/`resume()` and drop-recovery cycles from `resilient-client`.
