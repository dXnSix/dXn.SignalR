# 04 — Resilient Stateful Reconnect

Demonstrates production resilience with `dxn-signalr-client`: stateful reconnect replay, automatic retry policies, lifecycle hooks, and mobile background/foreground `pause()` / `resume()`.

## Demonstrated Features

- `StatefulReconnectConfig::new(256 * 1024)` for zero-message-loss message buffering and replay
- `DefaultRetryPolicy` (`0s, 2s, 10s, 30s`) and a custom `ReconnectionPolicy` implementing `next_retry_delay_with(&RetryContext)`
- Lifecycle hooks: `on_reconnecting`, `on_reconnected`, and `on_closed`
- `client.pause().await` and `client.resume().await` preserving the logical connection ID and replaying messages emitted while paused
- Abrupt transport drop recovery for both stateful (same connection ID) and standard (fresh connection ID) hubs

## Run with Aspire

```bash
cd examples/client/04-resilient-stateful-reconnect
aspire run
```
