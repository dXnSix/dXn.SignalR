---
title: Client examples
description: Six interactive Aspire-orchestrated applications demonstrating dxn-signalr-client across JSON, MessagePack, streaming, stateful reconnect, custom TLS/auth, and browser WASM.
group: Example Tracks
order: 20
---

Six full-stack interactive applications under `examples/client/` demonstrate `dxn-signalr-client` on native Tokio and browser WebAssembly. In each example, the backend resource (`*-server`) is a pure SignalR API while the client resource (`*-client` or `wasm-web-client`) exposes its own clickable Aspire URL where every UI action runs real Rust `dxn-signalr-client` calls.

## Matrix

| # | Directory | Protocol / Target | Interactive client highlights |
|---|---|---|---|
| 01 | `01-basic-chat-cli` | JSON · Native Tokio | Live multi-user chat with second Rust peer `rust-bot`, `CallbackHandler::unregister` toggle, `ErrorKind::Hub` trigger. |
| 02 | `02-messagepack-telemetry` | MessagePack · Native Tokio | Live SVG CPU sparkline, `IngestBatch`, `PushSample`, `SetAlertThreshold`, PascalCase & camelCase DTOs. |
| 03 | `03-streaming-and-uploads` | JSON · Native Tokio | `enumerate_with_args` + mid-stream drop (`CancelInvocation`), `ArgumentConfiguration::stream` chunked upload, bidirectional `ApproveOrder` `ClientResult`. |
| 04 | `04-resilient-stateful-reconnect` | JSON · Native Tokio | `pause()`/`resume()`, `/resilient` Stateful Reconnect TCP-drop 5-event replay (identical `ConnectionId`), `/standard` custom `BoundedBackoffPolicy`. |
| 05 | `05-auth-tls-and-headers` | JSON · HTTPS/WSS Native | Ephemeral ECDSA P-256 CA, `tls-webpki-roots` + `with_additional_root_certificates_pem`, `with_access_token_factory` rotation, `skip_negotiation()` direct `wss://`, `401` probes. |
| 06 | `06-browser-wasm-dashboard` | JSON & MessagePack · Browser WASM | Compiled Rust `dxn-signalr-client` WASM (`cdylib`, zero Tokio), live JSON/MessagePack toggle, `web-sys` DOM updates, cross-origin CORS hub. |

## 01 — Basic chat (`01-basic-chat-cli`)

```bash
cd examples/client/01-basic-chat-cli
aspire run
```

Click **`chat-client`** in the Aspire Dashboard to chat live with `rust-bot` (`/stats`, `/ping`, `/whoami`, `/help`), send `send_with_args` and `invoke_with_args` calls, toggle `CallbackHandler::unregister()` on `ReceiveMessage`, and trigger `ErrorKind::Hub` moderation errors. See [Calling the hub](../client/calling-the-hub.md) and [Server-to-client calls](../client/server-callbacks.md).

## 02 — MessagePack telemetry (`02-messagepack-telemetry`)

```bash
cd examples/client/02-messagepack-telemetry
aspire run
```

Click **`telemetry-client`** to drive `with_messagepack_protocol()` (`features = ["messagepack"]`), watch live binary telemetry stream over `TelemetryUpdate` / `MetricAlert`, invoke `IngestBatch`, push single samples, and adjust alert thresholds. See [Hub protocols](../client/hub-protocols.md).

## 03 — Streaming and uploads (`03-streaming-and-uploads`)

```bash
cd examples/client/03-streaming-and-uploads
aspire run
```

Click **`streaming-client`** to start `enumerate_with_args::<PriceTick>` and cancel mid-stream by dropping `ManualStream`, upload sensor chunks via `ArgumentConfiguration::stream`, and answer server-to-client `ApproveOrder` calls with `ctx.complete(decision)` or the autonomous Rust risk worker.

## 04 — Resilient stateful reconnect (`04-resilient-stateful-reconnect`)

```bash
cd examples/client/04-resilient-stateful-reconnect
aspire run
```

Click **`resilient-client`** to test `client.pause()`/`client.resume()`, sever TCP mid-burst on `/resilient` and watch `StatefulReconnectConfig` replay all 5 events with zero gaps and the same `ConnectionId`, or switch to `/standard` to observe `BoundedBackoffPolicy` negotiating a fresh connection. See [Reconnection](../client/reconnection.md).

## 05 — Auth, TLS, and headers (`05-auth-tls-and-headers`)

```bash
cd examples/client/05-auth-tls-and-headers
aspire run
```

AppHost generates an ephemeral ECDSA P-256 CA and `localhost` cert into `artifacts-temp/examples-tls/`. Click **`security-client`** to connect over HTTPS/WSS with custom headers, rotate Bearer tokens through `with_access_token_factory`, toggle `skip_negotiation()`, and probe `401` rejections and role-gated hub methods. See [Authentication](../client/authentication.md) and [TLS](../client/tls.md).

## 06 — Browser WASM dashboard (`06-browser-wasm-dashboard`)

```bash
rustup target add wasm32-unknown-unknown
cd examples/client/06-browser-wasm-dashboard
aspire run
```

AppHost auto-provisions `wasm-bindgen-cli`, builds `client` for `wasm32-unknown-unknown`, starts `dashboard-server` with CORS, and launches `wasm-web-client`. Open **`wasm-web-client`** to switch live between JSON and MessagePack in compiled Rust WASM (zero JavaScript SignalR SDK). See [Browser and WebAssembly](../client/browser.md).

Next: [Server examples](./server-examples.md) or [Client getting started](../client/getting-started.md).
