---
title: Architecture
description: The six-crate virtual Cargo workspace, dependency DAG, runtime-free wire protocol, Sans-I/O server core, wasm32 target isolation, and client connection pipeline.
group: Project
order: 10
---

`dXn.SignalR` is a pure virtual Cargo workspace of six lockstep crates (`publish = false`, released under git tags `vX.Y.Z`) sharing one runtime-free SignalR wire protocol across native Tokio clients, browser WebAssembly clients, Tokio/Axum/Hyper servers, and Cloudflare Durable Objects.

## Six-crate dependency DAG

```mermaid
flowchart TB
  Proto["dxn-signalr-protocol\nZero runtime deps"]
  Client["dxn-signalr-client\nTokio native + Browser WASM"]
  Macros["dxn-signalr-macros\nProc-macros"]
  Server["dxn-signalr-server\nSans-I/O server core"]
  Tokio["dxn-signalr-server-tokio\nTokio / Hyper / Axum / rustls"]
  CF["dxn-signalr-cloudflare\nWorkers & SQLite DO"]

  Proto --> Client
  Proto --> Server
  Macros -.-> Server
  Server --> Tokio
  Server --> CF
```

| Crate | Responsibility | Runtime dependencies |
|---|---|---|
| `dxn-signalr-protocol` | Bidirectional JSON & MessagePack codecs, `TextRecords`/`BinaryRecords` framing, handshake, `/negotiate` v0/v1, `StatefulMessageBuffer`, `LivenessTracker`, `MaybeSend`/`BoxFuture`. | None (`deny(unwrap_used, expect_used, panic, indexing_slicing)` outside tests). |
| `dxn-signalr-client` | Cross-platform client (`SignalRClient`, `ConnectionConfiguration`, WebSockets/SSE/Long Polling, reconnection, stateful reconnect, proxies, rustls TLS). | Native: Tokio, Hyper, tokio-websockets, rustls. Browser `wasm32`: `web-sys`, `gloo-net`, `gloo-timers`. |
| `dxn-signalr-macros` | Procedural macros `#[hub]`, `#[hub_method("...")]`, `#[authorize]`, `#[allow_anonymous]`, `#[hub_client]`. | Proc-macro only (`syn`, `quote`, `proc-macro2`). |
| `dxn-signalr-server` | Runtime-agnostic ASP.NET Core SignalR server core: Sans-I/O `ConnectionMachine`, `Hub`, `HubBuilder`, `DefaultHubDispatcher`, `DefaultHubLifetimeManager`, `HubFilter`, `StreamTracker`, `ClientResultsManager`, `ServerMessageBuffer`, authorization. | None (compiles identically on native and `wasm32-unknown-unknown`). |
| `dxn-signalr-server-tokio` | Native HTTP Connections host: `HttpConnectionDispatcher`, `HttpConnectionManager`, WebSockets (HTTP/1.1 + HTTP/2 RFC 8441), SSE, Long Polling, `/negotiate`, `/refresh`, `SignalRRouterExt`, `SignalRHyperService`, optional `rustls` TLS. | Tokio, Hyper, tokio-websockets, optional Axum (`axum`), optional rustls (`tls`). |
| `dxn-signalr-cloudflare` | Cloudflare Workers & SQLite Durable Objects adapter: `EdgeWorkerRouter`, `ShardRouter`, HMAC-SHA256 `/negotiate`, `SignalRHubDoCore`, WebSocket Hibernation attachments + SQLite spill, `MultiplexedAlarmScheduler`, `CloudflareHubContext`, `SignalRCoordinatorCore`. | `wasm32`: `worker`, `wasm-bindgen`, `js-sys`. Native tests: in-memory `rusqlite` via `MockDoHost`. |

## Two architectural boundaries

1. **Sans-I/O server core (`dxn-signalr-server`):** Wire protocol state transitions live in `ConnectionMachine` and `step_connection`, producing deterministic `ServerAction` values and a serializable `ConnectionSnapshot`. Native Tokio keeps `ConnectionSnapshot` in RAM; Cloudflare Durable Objects persist it into `ws.serialize_attachment()` so the DO can hibernate between frames. See [Sans-I/O and parity](../server/sans-io-and-parity.md) and [Hibernation and storage](../cloudflare/hibernation-and-storage.md).
2. **Strict `wasm32` isolation:** Browser WebAssembly (`dxn-signalr-client` using `web-sys`/`gloo`) and Cloudflare Workers WebAssembly (`dxn-signalr-cloudflare` using `worker`) are separate crates with disjoint runtime dependencies. `dxn-signalr-protocol` and `dxn-signalr-server` compile cleanly for `wasm32-unknown-unknown` with zero browser or Workers bindings.

## Client connection pipeline

```mermaid
flowchart TB
  Config["ConnectionConfiguration\nValidate + TLS + Runtime"] --> Neg["Negotiation\nPOST /negotiate + Redirects"]
  Neg --> Transport["Transport\nWebSockets / SSE / Long Polling"]
  Transport --> Recv["Receiver Task\nSingle-pass codec decode"]
  Transport --> Write["Writer Task (native)\nAcks first, coalesced <= 64 KiB"]
  Recv --> Actions["Action Storage\nPending invokes & streams"]
  Recv --> Callbacks["CallbackRegistry\nServer-to-client calls"]
```

- **Single-pass wire codec:** Inbound records are split without copying (`0x1E` for JSON, varint length prefix for MessagePack). Envelope decode leaves argument payloads undecoded until the awaiting call or callback deserializes directly into the caller's target type.
- **No panics on peer input:** The protocol, negotiation, handshake, stateful buffer, reconnect lifecycle, and transport modules deny `unwrap`, `expect`, `panic!`, and unchecked indexing outside tests.
- **Lifecycle state machine:** Every start and reconnect run owns a generation token so superseded attempts and stale socket drops can never race against a newer connection or local close.

Next: [Performance](./performance.md), [Testing and CI](./testing.md), or [Releases](./releasing.md).
