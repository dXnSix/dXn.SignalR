# Server documentation (`dxn-signalr-server` & `dxn-signalr-server-tokio`)

`dxn-signalr-server`, `dxn-signalr-macros`, and `dxn-signalr-server-tokio` provide a complete
ASP.NET Core SignalR server implementation in Rust with full wire compatibility for the official
`.NET` `Microsoft.AspNetCore.SignalR.Client`, `@microsoft/signalr` (JavaScript/TypeScript), and
`dxn-signalr-client`.

## Crate split

| Crate | Purpose | Runtime dependencies |
|---|---|---|
| `dxn-signalr-protocol` | Shared wire codecs (JSON & MessagePack), framing, handshake, `/negotiate` v0/v1, stateful reconnect buffer, liveness | None (compiles on native and `wasm32-unknown-unknown`) |
| `dxn-signalr-server` | Runtime-agnostic server core: Sans-I/O `ConnectionMachine`, `Hub`, `HubBuilder`, `DefaultHubDispatcher`, `DefaultHubLifetimeManager`, `HubFilter`, streaming, client results, authorization | None (compiles on native and `wasm32-unknown-unknown`) |
| `dxn-signalr-macros` | Optional procedural macros (`#[hub]`, `#[hub_method("...")]`, `#[hub_client]`) re-exported by `dxn-signalr-server`'s default `macros` feature | Proc-macro only |
| `dxn-signalr-server-tokio` | Native Tokio/Hyper/Axum HTTP Connections host: WebSockets (HTTP/1.1 Upgrade & HTTP/2 RFC 8441 Extended CONNECT), SSE, Long Polling, `/negotiate`, `/refresh`, optional `rustls` TLS | Tokio, Hyper, optional Axum (`axum`), optional `rustls` (`tls`) |

## Chapters

1. [Getting started](01-getting-started.md): installation, Cargo features, defining hubs with
   `#[hub]`/`#[hub_client]` vs macro-free `HubBuilder`, and mounting on Axum or raw Hyper.
2. [Hubs and dispatch](02-hubs-and-dispatch.md): `Hub` lifecycle hooks, `HubCallerContext`,
   `HubClients`/`HubCallerClients`, `GroupManager`, `HubContext`/`TypedHubContext`, `HubActivator`,
   `HubOptions` defaults, `DefaultHubLifetimeManager`, and `SerializedHubMessage`.
3. [Macros and typed clients](03-macros-and-typed-clients.md): `#[hub]`, `#[hub_method("...")]`,
   `#[authorize]`, `#[allow_anonymous]`, parameter injection, and `#[hub_client]` strongly-typed
   proxies.
4. [Streaming and client results](04-streaming-and-client-results.md): server-to-client
   `ServerStream`, client-to-server upload streaming (`ClientStreamReceiver`, `StreamTracker`,
   `dispatch_action_owned`), and server-to-client `SingleClientProxy::invoke_core`.
5. [Filters and authorization](05-filters-and-authorization.md): `HubFilter` middleware chain,
   `AuthorizePolicy`/`HubAuthorizationService`, claims principal identity binding, and
   `POST /refresh` authentication refresh.
6. [Transports and Tokio host](06-transports-and-tokio-host.md): `HttpConnectionDispatcher`,
   `HttpConnectionDispatcherOptions`, WebSockets (HTTP/1.1 + HTTP/2 RFC 8441), SSE, Long Polling,
   Stateful Reconnect, `SignalRRouterExt`, `SignalRHyperService`, and `tls`.
7. [Sans-I/O and parity](07-sans-io-and-parity.md): pure Sans-I/O `ConnectionMachine`
   (`ConnectionSnapshot`, `RawFrame`, `ServerAction`), custom runtime adapters (`FrameSink`,
   `GroupStore`, `Clock`, `TimerScheduler`), the 797-test upstream ASP.NET Core parity suite, and
   the 23-test `ScaleoutHubLifetimeManagerTests` specification.

## Related guides

- [Runnable server examples](../examples/02-server-examples.md) and the [22-example catalog](../examples/README.md)
- [Cloudflare Workers & Durable Objects adapter](../cloudflare/README.md) (runs the exact same `dxn-signalr-server` hubs on Cloudflare Durable Objects)
- [Client documentation](../client/README.md)
- [Workspace architecture](../architecture.md) and [Testing and CI](../testing.md)
- [Documentation index](../README.md)
