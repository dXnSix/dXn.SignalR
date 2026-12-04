# dXn.SignalR documentation

This is the technical documentation for `dXn.SignalR`, a 6-crate Rust workspace for full-stack
ASP.NET Core SignalR (`dxn-signalr-protocol`, `dxn-signalr-client`, `dxn-signalr-macros`,
`dxn-signalr-server`, `dxn-signalr-server-tokio`, and `dxn-signalr-cloudflare`). The
[repository README](../README.md) gives a short overview.

Documentation is organized into four focused sections — **Client**, **Server**,
**Cloudflare Durable Objects**, and **Runnable Examples** — alongside shared workspace guides.

## Shared / Workspace

| Guide | Covers |
|---|---|
| [Architecture](architecture.md) | 6-crate virtual workspace layout, dependency DAG, `dxn-signalr-protocol` wire layer, Sans-I/O separation, `wasm32` browser vs Cloudflare Workers isolation, client internals, and measured performance. |
| [Testing and CI](testing.md) | Unit and property tests, 797-test upstream ASP.NET Core parity manifest, Aspire multi-server bidirectional E2E (`DXN_SIGNALR_E2E_SERVERS`), Cloudflare `MockDoHost` + Vitest `workerd`, benchmarks, and static contracts. |
| [Releasing](releasing.md) | Lockstep workspace release tags (`vX.Y.Z`), `release-plz` and release pull requests, the 1.x policy, `RELEASE_PLZ_TOKEN`, and the by-hand fallback. |

## Client (`docs/client/`)

Start at the [Client overview](client/README.md) (`dxn-signalr-client` for native Tokio and browser
WebAssembly):

| Chapter | Covers |
|---|---|
| [01. Getting started](client/01-getting-started.md) | Installation, Cargo features, toolchain, and a first connection on native and in the browser. |
| [02. Connecting](client/02-connecting.md) | Endpoints, authentication, negotiation, WebSockets/SSE/Long Polling, proxies, HTTP/2 & HTTP/3, and `ConnectionConfiguration`. |
| [03. Calling the hub](client/03-calling-the-hub.md) | `invoke`, `send`, server streams, client-to-server upload streams, arguments, cancellation, and concurrency. |
| [04. Server-to-client calls](client/04-server-callbacks.md) | `register`, `register_async`, `register_typed`, `InvocationContext`, client results, and unregistering. |
| [05. Hub protocols and serialization](client/05-hub-protocols.md) | JSON and MessagePack, and matching Rust and .NET types on the wire. |
| [06. Connection lifecycle](client/06-connection-lifecycle.md) | `new`/`start`/`stop`, `ConnectionStatus`, keep-alive and timeouts, `pause`/`resume`, clones, and disconnecting. |
| [07. Reconnection](client/07-reconnection.md) | Retry policies, automatic and manual reconnection, and stateful reconnect with replay. |
| [08. TLS](client/08-tls.md) | rustls features, certificate verifiers, crypto providers, private CAs, client certificates, and `with_tls_config_hook`. |
| [09. Platforms](client/09-platforms.md) | Native runtime ownership, browsers, Web Workers, multithreaded WASM, Android, and iOS. |
| [10. Server setup](client/10-server-setup.md) | Configuring ASP.NET Core, Rust Tokio, or Cloudflare Durable Objects servers for each client feature. |
| [11. Errors and logging](client/11-errors-and-logging.md) | `Error`, `ErrorKind`, common failures, and diagnostics. |
| [12. Limitations](client/12-limitations.md) | What the client does not do, behavior with caveats, and areas not covered by tests. |

## Server (`docs/server/`)

Start at the [Server overview](server/README.md) (`dxn-signalr-server`, `dxn-signalr-macros`,
`dxn-signalr-server-tokio`):

| Chapter | Covers |
|---|---|
| [01. Getting started](server/01-getting-started.md) | Quickstart with `#[hub]`/`#[hub_client]` macros vs macro-free `HubBuilder` and Axum/Hyper mounting. |
| [02. Hubs and dispatch](server/02-hubs-and-dispatch.md) | `Hub`, `HubCallerContext`, `HubClients`/`HubCallerClients`, `GroupManager`, `HubContext`/`TypedHubContext`, `HubActivator`, `HubOptions`, `DefaultHubLifetimeManager`, and `SerializedHubMessage`. |
| [03. Macros and typed clients](server/03-macros-and-typed-clients.md) | `#[hub]`, `#[hub_method("...")]`, `#[authorize]`, `#[allow_anonymous]`, and `#[hub_client]` strongly-typed proxies. |
| [04. Streaming and client results](server/04-streaming-and-client-results.md) | Server-to-client `ServerStream`, client-to-server upload streaming (`ClientStreamReceiver`, `StreamTracker`, `dispatch_action_owned`), and server-to-client `SingleClientProxy::invoke_core`. |
| [05. Filters and authorization](server/05-filters-and-authorization.md) | `HubFilter` middleware chain, `AuthorizePolicy`/`HubAuthorizationService`, claims principal identity binding, and `POST /refresh`. |
| [06. Transports and Tokio host](server/06-transports-and-tokio-host.md) | `HttpConnectionDispatcher`, `HttpConnectionDispatcherOptions`, WebSockets (HTTP/1.1 + HTTP/2 RFC 8441), SSE, Long Polling, Stateful Reconnect, `SignalRRouterExt`, `SignalRHyperService`, and `tls`. |
| [07. Sans-I/O and parity](server/07-sans-io-and-parity.md) | Pure Sans-I/O `ConnectionMachine` (`ConnectionSnapshot`, `RawFrame`, `ServerAction`), custom runtime adapters (`FrameSink`, `GroupStore`, `Clock`, `TimerScheduler`), 797-test ASP.NET Core parity suite, and 23-test `ScaleoutHubLifetimeManagerTests`. |

## Cloudflare Durable Objects (`docs/cloudflare/`)

Start at the [Cloudflare overview](cloudflare/README.md) (`dxn-signalr-cloudflare`):

| Chapter | Covers |
|---|---|
| [01. Getting started](cloudflare/01-getting-started.md) | Crate setup, `worker-build`, `wrangler.toml` with `[[migrations]] new_sqlite_classes`, and Edge Worker + `SignalRHubDO` quickstart. |
| [02. Hibernation and storage](cloudflare/02-hibernation-and-storage.md) | WebSockets-only `/negotiate`, immutable `cid:`/`uid:` tags, 16 KiB `ConnectionSnapshot` attachments with SQLite `signalr_connection_items` spill, `signalr_groups` + orphan reconciliation, and single multiplexed DO alarm (`signalr_timers`). |
| [03. Ping, streaming, and client results](cloudflare/03-ping-streaming-and-client-results.md) | Zero-wake edge JSON ping auto-response (`{"type":6}\x1e`), zero-allocation MessagePack ping `[0x02, 0x91, 0x06]` fast-path, streaming (`wait_until`, durable upload buffering), and hibernation-safe `InvokeAsync`. |
| [04. Sharding and HubContext](cloudflare/04-sharding-and-hub-context.md) | `ShardRouter` strategies, HMAC-SHA256 stateless `/negotiate` tokens, auth & `X-SignalR-*` sanitization, blocking `/__dispatch`, external `CloudflareHubContext`, and `SignalRCoordinatorDO` global fan-out. |
| [05. Testing and deployment](cloudflare/05-testing-and-deployment.md) | Tier 1 `MockDoHost` (`simulate_hibernation()`, 23/23 `ScaleoutHubLifetimeManagerTests`), Tier 2 Vitest `workerd`, Tier 3 Aspire `wrangler dev` E2E, and production deployment checklist. |

## Runnable Examples (`docs/examples/`)

Start at the [Examples catalog](examples/README.md) (or browse [`examples/`](../examples/README.md))
for **22 runnable Aspire-orchestrated example projects**:

| Guide | Covers |
|---|---|
| [01. Client examples](examples/01-client-examples.md) | 6 native & browser WASM `dxn-signalr-client` examples (`examples/client/01`–`06`). |
| [02. Server examples](examples/02-server-examples.md) | 6 Tokio/Hyper/Axum `dxn-signalr-server` examples (`examples/server/01`–`06`). |
| [03. Cloudflare DO examples](examples/03-cloudflare-do-examples.md) | 6 standard Rust SQLite Durable Objects `dxn-signalr-cloudflare` examples (`examples/cloudflare-do/01`–`06`). |
| [04. Cloudflare Actors examples](examples/04-cloudflare-actors-examples.md) | 4 `@cloudflare/actors` & hybrid Rust DO examples (`examples/cloudflare-actors/01`–`04`). |
