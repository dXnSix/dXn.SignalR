---
name: dxn-signalr
description: Use, integrate, change, and validate dXn.SignalR (`dxn-signalr-client`, `dxn-signalr-protocol`, `dxn-signalr-macros`, `dxn-signalr-server`, `dxn-signalr-server-tokio`, and `dxn-signalr-cloudflare`), the full-stack ASP.NET Core SignalR client, server, and Cloudflare Durable Objects workspace for native Tokio (Windows, Linux, macOS, Android, iOS), browser WebAssembly, and Cloudflare Workers. Use for adding dependencies and Cargo features, connecting clients, invoke/send/streams, callbacks and client results, JSON vs MessagePack, reconnection and stateful reconnect, rustls TLS, building Rust SignalR hubs (`#[hub]`, `#[hub_client]`, `HubBuilder`, Axum/Hyper), deploying Cloudflare Durable Objects hubs with WebSocket Hibernation, and running Aspire multi-server bidirectional E2E validation (`DXN_SIGNALR_E2E_SERVERS`).
---

# dxn-signalr

Inspect the affected current source first; it is the source of truth (`crates/dxn-signalr-client/src/`,
re-exported from `crates/dxn-signalr-client/src/lib.rs`, and `crates/dxn-signalr-protocol/src/`).
Select the reference matching the task, then follow additional links only for a concrete need. Paths
below are relative to this skill; commands run from the repository root. The long-form documentation
is in [`docs/`](../../../docs/README.md). Every Rust example in the README and `docs/` must compile:
`crates/dxn-signalr-client/tests/documentation_examples.rs` checks `README.md`, `docs/*.md`, and
`docs/client/*.md`; `tests/rust-test-server/tests/documentation_examples.rs` checks
`docs/server/*.md`; and `crates/dxn-signalr-cloudflare/tests/documentation_examples.rs` checks
`docs/cloudflare/*.md`. Examples in these references may be fragments that assume a `client` in
scope.

The workspace contains six lockstep crates (`dxn-signalr-protocol`, `dxn-signalr-client`,
`dxn-signalr-macros`, `dxn-signalr-server`, `dxn-signalr-server-tokio`, and
`dxn-signalr-cloudflare`) released under one git tag `vX.Y.Z` (not on crates.io or any registry),
so consumers pin a release tag
(`dxn-signalr-client = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.2.0" }`; see
[releasing](../../../docs/releasing.md)). One client API covers native Tokio targets and browser
`wasm32-unknown-unknown`; WASI and other `wasm32` targets do not compile. The transports are
WebSockets, Server-Sent Events and Long Polling (Cloudflare Durable Objects advertises WebSockets
only by default for hibernation).

## Reference Router

| Task | Reference |
|---|---|
| Add the dependency, features, connect, endpoint, auth, negotiation, configuration options | [Setup and connection](references/setup-and-connection.md) |
| `invoke`, `send`, `enumerate`, arguments, result types, stream cancellation, concurrency | [Calls and streams](references/calls-and-streams.md) |
| `register`, `InvocationContext`, client results, unregistering | [Callbacks](references/callbacks.md) |
| JSON vs MessagePack, Serde names, .NET DTO attributes, value conversion | [Protocols and serialization](references/protocols-and-serialization.md) |
| `new`/`start`/`stop`/restart, `status()`, `connection_id()`, `on_closed`/`on_reconnecting`/`on_reconnected`, timeouts, `pause`/`resume`, clones, `disconnect` | [Lifecycle](references/lifecycle.md) |
| Retry policies, `DisconnectionHandler`, ordinary vs stateful reconnect | [Reconnection](references/reconnection.md) |
| rustls features, verifiers, providers, extra PEM roots | [TLS](references/tls.md) |
| Native runtime ownership, browsers, Web Workers, threaded WASM, Android, iOS | [Platforms](references/platforms.md) |
| What the ASP.NET Core hub must enable | [Server setup](references/server-setup.md) |
| Building a Rust SignalR server (`#[hub]`, `#[hub_client]`, `HubBuilder`, Axum/Hyper) | [SignalR server](../../../docs/server/README.md) |
| Hosting hubs on Cloudflare Workers & SQLite Durable Objects | [Cloudflare Durable Objects](../../../docs/cloudflare/README.md) |
| Runnable Aspire-orchestrated example projects (22 client, server, Cloudflare DO & Actors demos) | [Runnable examples](../../../docs/examples/README.md) |
| Error messages, logging, known limitations | [Troubleshooting](references/troubleshooting.md) |
| Changing the crate: architecture, invariants, tests, Aspire end-to-end cells | [Maintaining](references/maintaining.md) |

## Usage Rules

- Configuration methods return `&ConnectionConfiguration`, so they do not chain: one statement per
  option inside the `connect_with` closure.
- The default endpoint is secure (`https`/`wss`, default port). Development servers need
  `unsecure()` and `with_port(...)`.
- `ReconnectionConfig::default()` never reconnects. Opt in with
  `ReconnectionConfig { policy: Arc::new(DefaultRetryPolicy) }` or another policy.
- Native `connect` needs a Tokio runtime: call it inside one, or pass `with_runtime_handle`.
- In browsers use Bearer tokens (sent as `access_token`); Basic credentials reach only negotiate.
- Build with `SignalRClient::new`, register callbacks and lifecycle hooks, then `start().await`
  (`connect_with` is both at once and can miss messages the hub sends on connect).
- Import `CallbackHandler` to call `unregister()`. `disconnect()`/`stop().await` stop the connection
  for every handle (like .NET `StopAsync`); `start()` restarts it. Dropping the last handle closes
  it (registered callbacks and hooks do not count; an open stream does until it is dropped). Capture `client.downgrade()` in callbacks and
  hooks, never a `SignalRClient` clone (reference cycle).
- Import `futures::StreamExt` to iterate `ManualStream`; check `error()` after it ends; drop it to
  cancel the server stream.
- Match wire names on both sides: `#[serde(rename_all = "camelCase")]` in Rust, and for
  MessagePack `[MessagePackObject]` with string `[Key("camelName")]` in .NET.

## Change Constraints

- Preserve the public surface and exported names; the crates stay general network libraries with no
  UI framework coupling.
- Keep native and browser behavior aligned; prove behavior changes on both, with JSON and
  MessagePack.
- Test only what you change: add a focused test group beside the changed code (or a new end-to-end
  scenario), run it alone, then run the validation list in `AGENTS.md` once before committing.
- Public API or behavior changes update `docs/`, the README examples, and this skill's references
  in the same change.
