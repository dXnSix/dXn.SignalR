# Client documentation (`dxn-signalr-client`)

`dxn-signalr-client` is the cross-platform ASP.NET Core SignalR client for Rust: native Tokio
targets (Windows, Linux, macOS, Android, iOS) and browser WebAssembly (`wasm32-unknown-unknown`),
supporting WebSockets, Server-Sent Events, and Long Polling over JSON and MessagePack.

## Chapters

### Part I: Using the client

1. [Getting started](01-getting-started.md): installation, Cargo features, toolchain, and a first
   connection on native and in the browser.
2. [Connecting](02-connecting.md): endpoints, authentication, negotiation, transports, proxies,
   HTTP versions, and the complete `ConnectionConfiguration` reference.
3. [Calling the hub](03-calling-the-hub.md): `invoke`, `send`, server streams, client-to-server
   upload streams, arguments, return types, cancellation, and concurrency.
4. [Server-to-client calls](04-server-callbacks.md): `register`, `register_async`, `register_typed`,
   `InvocationContext`, client results, and unregistering.
5. [Hub protocols and serialization](05-hub-protocols.md): JSON and MessagePack, and how to match
   Rust and .NET types on the wire.

### Part II: Connection management

6. [Connection lifecycle](06-connection-lifecycle.md): `new`/`start`/`stop`, `ConnectionStatus`,
   keep-alive and timeouts, `pause`/`resume`, clones, and disconnecting.
7. [Reconnection](07-reconnection.md): retry policies, automatic and manual reconnection, and
   stateful reconnect with replay.
8. [TLS](08-tls.md): rustls features, certificate verifiers, crypto providers, private CAs, client
   certificates, and `with_tls_config_hook`.

### Part III: Platforms and interoperability

9. [Platforms](09-platforms.md): native runtime ownership, browsers, Web Workers, multithreaded
   WASM, Android, and iOS.
10. [Server setup](10-server-setup.md): configuring ASP.NET Core, Rust Tokio
    (`dxn-signalr-server-tokio`), or Cloudflare Durable Objects (`dxn-signalr-cloudflare`) servers
    for each client feature.
11. [Errors and logging](11-errors-and-logging.md): `Error`, `ErrorKind`, common failures, and
    diagnostics.
12. [Limitations](12-limitations.md): what the client does not do, behavior with caveats, and what
    tests do not cover.

## Conventions

- Examples import from the crate root (`use dxn_signalr_client::...`); every public type is exported
  there. Short snippets use `?` and `.await`, so they assume an enclosing `async fn` that returns
  `Result<_, Box<dyn std::error::Error>>`. Native code runs inside a Tokio runtime
  (`#[tokio::main]`), browser code inside `wasm_bindgen_futures::spawn_local`. Snippets that use
  `client` without creating it assume a `SignalRClient` from an earlier example, declared
  `let mut client` where a method takes `&mut self`.
- Configuration methods take `&mut self` and return `&ConnectionConfiguration`, so call them as
  separate statements inside the `connect_with` or `new` closure instead of chaining them.
- "Native" means every non-WASM target (Windows, Linux, macOS, Android, iOS). "Browser" means
  `wasm32-unknown-unknown`, the only supported WebAssembly target.

## Related guides

- [Runnable client examples](../examples/01-client-examples.md) and the [22-example catalog](../examples/README.md)
- [Rust SignalR server guide](../server/README.md)
- [Cloudflare Workers & Durable Objects guide](../cloudflare/README.md)
- [Workspace architecture](../architecture.md) and [Testing and CI](../testing.md)
- [Documentation index](../README.md)
