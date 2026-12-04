# dXn.SignalR

[![quality](https://github.com/dXnSix/dXn.SignalR/actions/workflows/quality.yml/badge.svg)](https://github.com/dXnSix/dXn.SignalR/actions/workflows/quality.yml)
[![e2e](https://github.com/dXnSix/dXn.SignalR/actions/workflows/e2e.yml/badge.svg)](https://github.com/dXnSix/dXn.SignalR/actions/workflows/e2e.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Documentation:** https://dxnsix.github.io/dXn.SignalR/

**A full-stack ASP.NET Core SignalR implementation for Rust: client, server, and Cloudflare
Durable Objects.** `dXn.SignalR` provides a cross-platform client (`dxn-signalr-client` for native
Tokio on Windows, Linux, macOS, Android and iOS, plus browser WebAssembly), a runtime-agnostic
SignalR server core (`dxn-signalr-server` + `dxn-signalr-macros`), a native Tokio/Hyper/Axum
server host (`dxn-signalr-server-tokio`), a Cloudflare Workers & Durable Objects hibernation
adapter (`dxn-signalr-cloudflare`), and a shared zero-runtime wire protocol crate
(`dxn-signalr-protocol`).

One protocol layer covers request/response calls, fire-and-forget messages, bidirectional
streaming, server-to-client calls with client results, groups, authentication refresh, and
stateful reconnect over JSON and MessagePack — verified bidirectionally against ASP.NET Core,
the official `.NET` `Microsoft.AspNetCore.SignalR.Client`, and `@microsoft/signalr`.

The workspace has no UI dependency — use any crate from a UI, a game loop, an edge worker, an
Axum service, or a test.

## Highlights

| Area | What you get |
|---|---|
| **Every call style** | `invoke` waits for a typed result, `send` fires and forgets, `enumerate` returns a `Stream` of server items (dropping it cancels the server side), and arguments can stream to the server. `register`, `register_async` and `register_typed` handle server calls, including client results for `InvokeAsync`. |
| **JSON and MessagePack** | Your Serde types travel unchanged on both protocols, and the MessagePack encoder keeps your field names. As in the .NET client, JSON is read case-insensitively, a hub message may span WebSocket messages (`with_maximum_message_size`), and a protocol violation ends the transport so the reconnection policy runs. |
| **Reconnection** | Automatic retry policies (including the official 0/2/10/30 s schedule), manual reconnection through a handler, and ASP.NET Core **stateful reconnect**, which replays unacknowledged messages so in-flight calls survive short drops. |
| **The .NET client's lifecycle** | Build with `new`, register callbacks and the `on_closed`, `on_reconnecting` and `on_reconnected` hooks, then `start`; `stop` closes gracefully. `status()`, `connection_id()`, `pause()`/`resume()` for mobile backgrounding, keep-alive pings, server timeouts, a bounded handshake, and recovery as soon as a suspended app or frozen page runs again. |
| **All three transports** | WebSockets, Server-Sent Events and Long Polling on every target, tried in the server's order with fallback (`with_transports`), or `skip_negotiation()` for a direct WebSocket. |
| **Negotiation and authentication** | Redirects with access tokens (Azure SignalR Service), Bearer and Basic authentication, refreshable tokens (`with_access_token_factory`, asked before every negotiate and WebSocket), and integrated Windows authentication (`with_default_credentials`, `with_credentials`, native). |
| **HTTP as the official clients send it** | The official `User-Agent`, request headers (`with_header`), invocation headers such as W3C `traceparent` (`with_invocation_headers`), a cookie jar for load-balancer affinity (`with_cookie_jar`, native), a hook for every request (`with_request_hook`, native), HTTP/2 as the .NET client negotiates it (`with_http_version`, native), experimental HTTP/3 (`http3` feature), and a connect bound (`with_connect_timeout`, 120 s as .NET). |
| **Proxies** | Native clients use the system proxy by default: the environment variables, WinHTTP, CFNetwork or Android's `ProxySelector`, including auto-config scripts. Explicit HTTP, HTTPS and SOCKS4/5 proxies (`with_proxy`), PAC files (`with_proxy_auto_config`) and `without_proxy()` override it. |
| **Native TLS with rustls** | No OpenSSL. The platform trust store or bundled roots, `ring` or `aws-lc-rs`, per-connection private CAs, client certificates (`with_client_certificate`), and a hook into the rustls configuration (`with_tls_config_hook`). |
| **Rust SignalR server (`dxn-signalr-server-tokio`)** | Full ASP.NET Core SignalR server parity over Axum/Hyper: `#[hub]`/`#[hub_client]` macros and macro-free `HubBuilder`, WebSockets (HTTP/1.1 + HTTP/2 RFC 8441), SSE, Long Polling, Stateful Reconnect, `/refresh`, hub filters, streaming, and client results ([SignalR server](docs/server/README.md)). |
| **Cloudflare Durable Objects (`dxn-signalr-cloudflare`)** | SQLite-backed Durable Objects with WebSocket Hibernation, zero-wake JSON ping auto-response, MessagePack ping fast path, multiplexed alarms, and multi-shard global fan-out ([Cloudflare Durable Objects](docs/cloudflare/README.md)). |
| **Any executor, any browser thread** | Each native connection runs on its own Tokio runtime, so its futures can be awaited from any executor. The browser transport is event-driven, so it runs on the main thread, in Web Workers and in multithreaded (atomics) builds. |
| **Fast** | Measured against the official .NET client in the same run: server streams run at 1.5–2.6× its throughput and fan-in at about 1.4×, while invoke latency and send throughput are on par ([measured performance](docs/architecture.md#measured-performance)). |

## Platform support

| Target | Status |
|---|---|
| Windows, Linux, macOS | Supported, end-to-end tested in CI |
| Android (`aarch64`, `x86_64`) | Supported, end-to-end tested on the x86_64 emulator |
| iOS (device, simulator) | Supported, end-to-end tested on the simulator |
| Browser `wasm32-unknown-unknown`: main thread, Web Workers, multithreaded | Supported (`dxn-signalr-client`), end-to-end tested in Chromium, Firefox and WebKit |
| Cloudflare Workers & Durable Objects (`wasm32-unknown-unknown`) | Supported (`dxn-signalr-cloudflare`), WebSockets with Hibernation & SQLite groups/timers |
| WASI and other `wasm32` targets | Not supported (compile error) |

The transports are WebSockets, Server-Sent Events and Long Polling, as in the official clients. See
[Platforms](docs/client/09-platforms.md) and [Limitations](docs/client/12-limitations.md).

- **Rust:** edition 2021, MSRV **1.97**.
- **Server:** ASP.NET Core SignalR; stateful reconnect needs ASP.NET Core 8 or later.

## Installation

The crate is released as git tags `vX.Y.Z`, not on crates.io or any other registry. Depend on a
release tag, the latest one on the [Releases page](https://github.com/dXnSix/dXn.SignalR/releases):

```toml
[dependencies]
dxn-signalr-client = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["messagepack"] }
```

For a Rust SignalR server or Cloudflare Durable Objects worker, pin the same lockstep release tag:

```toml
[dependencies]
dxn-signalr-server = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["macros", "messagepack"] }
dxn-signalr-server-tokio = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["axum", "messagepack"] }
# Or for Cloudflare Workers & Durable Objects (cdylib):
# dxn-signalr-cloudflare = { git = "https://github.com/dXnSix/dXn.SignalR", tag = "v1.1.1", features = ["messagepack"] }
```

`Cargo.lock` records the tagged commit; to upgrade, change the tag. [Releasing](docs/releasing.md)
explains how releases are cut and versioned.

| Feature | Default | Effect |
|---|---|---|
| `messagepack` | off | The MessagePack hub protocol. |
| `tls-platform-verifier` | on | Native TLS verifies with the operating system's trust store. |
| `tls-webpki-roots` | off | Bundled Mozilla roots, selected per connection with `use_webpki_roots()`. |
| `tls-ring` | on | `ring` crypto provider. |
| `tls-aws-lc-rs` | off | `aws-lc-rs` crypto provider (wins over `ring`). |
| `proxy-pac` | off | Proxy auto-config scripts (`with_proxy_auto_config`), run in the pure-Rust Boa engine. |
| `http3` | off | Experimental HTTP/3 over QUIC (`HttpVersion::Http3`, `Http3Preferred`), native with TLS. |

## A quick tour

The snippets assume an `async fn` that returns `Result<(), Box<dyn std::error::Error>>`, inside a
Tokio runtime natively or `wasm_bindgen_futures::spawn_local` in the browser. Snippets that use
`client` without creating it use the one the first snippet creates.

### Connect and invoke

```rust
use dxn_signalr_client::SignalRClient;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Forecast {
    city: String,
    temperature_c: f64,
}

let mut client = SignalRClient::connect_with("localhost", "weather", |c| {
    c.unsecure();
    c.with_port(5000);
})
.await?;

let forecast: Forecast = client
    .invoke_with_args("GetForecast".to_string(), |args| {
        args.argument("Zagreb");
    })
    .await?;
println!("{}: {} °C", forecast.city, forecast.temperature_c);
```

### Send and receive

```rust
use dxn_signalr_client::CallbackHandler;

let on_message = client.register("ReceiveMessage".to_string(), |ctx| {
    let user: String = ctx.argument(0).unwrap_or_default();
    let text: String = ctx.argument(1).unwrap_or_default();
    println!("{user}: {text}");
});

client
    .send_with_args("Send".to_string(), |args| {
        args.argument("rust").argument("Hello!");
    })
    .await?;

on_message.unregister();
```

### Stream from the server

```rust
use futures::StreamExt;

let mut ticks = client.enumerate::<f64>("Prices".to_string()).await;
while let Some(price) = ticks.next().await {
    println!("{price}");
}
if let Some(error) = ticks.error() {
    eprintln!("stream failed: {error}");
}
```

### Handle errors

Every fallible call returns `dxn_signalr_client::Error`; branch on its `ErrorKind` and structured fields,
never on message text:

```rust
use dxn_signalr_client::ErrorKind;

match client.invoke::<i32>("Total".to_string()).await {
    Ok(total) => println!("{total}"),
    Err(error) if error.kind() == ErrorKind::Hub => {
        eprintln!("the hub failed: {}", error.server_message().unwrap_or(""));
    }
    Err(error) if error.is_transient() => eprintln!("try again later: {error}"),
    Err(error) => return Err(error.into()),
}
```

Version 0.2 replaced the `String` errors of 0.1; see
[migrating from `String` errors](docs/client/11-errors-and-logging.md#migrating-from-string-errors).

### Reconnect and replay

```rust
use std::sync::Arc;
use dxn_signalr_client::{DefaultRetryPolicy, ReconnectionConfig, SignalRClient, StatefulReconnectConfig};

let stateful = StatefulReconnectConfig::new(256 * 1024)?;
let client = SignalRClient::connect_with("chat.example.com", "chat", move |c| {
    c.authenticate_bearer("<access token>".to_string());
    c.with_messagepack_protocol();
    c.with_stateful_reconnect(stateful);
    c.with_reconnection_policy(ReconnectionConfig {
        policy: Arc::new(DefaultRetryPolicy),
    });
})
.await?;

// A mobile app going to the background and back:
client.pause().await?;
client.resume().await?;
```

### Start, observe and stop

Build the client first when the hub sends right after connecting, so callbacks and lifecycle hooks
are registered before `start`, as with the official .NET client:

```rust
use dxn_signalr_client::SignalRClient;

let mut client = SignalRClient::new("localhost", "chat", |c| {
    c.with_port(5000);
})?;
let _welcome = client.register_typed("Welcome", |_ctx, (text,): (String,)| println!("{text}"));
let _reconnected = client.on_reconnected(|id| println!("reconnected as {id:?}"));
let _closed = client.on_closed(|error| println!("closed: {error:?}"));

client.start().await?;
println!("connection id: {:?}", client.connection_id());

// A graceful stop; `start` connects again with a fresh negotiation.
client.stop().await;
client.start().await?;
```

## Documentation

The API reference is the workspace's rustdoc (`cargo doc --workspace --all-features --open`). The
[documentation index](docs/README.md) is organized into five parts:

- **Shared / Workspace:** [Architecture](docs/architecture.md),
  [Testing and CI](docs/testing.md), and [Releasing](docs/releasing.md).
- **Client (`dxn-signalr-client`):** [Client overview](docs/client/README.md) —
  [getting started](docs/client/01-getting-started.md), [connecting](docs/client/02-connecting.md),
  [calling the hub](docs/client/03-calling-the-hub.md),
  [server-to-client calls](docs/client/04-server-callbacks.md),
  [hub protocols](docs/client/05-hub-protocols.md),
  [connection lifecycle](docs/client/06-connection-lifecycle.md),
  [reconnection](docs/client/07-reconnection.md), [TLS](docs/client/08-tls.md),
  [platforms](docs/client/09-platforms.md), [server setup](docs/client/10-server-setup.md),
  [errors and logging](docs/client/11-errors-and-logging.md), and
  [limitations](docs/client/12-limitations.md).
- **Server (`dxn-signalr-server` & `dxn-signalr-server-tokio`):**
  [Server overview](docs/server/README.md) —
  [getting started](docs/server/01-getting-started.md),
  [hubs and dispatch](docs/server/02-hubs-and-dispatch.md),
  [macros and typed clients](docs/server/03-macros-and-typed-clients.md),
  [streaming and client results](docs/server/04-streaming-and-client-results.md),
  [filters and authorization](docs/server/05-filters-and-authorization.md),
  [transports and Tokio host](docs/server/06-transports-and-tokio-host.md), and
  [Sans-I/O and parity](docs/server/07-sans-io-and-parity.md).
- **Cloudflare Durable Objects (`dxn-signalr-cloudflare`):**
  [Cloudflare overview](docs/cloudflare/README.md) —
  [getting started](docs/cloudflare/01-getting-started.md),
  [hibernation and storage](docs/cloudflare/02-hibernation-and-storage.md),
  [ping, streaming, and client results](docs/cloudflare/03-ping-streaming-and-client-results.md),
  [sharding and `HubContext`](docs/cloudflare/04-sharding-and-hub-context.md), and
  [testing and deployment](docs/cloudflare/05-testing-and-deployment.md).
- **Runnable Examples (22 Aspire-orchestrated projects):**
  [Examples catalog](docs/examples/README.md) ([`examples/`](examples/README.md)) —
  [client examples](docs/examples/01-client-examples.md),
  [server examples](docs/examples/02-server-examples.md),
  [Cloudflare DO examples](docs/examples/03-cloudflare-do-examples.md), and
  [Cloudflare Actors examples](docs/examples/04-cloudflare-actors-examples.md).

## Development prerequisites (Windows)

### Agent skills symlink (`.claude/skills` → `../.agents/skills`)

Agent skills use `.claude/skills` symlinked to `../.agents/skills` so Claude Code can load skills
from `.agents/skills`. On Windows, Git defaults to `core.symlinks=false` and checks out symlinks
as plain text files unless configured once:

1. Turn on **Developer Mode** (**Settings → System → For developers**) so non-elevated users can
   create symbolic links.
2. Enable Git symlinks globally (or pass `-c core.symlinks=true` to `git clone`):

```bash
git config --global core.symlinks true
```

3. If the repository was already cloned before enabling symlinks, recreate the link from the
   repository root:

```bash
git config core.symlinks true
git rm --cached .claude/skills
git checkout HEAD -- .claude/skills
```

**Fallback without Developer Mode:** delete the plain text `.claude/skills` file and create a local
directory junction from `cmd` (Git does not track junctions; do not commit the resulting status
change):

```cmd
mklink /J .claude\skills .agents\skills
```

## Acknowledgements

This library started from [`signalr-client`](https://github.com/danielleiszen/rust_signalr_client)
by Dániel Leiszen, its original author, and has since been extensively reworked and extended.

Special thanks to the [maintainer of the signalrs package](https://github.com/szarykott) for his
invaluable inspiration and work in the first SignalR client. Their efforts have significantly
contributed to the development of this package.

## License

MIT. See [LICENSE](LICENSE).
