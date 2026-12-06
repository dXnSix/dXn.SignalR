---
title: dXn.SignalR
description: Full-stack ASP.NET Core SignalR for Rust — cross-platform client, runtime-agnostic server, Tokio/Axum/Hyper host, and Cloudflare Durable Objects adapter.
eyebrow: Full-stack SignalR for Rust
headline: SignalR client, server, and Cloudflare Durable Objects in Rust.
lede: >-
  dXn.SignalR is a six-crate Rust workspace for full-stack ASP.NET Core SignalR. Connect from
  Windows, Linux, macOS, Android, iOS, and browser WebAssembly; host hubs natively on Tokio,
  Axum, and Hyper; or run hibernating hubs on Cloudflare Workers and SQLite Durable Objects —
  all over one JSON and MessagePack wire protocol verified bidirectionally against ASP.NET Core.
install: |
  # Client (native Tokio or browser WASM)
  cargo add dxn-signalr-client --git https://github.com/dXnSix/dXn.SignalR --tag v1.1.1

  # Server (Tokio / Axum / Hyper) or Cloudflare Durable Objects
  # dxn-signalr-server + dxn-signalr-server-tokio | dxn-signalr-cloudflare
sections:
  - { id: client, label: Client, prefix: docs/client/ }
  - { id: server, label: Server, prefix: docs/server/ }
  - { id: cloudflare, label: Cloudflare, prefix: docs/cloudflare/ }
  - { id: examples, label: Examples, prefix: docs/examples/ }
  - { id: project, label: Project, prefix: docs/project/ }
facts:
  - { label: Rust, value: "1.97+ (edition 2021)" }
  - { label: Crates, value: "6 (lockstep vX.Y.Z)" }
  - { label: Protocols, value: "JSON, MessagePack" }
  - { label: Transports, value: "WebSockets, SSE, Long Polling" }
  - { label: Targets, value: "Tokio, Browser WASM, Cloudflare DO" }
  - { label: Examples, value: "22 Aspire-runnable apps" }
heroTitle: hub.rs
heroLang: rust
heroCode: |
  use std::sync::Arc;
  use dxn_signalr_server::{
      hub, hub_client, protocol::BoxFuture, GroupManager, Hub,
      HubCallerClients, HubCallerContext, ServerError, TypedHubCallerClients,
  };

  #[hub_client]
  pub trait ChatClient {
      #[hub_method("ReceiveMessage")]
      fn receive_message(&self, user: &str, text: &str) -> BoxFuture<'_, Result<(), ServerError>>;
  }

  pub struct ChatHub;
  impl Hub for ChatHub {}

  #[hub]
  impl ChatHub {
      #[hub_method("SendMessage")]
      pub async fn send_message(
          &self,
          clients: Arc<dyn HubCallerClients>,
          user: String,
          text: String,
      ) -> Result<(), ServerError> {
          TypedHubCallerClients::<ChatClientProxy>::new(clients)
              .all()
              .receive_message(&user, &text)
              .await
      }
  }
features:
  - title: Cross-platform Rust client
    text: Native Tokio on Windows, Linux, macOS, Android, and iOS plus browser wasm32-unknown-unknown. Invoke, send, bidirectional streaming, client results, stateful reconnect, proxies, and rustls TLS.
    link: ./docs/client/getting-started.md
  - title: Native Tokio, Axum & Hyper server
    text: ASP.NET Core SignalR server parity with #[hub]/#[hub_client] macros or macro-free HubBuilder, HubFilter pipelines, AuthorizePolicy, POST /refresh, HTTP/2 RFC 8441 WebSockets, SSE, Long Polling, and Stateful Reconnect.
    link: ./docs/server/getting-started.md
  - title: Cloudflare Durable Objects adapter
    text: Hibernation-first SQLite Durable Objects with zero-wake edge JSON ping auto-response, MessagePack ping fast path, 16 KiB attachment SQLite spill, multiplexed alarms, and multi-shard global fan-out.
    link: ./docs/cloudflare/getting-started.md
  - title: Shared zero-runtime wire protocol
    text: dxn-signalr-protocol implements panic-free JSON and MessagePack framing, handshake, negotiate v0/v1, and stateful replay with zero Tokio, Hyper, Worker, or browser dependencies.
    link: ./docs/project/architecture.md
  - title: Verified against ASP.NET Core
    text: 797 upstream ASP.NET Core parity tests, 23/23 ScaleoutHubLifetimeManagerTests, and bidirectional Aspire E2E interop across .NET, @microsoft/signalr, Rust Tokio, and Cloudflare wrangler dev.
    link: ./docs/project/testing.md
  - title: 22 runnable Aspire examples
    text: Production-style interactive full-stack examples across Client, Tokio Server, Cloudflare Durable Objects, and @cloudflare/actors — each launching with one aspire run command.
    link: ./docs/examples/overview.md
next:
  - { title: Client guide, text: "Connect native and browser Rust clients to any SignalR hub.", link: ./docs/client/getting-started.md }
  - { title: Server guide, text: "Build and host SignalR hubs with Axum, Hyper, and Tokio.", link: ./docs/server/getting-started.md }
  - { title: Cloudflare Durable Objects, text: "Run hibernating SignalR hubs on Cloudflare Workers and SQLite DOs.", link: ./docs/cloudflare/getting-started.md }
  - { title: 22 Runnable examples, text: "Launch interactive full-stack examples with aspire run.", link: ./docs/examples/overview.md }
---

## Connect from native Rust or browser WASM

`dxn-signalr-client` exposes one API across Tokio native targets and `wasm32-unknown-unknown` browsers. Server streams are `futures::Stream`s whose drop sends `CancelInvocation`; stateful reconnect replays unacknowledged frames across short network drops.

```rust
use dxn_signalr_client::SignalRClient;
use futures::StreamExt;

async fn run_client() -> Result<(), dxn_signalr_client::Error> {
    let mut client = SignalRClient::connect_with("localhost", "chat", |c| {
        c.unsecure();
        c.with_port(5000);
    })
    .await?;

    let _on = client.register_typed("ReceiveMessage", |_ctx, (user, text): (String, String)| {
        println!("{user}: {text}");
    });

    client
        .send_with_args("SendMessage".to_string(), |a| { a.argument("rust").argument("hello"); })
        .await?;

    let mut ticks = client.enumerate::<f64>("Prices".to_string()).await;
    let first_ten: Vec<f64> = (&mut ticks).take(10).collect().await;
    drop(ticks); // sends CancelInvocation to the hub
    println!("{first_ten:?}");
    Ok(())
}
```

Start in the [Client guide](./docs/client/getting-started.md) for installation, authentication, transports, reconnection, TLS, and browser WASM.

## Host hubs on Tokio, Axum, or Hyper

`dxn-signalr-server` provides a runtime-agnostic Sans-I/O server core with optional `#[hub]` and `#[hub_client]` macros (`dxn-signalr-macros`), while `dxn-signalr-server-tokio` mounts hubs on `axum::Router` or raw Hyper with WebSockets (HTTP/1.1 + HTTP/2 RFC 8441), SSE, Long Polling, Stateful Reconnect, and `rustls` TLS.

```rust
use std::sync::Arc;
use axum::Router;
use dxn_signalr_server::{
    DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
    DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, EncodedArg, HubBuilder,
    HubConnectionHandler, HubOptions, ServiceProvider, SystemClock,
};
use dxn_signalr_server_tokio::{
    HttpConnectionDispatcher, HttpConnectionDispatcherOptions, HttpConnectionManager,
    SignalRRouterExt,
};

fn build_router() -> Result<Router, dxn_signalr_server::ServerError> {
    let descriptor = Arc::new(
        HubBuilder::new("DemoHub")
            .method("Ping", |_ctx, _args, _| {
                Box::pin(async move { Ok(Some(EncodedArg::from("pong"))) })
            })?
            .build(),
    );
    let lifetime = Arc::new(DefaultHubLifetimeManager::new());
    let options = HubOptions::new();
    let hub_dispatcher = Arc::new(DefaultHubDispatcher::new(
        descriptor,
        Arc::new(DefaultHubActivator::new(|| DynamicHub)),
        lifetime.clone(),
        options.clone(),
        Arc::new(ServiceProvider::new()),
    ));
    let handler = Arc::new(HubConnectionHandler::new(
        hub_dispatcher,
        lifetime,
        Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
        Arc::new(DefaultUserIdProvider),
        options,
        Arc::new(SystemClock),
    ));
    let http_dispatcher = Arc::new(HttpConnectionDispatcher::new(Arc::new(
        HttpConnectionManager::default(),
    )));
    let mut transport_options = HttpConnectionDispatcherOptions::new();
    transport_options.allow_stateful_reconnects = true;
    Ok(Router::new().map_hub("/hubs/demo", http_dispatcher, handler, transport_options))
}
```

Explore the [Server guide](./docs/server/getting-started.md) for typed clients, streaming, filters, authorization, and transports.

## Run hibernating hubs on Cloudflare Durable Objects

`dxn-signalr-cloudflare` runs the same `dxn-signalr-server` core inside SQLite-backed Cloudflare Durable Objects. Stateless Edge Workers handle `/negotiate` with HMAC-SHA256 tokens and zero DO wake-ups, JSON keep-alive pings echo at the Cloudflare edge without waking the isolate, and dynamic groups and timers persist in DO SQLite.

```rust
use std::sync::Arc;
use dxn_signalr_cloudflare::{
    ConnectionTokenSigner, CorsConfig, EdgeWorkerRouter, PathPartitionShardRouter,
};

fn build_edge_router(secret: &[u8]) -> Result<EdgeWorkerRouter, dxn_signalr_cloudflare::CloudflareError> {
    let signer = ConnectionTokenSigner::new(secret.to_vec())?;
    Ok(
        EdgeWorkerRouter::new(signer, Arc::new(PathPartitionShardRouter::new("/hubs/rooms/", "lobby")))
            .with_cors(CorsConfig::default()),
    )
}
```

Read the [Cloudflare Durable Objects guide](./docs/cloudflare/getting-started.md) for hibernation, SQLite spill, multi-shard fan-out, and deployment.

## One workspace, six focused crates

```mermaid
flowchart TB
  Proto["dxn-signalr-protocol\nZero-runtime wire layer"]
  Client["dxn-signalr-client\nTokio native + Browser WASM"]
  Macros["dxn-signalr-macros\n#[hub], #[hub_method], #[hub_client]"]
  Server["dxn-signalr-server\nSans-I/O server core"]
  Tokio["dxn-signalr-server-tokio\nTokio, Hyper, Axum, rustls"]
  CF["dxn-signalr-cloudflare\nWorkers & SQLite Durable Objects"]

  Proto --> Client
  Proto --> Server
  Macros -.-> Server
  Server --> Tokio
  Server --> CF
```

See [Architecture](./docs/project/architecture.md) for the crate boundaries and [22 Runnable examples](./docs/examples/overview.md) to launch interactive stacks locally with `aspire run`.
