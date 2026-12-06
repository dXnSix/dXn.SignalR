---
title: Examples overview
description: Run 22 self-contained, Aspire-orchestrated full-stack interactive examples across Client, Tokio Server, Cloudflare Durable Objects, and @cloudflare/actors.
group: Catalog
order: 10
---

The repository ships **22 self-contained, Aspire-orchestrated full-stack examples** covering native and browser clients, Tokio/Axum/Hyper servers, Rust Cloudflare Durable Objects, and `@cloudflare/actors` workflows. Every example separates pure backend APIs from clickable interactive UIs hosted directly on live Rust `dxn-signalr-client` apps — with zero hardcoded ports.

## Prerequisites

| Requirement | Needed by | Notes |
|---|---|---|
| Rust `1.97.0` (`rust-toolchain.toml`) | All 22 examples | Shares `artifacts-temp/examples-target/` so workspace crates compile once. |
| .NET 10 SDK + Aspire CLI `17.0.1` | All 22 examples | Install once: `dotnet tool install --global Aspire.Cli --version 17.0.1`. |
| `wasm32-unknown-unknown` target | Client 06, Cloudflare DO 01–06, Actors 04 | `rustup target add wasm32-unknown-unknown`. `wasm-bindgen-cli` and `worker-build` provision automatically under `artifacts-temp/tools/`. |
| Node 24 + `pnpm` | Cloudflare DO 01–06, Actors 01–04 | Runs `wrangler dev --local` and TypeScript compilation. |

## Run any example

```bash
cd examples/<category>/<example-name>
aspire run
```

Open the Aspire Dashboard URL printed in the terminal, click the client resource's HTTP endpoint URL to open the live interactive UI powered directly by Rust `dxn-signalr-client`, and press `Ctrl+C` to stop all resources cleanly. Every native client also accepts `--once` for a quick headless verification pass.

## Four example tracks

| Track | Count | Focus | Guide |
|---|---|---|---|
| **Client** (`examples/client/`) | 6 | Native Tokio & browser WASM `dxn-signalr-client`: chat, MessagePack telemetry, bidirectional streaming, stateful reconnect, custom-CA TLS/auth, browser WASM dashboard. | [Client examples](./client-examples.md) |
| **Tokio Server** (`examples/server/`) | 6 | `dxn-signalr-server` & `dxn-signalr-server-tokio`: `#[hub]`/`#[hub_client]` macros, macro-free `HubBuilder` ticker, upload streams & client results, 3-stage `HubFilter` chain, JWT auth + `POST /refresh`, all transports + TLS/HTTP2. | [Server examples](./server-examples.md) |
| **Cloudflare DO** (`examples/cloudflare-do/`) | 6 | `dxn-signalr-cloudflare` SQLite Durable Objects: single-DO chat, room-sharded collab with SQLite spill, hibernating presence & multiplexed alarms, multi-shard coordinator fan-out, edge JWT + webhook `CloudflareHubContext`, outbound DO SignalR client bridge. | [Cloudflare DO examples](./cloudflare-do-examples.md) |
| **Cloudflare Actors** (`examples/cloudflare-actors/`) | 4 | `@cloudflare/actors` TypeScript Actors paired with `dxn-signalr-client` and Rust `SignalRHubDO`: `@Persist` chat hub, delayed/Date/cron alarms, `Actor.get(id)` multi-room RPC, hybrid TS Actor -> Rust `SignalRHubDO` bridge. | [Cloudflare Actors examples](./cloudflare-actors-examples.md) |

Next: jump straight into [Client examples](./client-examples.md), [Server examples](./server-examples.md), [Cloudflare DO examples](./cloudflare-do-examples.md), or [Cloudflare Actors examples](./cloudflare-actors-examples.md).
