# Cloudflare Workers & Durable Objects (`dxn-signalr-cloudflare`)

`dxn-signalr-cloudflare` hosts ASP.NET Core SignalR hubs on Cloudflare Workers and SQLite-backed
Durable Objects using the **WebSocket Hibernation API**. It builds directly on the runtime-agnostic
`dxn-signalr-protocol` and `dxn-signalr-server` crates so the exact same `#[hub]` / `HubBuilder`
hub definitions run on native Tokio and on the Cloudflare edge.

Browser WebAssembly (`dxn-signalr-client`, using `web-sys`/`gloo`) and Cloudflare Workers
WebAssembly (`dxn-signalr-cloudflare`, using `worker`) are strictly isolated crates and never share
runtime dependencies.

## Chapters

1. [Getting started](01-getting-started.md): crate setup, `worker-build`, `wrangler.toml` with
   `[[migrations]] new_sqlite_classes`, and an Edge Worker + `SignalRHubDO` quickstart.
2. [Hibernation and storage](02-hibernation-and-storage.md): WebSockets-only `/negotiate`,
   immutable `cid:`/`uid:` WebSocket tags, 16 KiB `ConnectionSnapshot` attachments with SQLite
   `signalr_connection_items` spill, SQLite `signalr_groups` + cold-start orphan reconciliation,
   and the single multiplexed DO alarm (`signalr_timers`).
3. [Ping, streaming, and client results](03-ping-streaming-and-client-results.md): zero-wake edge
   JSON ping auto-response (`{"type":6}\x1e`), zero-allocation MessagePack ping
   `[0x02, 0x91, 0x06]` fast-path, streaming (`wait_until`, durable upload buffering), and
   hibernation-safe `InvokeAsync` without holding `RefCell` borrows across `.await`.
4. [Sharding and `HubContext`](04-sharding-and-hub-context.md): `ShardRouter` strategies
   (`SingleShardRouter`, `PathPartitionShardRouter`, `StickyPoolShardRouter`), HMAC-SHA256
   stateless `/negotiate` tokens, auth & `X-SignalR-*` header sanitization, public blocking of
   `/__dispatch`, external `CloudflareHubContext`, and `SignalRCoordinatorDO` global fan-out.
5. [Testing and deployment](05-testing-and-deployment.md): Tier 1 `MockDoHost`
   (`simulate_hibernation()`, 16 KiB/tag enforcement, 23/23 `ScaleoutHubLifetimeManagerTests`),
   Tier 2 Vitest `workerd` (`@cloudflare/vitest-plugin`), Tier 3 Aspire `wrangler dev` E2E, and a
   production deployment checklist.

## Related guides

- [Runnable Cloudflare DO examples](../examples/03-cloudflare-do-examples.md),
  [Cloudflare Actors examples](../examples/04-cloudflare-actors-examples.md), and the
  [22-example catalog](../examples/README.md)
- [Rust SignalR server core](../server/README.md) (`dxn-signalr-server`, `#[hub]`, `HubBuilder`,
  `HubFilter`, `HubOptions`)
- [Client documentation](../client/README.md) (`dxn-signalr-client`)
- [Workspace architecture](../architecture.md) and [Testing and CI](../testing.md)
- [Documentation index](../README.md)
