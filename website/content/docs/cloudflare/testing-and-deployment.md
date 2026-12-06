---
title: Testing and deployment
description: Validate Cloudflare Durable Objects across native MockDoHost hibernation tests, Vitest workerd, and Aspire wrangler dev E2E, plus a production checklist.
group: Scale & Operations
order: 50
---

`dxn-signalr-cloudflare` is tested across three progressive tiers — fast native Rust tests with simulated hibernation eviction, real `workerd` runtime tests with Vitest, and full Aspire bidirectional E2E tests via `wrangler dev`.

## Tier 1: Native `MockDoHost` tests

Because `dxn-signalr-cloudflare` isolates Cloudflare's `worker` crate behind `DoState`, `DoWebSocket`, `DoSqlStorage`, and `DoShardClient`, the entire Durable Object engine runs natively under `cargo test` backed by in-memory `rusqlite` SQLite:

- **`simulate_hibernation()`:** Drops `SignalRHubDoCore` completely (wiping all ephemeral RAM) and rebuilds it solely from SQLite rows, hibernated WebSockets, attachments, and the single scheduled DO alarm.
- **Platform limit enforcement:** Enforces Cloudflare's `16 KiB` (`MAX_ATTACHMENT_BYTES`), `10` tags / `256` chars per tag (`MAX_WS_TAGS`, `MAX_WS_TAG_LEN`), and `2,048`-char auto-response cap (`MAX_AUTO_RESPONSE_CHARS`).
- **23/23 upstream `ScaleoutHubLifetimeManagerTests`:** `scaleout_23_spec.rs` runs `dxn_signalr_server::test_support::run_scaleout_lifetime_manager_spec` against `MultiShardCloudflareLifetimeManager` + `SignalRCoordinatorCore`.

```bash
cargo test -p dxn-signalr-cloudflare --all-features
```

## Tier 2: Vitest `workerd` tests

Tier 2 builds `tests/cloudflare-fixture` with `worker-build` and executes real `workerd` runtime tests covering WebSocket Hibernation, zero-wake JSON ping auto-response, MessagePack ping fast path, `runDurableObjectAlarm`, sharded routing, and external `CloudflareHubContext`:

```bash
pnpm --dir tools-node run test:workerd
```

## Tier 3: Aspire `wrangler dev` bidirectional E2E

Tier 3 orchestrates `tests/cloudflare-fixture` through .NET Aspire (`worker-build` auto-provisioned under `artifacts-temp/tools/worker-build/`, served by `wrangler dev --local` on an ephemeral port) and runs bidirectional interoperability checks against `dxn-signalr-client`, `.NET` `Microsoft.AspNetCore.SignalR.Client`, and `@microsoft/signalr`:

```bash
DXN_SIGNALR_E2E_SERVERS=cloudflare dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
```

Verify the `wasm32-unknown-unknown` build directly at any time:

```bash
cargo check -p dxn-signalr-cloudflare --target wasm32-unknown-unknown --all-features --lib
worker-build --release
```

## Production deployment checklist

Before deploying a `dxn-signalr-cloudflare` Worker:

- **Secrets:** Store `ConnectionTokenSigner` HMAC keys and JWT signing keys in Cloudflare Worker Secrets (`wrangler secret put SIGNALR_TOKEN_SECRET`), never in source or `wrangler.toml`.
- **SQLite migrations:** List every Durable Object class (`SignalRHubDO`, `SignalRCoordinatorDO`) in `[[migrations]] new_sqlite_classes` in `wrangler.toml`.
- **Block internal routes:** Reject external requests matching `is_internal_dispatch_path` (`/__dispatch`, `/__coordinator`) with `403 Forbidden`.
- **CORS allowlist:** Populate `CorsConfig::allowed_origins` with trusted origins rather than leaving it empty.
- **Keep-alive alignment:** JSON clients get zero-wake edge auto-response on default 15 s pings; for MessagePack clients, tune keep-alive intervals to balance liveness against DO wake frequency.
- **Attachment sizing:** Keep `HubCallerContext::items` modest and rely on automatic SQLite spill (`attachment_spill_threshold_bytes`, default 12 KiB) so attachments stay below Cloudflare's 16 KiB cap.
- **WebSockets only:** Clients connecting to a Cloudflare DO hub must use default negotiation or `Transports::WEB_SOCKETS` (never force SSE or Long Polling).

Next: run the six [Cloudflare DO examples](../examples/cloudflare-do-examples.md) or four [Cloudflare Actors examples](../examples/cloudflare-actors-examples.md) locally with `aspire run`.
