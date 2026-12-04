# Testing and deployment

`dxn-signalr-cloudflare` is validated across three progressive tiers — from fast native Rust unit
tests with full hibernation eviction simulation, through Vitest inside `workerd`, to full
bidirectional Aspire E2E tests against `wrangler dev`.

## Tier 1: Native `MockDoHost` tests

Because `dxn-signalr-cloudflare` isolates Cloudflare's `worker` crate behind the `DoState` /
`DoWebSocket` / `DoSqlStorage` / `DoShardClient` traits, the entire DO engine runs natively under
`cargo test` backed by in-memory `rusqlite` SQLite:

- **`simulate_hibernation()`:** Completely drops `SignalRHubDoCore` (wiping all ephemeral RAM) and
  reconstructs it solely from surviving SQLite rows, hibernated WebSockets, attachments, and the
  single scheduled DO alarm.
- **Platform limit enforcement:** Enforces Cloudflare's `16 KiB` (`MAX_ATTACHMENT_BYTES`)
  attachment cap, `10` tags / `256` chars per tag (`MAX_WS_TAGS`, `MAX_WS_TAG_LEN`), and
  `2,048`-char auto-response cap (`MAX_AUTO_RESPONSE_CHARS`).
- **23/23 upstream `ScaleoutHubLifetimeManagerTests`:** `scaleout_23_spec.rs` runs
  `dxn_signalr_server::test_support::run_scaleout_lifetime_manager_spec` against a multi-shard
  `MultiShardCloudflareLifetimeManager` + `SignalRCoordinatorCore` cluster.

```bash
cargo test -p dxn-signalr-cloudflare --all-features
```

## Tier 2: Vitest `workerd` tests (`@cloudflare/vitest-plugin`)

Tier 2 builds `tests/cloudflare-fixture` with `worker-build` and executes real `workerd` runtime
tests covering WebSocket Hibernation, edge JSON ping auto-response, MessagePack ping fast path,
`runDurableObjectAlarm`, sharded routing, and external `CloudflareHubContext`:

```bash
pnpm --dir tools-node run test:workerd
```

## Tier 3: Aspire `wrangler dev` bidirectional E2E

Tier 3 orchestrates `tests/cloudflare-fixture` through .NET Aspire (`worker-build` auto-provisioned
under `artifacts-temp/tools/worker-build/<version>`, served by `wrangler dev --local` on a dynamic
loopback port) and verifies bidirectional interoperability against `dxn-signalr-client`, the
official `.NET` `Microsoft.AspNetCore.SignalR.Client`, and `@microsoft/signalr` JS client:

```bash
DXN_SIGNALR_E2E_SERVERS=cloudflare dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
```

See [Testing and CI](../testing.md) for all environment filters and prerequisites.

## Compiling for `wasm32-unknown-unknown`

Verify the library and fixture build cleanly for Cloudflare Workers WebAssembly:

```bash
cargo check -p dxn-signalr-cloudflare --target wasm32-unknown-unknown --all-features --lib
worker-build --release
```

## Production deployment checklist

Before deploying a `dxn-signalr-cloudflare` Worker to Cloudflare:

- **Secrets:** Store the `ConnectionTokenSigner` HMAC secret and JWT signing keys in Cloudflare
  Worker Secrets (`wrangler secret put SIGNALR_TOKEN_SECRET`), never hardcoded in source or
  `wrangler.toml`.
- **SQLite migrations:** Confirm every Durable Object class (`SignalRHubDO`,
  `SignalRCoordinatorDO`) is listed in `[[migrations]] new_sqlite_classes` in `wrangler.toml`.
- **Block internal routes:** Verify your Edge Worker entrypoint rejects external requests matching
  `is_internal_dispatch_path` (`/__dispatch`, `/__coordinator`) with `403 Forbidden`.
- **CORS allowlist:** In production, populate `CorsConfig::allowed_origins` with explicit trusted
  origins rather than leaving it empty (which reflects any incoming `Origin`).
- **Keep-alive alignment:** JSON clients benefit from zero-wake edge auto-response on default
  15 s pings; for MessagePack clients, tune keep-alive intervals to balance liveness against DO
  wake-up frequency.
- **Attachment sizing:** Keep `HubCallerContext::items` modest; when large per-connection state is
  needed, rely on automatic SQLite spill (`attachment_spill_threshold_bytes`, default 12 KiB) so
  attachments never hit Cloudflare's 16 KiB limit.
- **No non-WebSocket transports:** Clients connecting to a Cloudflare DO hub should use default
  negotiation or `Transports::WEB_SOCKETS` (never force Long Polling or SSE).
