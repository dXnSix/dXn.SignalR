# Worker Brief: `aspire-interop`

- **Role:** Aspire Bidirectional E2E & Documentation Engineer
- **Workspace:** `inherit`
- **Target Worktree:** `d:\Work\projects\dXn\dXn.SignalR-wt-aspire` (per-worker worktree branched from Wave 2 — never edit `d:\Work\projects\dXn\dXn.SignalR`)
- **Wave:** 3 — Parallel Track B with `cloudflare-adapter` (depends on: Wave 2 `server-core` & `server-tokio` landed on `feat/signalr-server-cloudflare-do`)
- **Thread:** `t-interop-verify`

## Read First

1. `todo/26-12-04-signalr-server-cloudflare-do/context.md` (especially §3.4 Frozen Cloudflare Fixture & Aspire Contract)
2. Inside `d:\Work\projects\dXn\dXn.SignalR-wt-aspire`:
   - `dotnet/dXn.SignalR.AppHost/src/{AppHost,TestCertificates,WasmBindgenToolchain,RepositoryLayout}.cs`
   - `dotnet/dXn.SignalR.TestService/src/` (reference hub methods & routes — **keep intact!**)
   - `dotnet/dXn.SignalR.E2E.Tests/src/{Infrastructure/AspireEnvironment,Scenarios/ScenarioCatalog,Scenarios/CellRunners,Contracts/*}.cs`
   - `tools-node/package.json` and Playwright specs
   - `README.md`, `docs/README.md`, `docs/14-testing.md`, `docs/releasing.md`, `.claude/skills/dxn-signalr/SKILL.md`, `AGENTS.md`, `CLAUDE.md`
   - `crates/dxn-signalr-client/tests/documentation_examples.rs`

## Ownership & Boundaries

- **You own (strictly inside `d:\Work\projects\dXn\dXn.SignalR-wt-aspire`):**
  - `tests/rust-test-server/**` `(new — standalone Rust Tokio test-service binary with its own [workspace], excluded from root workspace)`
  - `dotnet/dXn.SignalR.AppHost/**`
  - `dotnet/dXn.SignalR.E2E.Tests/**`
  - `tools-node/**` (add `wrangler`, `@cloudflare/vitest-pool-workers`, `@microsoft/signalr` JS client E2E specs, Vitest config for `workerd`)
  - `README.md`, `docs/**`, `.claude/skills/dxn-signalr/**`, `AGENTS.md`, `CLAUDE.md`
  - `crates/dxn-signalr-client/tests/documentation_examples.rs` (only if updating compiled doc examples for `README.md` / `docs/*.md` — or add companion `documentation_examples.rs` in `tests/rust-test-server` / server docs check)
- **Do NOT modify:**
  - The primary checkout `d:\Work\projects\dXn\dXn.SignalR`.
  - `crates/dxn-signalr-cloudflare/**` or `tests/cloudflare-fixture/**` (owned in parallel by `cloudflare-adapter` in Wave 3! Wire Aspire & Vitest against the frozen fixture contract in `context.md` §3.4).
  - `crates/dxn-signalr-protocol/**`, `crates/dxn-signalr-server/**`, `crates/dxn-signalr-server-tokio/**`, `crates/dxn-signalr-macros/**`, or `dotnet/dXn.SignalR.TestService/**` (keep `.NET` `TestService` intact as the reference interop peer!).
  - Never add `.ps1`, `.sh`, `.mjs`, `.cmd`, `.bat` test scripts or fixed ports (`5220`, `7878`) — obey `RepositoryTests`.

## Tasks

1. Verify `git rev-parse --show-toplevel` equals `d:\Work\projects\dXn\dXn.SignalR-wt-aspire` on branch `feat/signalr-server-cloudflare-do/aspire-interop`.
2. **Build `tests/rust-test-server/` `(new)` (Rust Tokio Test Service for Aspire):**
   - Standalone binary crate (`[workspace]` of its own, depending by relative path on `../../crates/dxn-signalr-server`, `../../crates/dxn-signalr-server-tokio`, `../../crates/dxn-signalr-macros`, `../../crates/dxn-signalr-protocol`).
   - Reads Aspire-allocated dynamic ports (`PORT`, optional `HTTPS_PORT`, `TestTls__CertificatePath`/`KeyPath`/`CaPath` PEM env vars) — zero hardcoded ports!
   - Exposes `GET /health`, `POST /e2e/reset`, and standard SignalR test hubs matching `TestService`'s SignalR scenarios (`/test`, `/test-stateful`, `/test-longpolling`, `/test-no-websockets`, `/test-connected`, `/test-auth`, `/test-token`, `/test-keepalive`, `/redirect/negotiate`) using both the `#[hub]` / `#[hub_client]` macro API and macro-free builder API.
3. **Extend `dotnet/dXn.SignalR.AppHost/` (Keep `.NET` `TestService` + Add Rust Tokio & Cloudflare `wrangler dev`):**
   - Keep `signalr-test-service` (`dXn.SignalR.TestService`) completely intact!
   - Add `rust-signalr-build` (`cargo build --manifest-path tests/rust-test-server/Cargo.toml`) + `rust-signalr-test-service` (`AddExecutable` with dynamic `http`/`https` endpoints, `TestTls__*` env vars, `.WithHttpHealthCheck("/health")`), activated when `DXN_SIGNALR_E2E_SERVERS` includes `rust`.
   - Add `worker-build` auto-provisioning into `artifacts-temp/tools/` (mirroring `WasmBindgenToolchain.cs`!), `cf-fixture-build` (`worker-build --release` in `tests/cloudflare-fixture/`), and `cf-signalr-test-service` (`pnpm --dir tools-node exec wrangler dev --config ../tests/cloudflare-fixture/wrangler.toml --port <PORT> --ip 127.0.0.1 --local` with dynamic Aspire `http` endpoint + `.WithHttpHealthCheck("/health")`), activated when `DXN_SIGNALR_E2E_SERVERS` includes `cloudflare`.
4. **Extend `dotnet/dXn.SignalR.E2E.Tests/` & `tools-node/` for Bidirectional Interop:**
   - Add `DXN_SIGNALR_E2E_SERVERS` selector (`dotnet` default for backwards compatibility, `rust`, `cloudflare`, or comma-separated `dotnet,rust,cloudflare`).
   - Add **official `.NET` `Microsoft.AspNetCore.SignalR.Client`** server-interop E2E test suite running against `rust-signalr-test-service` (JSON & MessagePack, WebSockets + SSE + LongPolling, Stateful Reconnect, Streaming, Client Results, Groups, Auth, `/refresh`) AND against `cf-signalr-test-service` (WebSockets JSON & MessagePack, negotiate + `skipNegotiation`, Groups, Streaming, Client Results, Auth, external `CloudflareHubContext` single & multi-shard broadcasts).
   - Run existing `dxn-signalr-client` (native & Playwright browser WASM) SignalR scenarios against `rust-signalr-test-service` and `cf-signalr-test-service` as well (excluding Kestrel-only `http3`/`windows-auth` on non-dotnet servers, and excluding SSE/LP on Cloudflare DO).
   - In `tools-node/`: add `wrangler`, `@microsoft/signalr`, and `@cloudflare/vitest-pool-workers` + specs testing official `@microsoft/signalr` JS client against both Rust Tokio and Cloudflare `wrangler dev` servers, plus Vitest `workerd` tests for DO alarms (`runDurableObjectAlarm`) and JSON ping auto-response!
   - Update static contract tests (`WorkflowContractTests`, `RepositoryTests`, `Catalog`, `ManifestHygieneTests`, `ReleaseAutomationTests`, `ReleaseConsumptionTests`) so every new crate, workspace manifest, and lockstep `vX.Y.Z` release rule is covered cleanly.
5. **Update Documentation & Skill References (Compiled Examples Guaranteed):**
   - Update `README.md`, `docs/README.md`, `docs/14-testing.md`, `docs/releasing.md`, new server & Cloudflare DO chapters (`docs/16-server.md` `(new)`, `docs/17-cloudflare-durable-objects.md` `(new)`), `.claude/skills/dxn-signalr/SKILL.md`, `AGENTS.md`, and `CLAUDE.md` to reflect the 6-crate workspace, SignalR Server API (macro + macro-free), Cloudflare DO Hibernation/SQLite/multi-shard setup, Aspire multi-server E2E (`DXN_SIGNALR_E2E_SERVERS`), and zero `RayX`/`.agentx` mentions.
   - Ensure every ` ```rust ` code block in `README.md` and `docs/*.md` has a matching compiled copy checked by `documentation_examples`.

## Acceptance Criteria & Verification

- [ ] `tests/rust-test-server` builds cleanly and passes bidirectional Aspire E2E against `dxn-signalr-client` (native + browser), official `.NET` `HubConnection`, and `@microsoft/signalr` JS client!
- [ ] Existing `.NET` `dXn.SignalR.TestService` E2E scenarios still pass unchanged.
- [ ] All Aspire static contract tests (`WorkflowContract`, `Repository`, `Catalog`, `Toolchain`, `Platform`) pass.
- [ ] All `README.md` / `docs/*.md` Rust examples compile cleanly (`documentation_examples`).
- [ ] Run and pass inside `d:\Work\projects\dXn\dXn.SignalR-wt-aspire`:
  ```powershell
  cargo fmt --all --check
  cargo build --manifest-path tests/rust-test-server/Cargo.toml
  cargo test -p dxn-signalr-client --test documentation_examples --all-features
  dotnet build dXn.SignalR.slnx
  dotnet test dotnet/dXn.SignalR.E2E.Tests --filter "Category=WorkflowContract|Category=Repository|Category=Catalog|Category=Toolchain|Category=Platform"
  $env:DXN_SIGNALR_E2E_SERVERS="rust"; $env:DXN_SIGNALR_E2E_TARGETS="native"; dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
  ```
  *(Note: `cloudflare` server Aspire E2E runs immediately after Wave 3 merges `cloudflare-adapter` + `aspire-interop` into `..\dXn.SignalR-wt-server`!)*
- [ ] Commit all changes cleanly on branch `feat/signalr-server-cloudflare-do/aspire-interop` ready for merge into `..\dXn.SignalR-wt-server`.

## Reporting & Handoff

When finished, post `@coordinator [done] ...` on the board including:
- Worktree path (`d:\Work\projects\dXn\dXn.SignalR-wt-aspire`) and branch/commit hash.
- Summary of `tests/rust-test-server`, Aspire multi-server orchestration (`dotnet`, `rust`, `cloudflare`), `.NET`/`JS` interop specs, and docs updates.
- Verification commands run and their results, plus exact command for the post-merge `DXN_SIGNALR_E2E_SERVERS=cloudflare` test run.
