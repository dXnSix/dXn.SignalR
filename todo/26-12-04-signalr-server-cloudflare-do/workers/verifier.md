# Worker Brief: `verifier`

- **Role:** Independent Parity, Build & Interop Verifier
- **Workspace:** `inherit` (read-only audit + test execution — never edit source files)
- **Target Worktree:** `d:\Work\projects\dXn\dXn.SignalR-wt-server` (assigned by `@coordinator` — never edit `d:\Work\projects\dXn\dXn.SignalR`)
- **Wave:** 4 (depends on: Waves 0, 1, 2, and 3 all merged into `feat/signalr-server-cloudflare-do`)
- **Thread:** `t-interop-verify`

## Read First

1. `todo/26-12-04-signalr-server-cloudflare-do/context.md`
2. All `[done]` board posts from Waves 0–3 (`#seq` cited by `@coordinator`).
3. Inside `d:\Work\projects\dXn\dXn.SignalR-wt-server`:
   - `tests/parity/test-parity-manifest.json`
   - `Cargo.toml`, `release-plz.toml`, `.github/workflows/*.yml`
4. Read-only upstream reference: `d:\Work\projects\dXn\dXn.SignalR\artifacts-temp\upstream-aspnetcore-signalr\src\SignalR`.

## Ownership & Boundaries

- **You own:** Read-only verification, parity auditing, running all automated tests/builds/E2E gates, and reporting defects directly to the owning worker (or `@coordinator`).
- **Do NOT modify any source files.** If you find a bug, missing test, weak assertion, leftover `RayX`/`.agentx` string, or failing check, report the exact file, symbol, command, and failure output to `@coordinator` (tagging the owning worker only when instructed) so the author fixes it.

## Tasks

1. Confirm `git rev-parse --show-toplevel` equals `d:\Work\projects\dXn\dXn.SignalR-wt-server` on `feat/signalr-server-cloudflare-do`, AND confirm primary checkout `d:\Work\projects\dXn\dXn.SignalR` has clean `git status --short` on `master`.
2. **100% Upstream Test Parity Audit:**
   - Cross-check `tests/parity/test-parity-manifest.json` directly against all 54 test files (797 unique `[Fact]`/`[ConditionalFact]`/`[Theory]`/`[ConditionalTheory]` methods) in `artifacts-temp/upstream-aspnetcore-signalr/src/SignalR/{common/SignalR.Common/test,common/Http.Connections/test,server/SignalR/test/Microsoft.AspNetCore.SignalR.Tests,server/Specification.Tests/src}`.
   - Verify:
     - Exact total count == `797` with zero missing tests and zero duplicates.
     - Every `"ported"` test actually exists, executes (not `#[ignore]`), and faithfully tests the upstream assertions (spot-check each subsystem: Protocol, Hub/Dispatcher, LifetimeManager, 23 Scaleout specs, Filters, Streaming, ClientResults, StatefulReconnect, Auth/Refresh, Http.Connections/Transports).
     - Every `"excluded"` test is genuinely `.NET`-runtime-only (no skipped SignalR protocol/hub/transport behavior!).
     - All **23/23 `ScaleoutHubLifetimeManagerTests`** execute and pass against the multi-shard Cloudflare DO backplane harness.
3. **100% Server API & Cloudflare DO Architectural Audit:**
   - Verify all ASP.NET Core SignalR server capabilities (`Hub`, `Hub<T>` via `#[hub]`/`#[hub_client]` + macro-free builder, `HubCallerContext`, `IHubClients`/`IHubCallerClients`/`IHubContext`, `IGroupManager`, `HubLifetimeManager`, `IHubFilter`, `SerializedHubMessage`, Streaming both directions, Client Results, Stateful Reconnect, `POST /refresh`, Auth, WebSockets/SSE/LongPolling on Tokio) are implemented and documented.
   - Verify Cloudflare DO invariants: WebSockets-only default negotiate, immutable `cid:`/`uid:` tags (≤10), DO SQLite groups & multiplexed alarms, 16 KiB attachment check + SQLite spill, JSON ping auto-response + MessagePack fast-path, `MockDoHost::simulate_hibernation()` tests, multi-shard `CloudflareHubContext`, and **zero** `web-sys`/`gloo-*` dependencies in `dxn-signalr-protocol`, `dxn-signalr-server`, or `dxn-signalr-cloudflare` (`cargo tree --target wasm32-unknown-unknown`).
4. **Cleanup & Repo Hygiene Audit:**
   - Grep all tracked files in `d:\Work\projects\dXn\dXn.SignalR-wt-server` for `RayX`, `GameX`, `rayx_devkit` (outside historical `CHANGELOG.md` if explicitly preserved) and confirm `.agentx/` does not exist.
   - Verify zero git deps or `[patch]` entries, `publish = false` on every crate, zero banned test scripts, and clean `release-plz` single lockstep `vX.Y.Z` configuration (`release-plz update --dry-run` if available).
5. **Run Full Verification Suite Inside `d:\Work\projects\dXn\dXn.SignalR-wt-server`:**
   ```powershell
   cargo fmt --all --check
   cargo clippy --workspace --all-targets --all-features -- -D warnings
   cargo clippy -p dxn-signalr-client --test e2e --all-features -- -D warnings
   cargo check -p dxn-signalr-protocol --target wasm32-unknown-unknown --all-features --lib
   cargo check -p dxn-signalr-client --target wasm32-unknown-unknown --all-features --lib
   cargo check -p dxn-signalr-server --target wasm32-unknown-unknown --all-features --lib
   cargo check -p dxn-signalr-cloudflare --target wasm32-unknown-unknown --all-features --lib
   cargo check --manifest-path tests/cloudflare-fixture/Cargo.toml --target wasm32-unknown-unknown
   cargo test --workspace --all-features
   $env:RUSTDOCFLAGS="-D warnings"; cargo doc --workspace --all-features --no-deps
   dotnet build dXn.SignalR.slnx
   dotnet test dotnet/dXn.SignalR.E2E.Tests --filter "Category=WorkflowContract|Category=Repository|Category=Catalog|Category=Toolchain|Category=Platform"
   ```
6. **Run Bidirectional Aspire E2E (All 3 Servers: `.NET`, Rust Tokio, Cloudflare `wrangler dev`):**
   ```powershell
   $env:DXN_SIGNALR_E2E_SERVERS="dotnet,rust,cloudflare"; $env:DXN_SIGNALR_E2E_TARGETS="native,chromium"; dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
   ```
   Also run the Vitest `workerd` suite under `tools-node/` (verifying real `workerd` DO SQLite, alarms, and JSON ping auto-response).

## Acceptance Criteria & Verification

- [ ] 797/797 upstream tests audited and reconciled in `tests/parity/test-parity-manifest.json`; 0 unmapped, 0 unjustified exclusions, 0 failing or ignored ported tests.
- [ ] All 23/23 `ScaleoutHubLifetimeManagerTests` pass on multi-shard Cloudflare DO harness.
- [ ] All Rust builds, Clippy, rustfmt, rustdoc, `wasm32` isolation checks (`cargo tree`), `.NET` contracts, Vitest `workerd`, and Aspire bidirectional E2E (`dotnet`, `rust`, `cloudflare`) pass cleanly.
- [ ] Zero `RayX` / `.agentx` leftovers; primary checkout untouched on `master`.

## Reporting & Handoff

Post `@coordinator [done] ...` (or `@coordinator [blocked] ...` with exact defect list) including:
- Parity audit summary (`ported` vs `excluded` vs `797` total, plus 23/23 Scaleout confirmation).
- Full command matrix with pass/fail results.
- Confirmation of `wasm32` dependency isolation (`cargo tree`), cleanup audit, and primary checkout cleanliness.
