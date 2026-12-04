# dXn.SignalR Full-Stack Port: Client, ASP.NET Core SignalR Server & Cloudflare Durable Objects

- **Date:** 2026-12-04
- **Plan Directory:** `todo/26-12-04-signalr-server-cloudflare-do/`
- **Status:** Ready for `/swarm`

## Swarm Overview (for Swarm UI `plan.json`)

- **Title (4–8 words):** `Port SignalR Server and Cloudflare DO Adapter`
- **Line (≤12 words):** `Reorganize workspace, clone 797 tests, build Tokio and Cloudflare DO servers.`
- **Threads (5, grouped by outcome):**
  - `t-workspace-protocol`: **Workspace Reorganization, Cleanup & Shared Protocol** — Pure virtual workspace, external-reference cleanup, and complete shared wire protocol with 122 parity tests (`workspace-proto`)
  - `t-parity-suite`: **100% Upstream Test Parity Scaffolding** — Frozen server API traits/macros and all 797 upstream ASP.NET Core SignalR tests cataloged and cloned (`server-tests`)
  - `t-rust-server`: **SignalR Server Core, Macros & Tokio Host** — Full runtime-agnostic hub runtime, proc-macros, and native Tokio HTTP/WS/SSE/LP host passing all unit & functional parity tests (`server-core`, `server-tokio`)
  - `t-cloudflare-do`: **Cloudflare Durable Objects Adapter & Multi-Shard Backplane** — Hibernatable WebSockets, DO SQLite groups/timers, ping auto-response, multi-shard fan-out, MockDoHost eviction tests, and 23 Scaleout spec tests (`cloudflare-adapter`)
  - `t-interop-verify`: **Aspire Bidirectional Interop, Docs & Parity Verification** — Aspire orchestration of `.NET`, Rust Tokio, and Cloudflare `wrangler dev` servers, documentation updates, and final 100% parity audit (`aspire-interop`, `verifier`)

## Scope

- **In scope:**
  - Reorganize `dXn.SignalR` into a pure **virtual Cargo workspace** separating common protocol (`dxn-signalr-protocol`), client (`dxn-signalr-client`), proc-macros (`dxn-signalr-macros`), runtime-agnostic server core (`dxn-signalr-server`), native Tokio host (`dxn-signalr-server-tokio`), and Cloudflare Workers/Durable Objects adapter (`dxn-signalr-cloudflare`).
  - Remove all unrelated external-consumer mentions (`RayX`, `RayX.GameX`, `rayx_devkit`, etc.) from active docs, skills, website, and `.NET` comments, and remove historical `.agentx/` metadata.
  - Configure single lockstep `vX.Y.Z` GitHub Releases via `release-plz` (`git_only = true`, `publish = false`).
  - Port **100% of the latest ASP.NET Core SignalR server API** (`dotnet/aspnetcore/src/SignalR`, excluding Redis/SQL Server/ServiceBus backplanes) and **100% of its 797 server/common tests** (logging strictly `.NET`-runtime-only internals as explicit justified exclusions in `tests/parity/test-parity-manifest.json`), including running all **23 `ScaleoutHubLifetimeManagerTests`** against a multi-shard Cloudflare DO / backplane harness.
  - Provide both a **macro-free core trait/builder API** and **proc-macros** (`#[hub]`, `#[hub_method]`, `#[hub_client]` for strongly-typed `Hub<T>`).
  - Full transport parity on native Tokio (WebSockets HTTP/1.1 + HTTP/2 Extended CONNECT, SSE, LongPolling, Stateful Reconnect, `/refresh`) and Hibernation-first WebSockets-only on Cloudflare Durable Objects (SQLite-backed DOs, immutable `cid:`/`uid:` tags, 16 KiB attachments with SQLite spill, JSON ping edge auto-response + MessagePack fast-path, multiplexed Alarms, single-shard + room/tenant-sharded + multi-shard cross-DO fan-out `CloudflareHubContext`).
  - Keep `.NET` `dXn.SignalR.TestService` in Aspire and add both `rust-signalr-test-service` and `cf-signalr-test-service` (`wrangler dev` / `workerd`) for bidirectional interoperability E2E testing (Rust/.NET/JS clients ↔ `.NET`/Rust/Cloudflare servers).
- **Out of scope:**
  - Legacy ASP.NET SignalR 2.x (`SignalR/SignalR` `.NET Framework 4.5` / OWIN) wire protocol — wire-incompatible with ASP.NET Core SignalR and `dxn-signalr-client`.
  - Redis (`StackExchangeRedis`), SQL Server, and Azure Service Bus scaleout backplanes.
  - `NewtonsoftJsonHubProtocol` (legacy `.NET` JSON serializer; `serde_json` matches `System.Text.Json` wire format identically).
  - Adapting external downstream applications (the user will adapt dependent apps separately after this lands).
  - Publishing crates to crates.io (`publish = false` remains enforced).
- **Key decisions from discussion:** See [context.md](./context.md) for full details and frozen contracts.

## Paired Worktree Setup & Cleanup

Implement this plan inside **dedicated git worktrees** so the primary checkout (`d:\Work\projects\dXn\dXn.SignalR`) stays completely untouched on `master`.

- **Tooling:** Standard `git worktree` (this repository has no custom worktree wrapper CLI and no relative-path links to external sibling repositories). Remember Windows PowerShell 5.1 syntax: use `;` instead of `&&` and check `$LASTEXITCODE`.
- **Integration worktree (plan branch):**
  - Create from primary checkout (`d:\Work\projects\dXn\dXn.SignalR`):
    ```powershell
    git worktree add -b feat/signalr-server-cloudflare-do ..\dXn.SignalR-wt-server master
    ```
  - Path & branch: `d:\Work\projects\dXn\dXn.SignalR-wt-server` on branch `feat/signalr-server-cloudflare-do`.
- **Per-worker worktrees (parallel write waves):**
  - Wave 2 (branching from `feat/signalr-server-cloudflare-do` after Wave 1 lands):
    ```powershell
    git worktree add -b feat/signalr-server-cloudflare-do/server-core ..\dXn.SignalR-wt-server-core feat/signalr-server-cloudflare-do
    git worktree add -b feat/signalr-server-cloudflare-do/server-tokio ..\dXn.SignalR-wt-server-tokio feat/signalr-server-cloudflare-do
    ```
  - Wave 3 (branching from `feat/signalr-server-cloudflare-do` after Wave 2 lands):
    ```powershell
    git worktree add -b feat/signalr-server-cloudflare-do/cloudflare-adapter ..\dXn.SignalR-wt-cloudflare feat/signalr-server-cloudflare-do
    git worktree add -b feat/signalr-server-cloudflare-do/aspire-interop ..\dXn.SignalR-wt-aspire feat/signalr-server-cloudflare-do
    ```
- **Read-only upstream reference:** All workers read upstream ASP.NET Core SignalR sources and tests directly from `d:\Work\projects\dXn\dXn.SignalR\artifacts-temp\upstream-aspnetcore-signalr\src\SignalR` (already sparsely cloned on disk in the gitignored `artifacts-temp/` folder; never modify files inside it).
- **Cleanup (after Wave 4 passes):**
  - Remove all temporary per-worker worktrees and branches from the primary checkout:
    ```powershell
    git worktree remove ..\dXn.SignalR-wt-server-core; git worktree remove ..\dXn.SignalR-wt-server-tokio; git worktree remove ..\dXn.SignalR-wt-cloudflare; git worktree remove ..\dXn.SignalR-wt-aspire
    git branch -d feat/signalr-server-cloudflare-do/server-core feat/signalr-server-cloudflare-do/server-tokio feat/signalr-server-cloudflare-do/cloudflare-adapter feat/signalr-server-cloudflare-do/aspire-interop
    ```
  - Keep the final integration worktree (`d:\Work\projects\dXn\dXn.SignalR-wt-server`) and branch (`feat/signalr-server-cloudflare-do`) intact for user review. Do **not** merge into `master` or push unless explicitly asked.

## Worker Roster

| Worker | Role | Workspace | Target Worktree | Wave | Depends On | Owned Paths | Brief |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `workspace-proto` | Workspace & Protocol Engineer | `inherit` | `..\dXn.SignalR-wt-server` | 0 | — | Root `Cargo.toml`, `release-plz.toml`, `.gitignore`, `.github/workflows/*`, `crates/dxn-signalr-client/**`, `crates/dxn-signalr-protocol/**`, `tests/*/Cargo.toml`, `dotnet/**` (workspace/cleanup updates), `AGENTS.md`/`CLAUDE.md`/`README.md`/`docs/**`/`website/**`/`.claude/skills/**` (cleanup), remove `.agentx/**`, initial `tests/parity/test-parity-manifest.json` | [workers/workspace-proto.md](./workers/workspace-proto.md) |
| `server-tests` | Test Parity & API Architect | `inherit` | `..\dXn.SignalR-wt-server` | 1 | `workspace-proto` | `tests/parity/test-parity-manifest.json`, root `Cargo.toml` (members/exclude), `crates/dxn-signalr-macros/**` (skeleton), `crates/dxn-signalr-server/**` (frozen API + cloned tests), `crates/dxn-signalr-server-tokio/**` (frozen API + cloned tests), `crates/dxn-signalr-cloudflare/**` (skeleton) | [workers/server-tests.md](./workers/server-tests.md) |
| `server-core` | Server Core & Macros Engineer | `inherit` | `..\dXn.SignalR-wt-server-core` | 2 | `server-tests` | `crates/dxn-signalr-macros/**`, `crates/dxn-signalr-server/**` | [workers/server-core.md](./workers/server-core.md) |
| `server-tokio` | Tokio HTTP/Transport Engineer | `inherit` | `..\dXn.SignalR-wt-server-tokio` | 2 | `server-tests` | `crates/dxn-signalr-server-tokio/**` | [workers/server-tokio.md](./workers/server-tokio.md) |
| `cloudflare-adapter` | Cloudflare DO Adapter Engineer | `inherit` | `..\dXn.SignalR-wt-cloudflare` | 3 | `server-core`, `server-tokio` | `crates/dxn-signalr-cloudflare/**`, `tests/cloudflare-fixture/**` | [workers/cloudflare-adapter.md](./workers/cloudflare-adapter.md) |
| `aspire-interop` | Aspire E2E & Docs Engineer | `inherit` | `..\dXn.SignalR-wt-aspire` | 3 | `server-core`, `server-tokio` | `tests/rust-test-server/**`, `dotnet/**`, `tools-node/**`, `README.md`, `docs/**`, `.claude/skills/dxn-signalr/**`, `AGENTS.md`, `CLAUDE.md` | [workers/aspire-interop.md](./workers/aspire-interop.md) |
| `verifier` | Independent Parity Verifier | `inherit` | `..\dXn.SignalR-wt-server` | 4 | `cloudflare-adapter`, `aspire-interop` | Read-only verification & parity audit inside integration worktree | [workers/verifier.md](./workers/verifier.md) |

> **Workspace note:** Every worker runs with `workspace: "inherit"` pointed explicitly at its assigned absolute worktree path in its brief, ensuring deterministic Windows paths, clean isolation from the primary checkout, and zero conflicts on Cargo manifests or Aspire paths.

## Execution Waves & Coordinator Choreography

### Pre-flight — Create Integration Worktree & Check Upstream Snapshot
1. Confirm the primary checkout (`d:\Work\projects\dXn\dXn.SignalR`) is clean on `master` (`git status --short`) and verify `d:\Work\projects\dXn\dXn.SignalR\artifacts-temp\upstream-aspnetcore-signalr\src\SignalR` exists (if missing, run the sparse-clone fallback in [context.md](./context.md)).
2. Create the integration worktree:
   ```powershell
   git worktree add -b feat/signalr-server-cloudflare-do ..\dXn.SignalR-wt-server master
   ```
3. Set the swarm title (`Port SignalR Server and Cloudflare DO Adapter`) and write `plan.json` matching the Swarm Overview above. Remember to add `monitor` if `swarm_monitor` is in your skill list.
4. Pass the exact absolute worktree path explicitly in every worker's brief. Never edit source files in `d:\Work\projects\dXn\dXn.SignalR`.

### Wave 0 — Workspace Reorganization, Cleanup & Shared Protocol (`workspace-proto`)
1. Spawn `workspace-proto` (`workspace: "inherit"`) pointed at `d:\Work\projects\dXn\dXn.SignalR-wt-server` with [workers/workspace-proto.md](./workers/workspace-proto.md).
2. Wait for `@coordinator [done]` from `workspace-proto`.
3. Verify inside `d:\Work\projects\dXn\dXn.SignalR-wt-server`:
   - `cargo test -p dxn-signalr-protocol --all-features` (all 122 protocol parity tests + existing codec/framing/proptest tests green)
   - `cargo test -p dxn-signalr-client --features messagepack`
   - `cargo check -p dxn-signalr-client --target wasm32-unknown-unknown --all-features --lib`
   - `cargo check -p dxn-signalr-protocol --target wasm32-unknown-unknown --all-features --lib`
   - `dotnet test dotnet/dXn.SignalR.E2E.Tests --filter "Category=WorkflowContract|Category=Repository|Category=Catalog|Category=Toolchain"`
4. Ensure Wave 0 is cleanly committed on `feat/signalr-server-cloudflare-do` before starting Wave 1. Kill `workspace-proto` once landed (or keep parked if quick fixes are expected).

### Wave 1 — Test-First Parity Suite & Frozen Server API Contracts (`server-tests`)
1. Spawn `server-tests` (`workspace: "inherit"`) pointed at `d:\Work\projects\dXn\dXn.SignalR-wt-server` with [workers/server-tests.md](./workers/server-tests.md).
2. Wait for `@coordinator [done]` from `server-tests`.
3. Verify inside `d:\Work\projects\dXn\dXn.SignalR-wt-server`:
   - `tests/parity/test-parity-manifest.json` accounts for **all 797** upstream ASP.NET Core SignalR tests with zero unmapped entries.
   - `cargo check --workspace --tests --all-features` compiles cleanly (stubbed `todo!()` implementations; tests compile and fail only on unimplemented bodies).
   - `cargo check -p dxn-signalr-server --target wasm32-unknown-unknown --all-features --lib` compiles cleanly with zero Tokio/browser deps.
4. Commit Wave 1 cleanly on `feat/signalr-server-cloudflare-do` before creating Wave 2 worktrees.

### Wave 2 — Parallel Server Implementation (`server-core` || `server-tokio`)
1. From the primary checkout, create per-worker worktrees branching from Wave 1's `feat/signalr-server-cloudflare-do`:
   ```powershell
   git worktree add -b feat/signalr-server-cloudflare-do/server-core ..\dXn.SignalR-wt-server-core feat/signalr-server-cloudflare-do
   git worktree add -b feat/signalr-server-cloudflare-do/server-tokio ..\dXn.SignalR-wt-server-tokio feat/signalr-server-cloudflare-do
   ```
2. Spawn `server-core` (pointed at `..\dXn.SignalR-wt-server-core`) and `server-tokio` (pointed at `..\dXn.SignalR-wt-server-tokio`) in parallel.
3. Monitor the board for any frozen-interface clarification requests; if a shared signature in `dxn-signalr-server` truly needs adjustment, coordinate the exact change explicitly across both workers before merging.
4. Once both post `[done]` with clean commits on their branches, land them into `d:\Work\projects\dXn\dXn.SignalR-wt-server` (`feat/signalr-server-cloudflare-do`) in order:
   - First merge `feat/signalr-server-cloudflare-do/server-core` (`git merge --no-ff`).
   - Then merge `feat/signalr-server-cloudflare-do/server-tokio` (`git merge --no-ff`).
5. Run the integrated server test suite inside `..\dXn.SignalR-wt-server`:
   - `cargo test -p dxn-signalr-protocol -p dxn-signalr-macros -p dxn-signalr-server -p dxn-signalr-server-tokio --all-features`
   - If any functional test in `dxn-signalr-server-tokio` exercising `dxn-signalr-server` reveals an integration edge case after merge, assign the fix directly to `server-core` or `server-tokio` inside `..\dXn.SignalR-wt-server` (sequentially, no overlap) until 100% green, and commit cleanly before Wave 3.

### Wave 3 — Parallel Cloudflare Durable Objects & Aspire Interop (`cloudflare-adapter` || `aspire-interop`)
1. Create per-worker worktrees branching from Wave 2's `feat/signalr-server-cloudflare-do`:
   ```powershell
   git worktree add -b feat/signalr-server-cloudflare-do/cloudflare-adapter ..\dXn.SignalR-wt-cloudflare feat/signalr-server-cloudflare-do
   git worktree add -b feat/signalr-server-cloudflare-do/aspire-interop ..\dXn.SignalR-wt-aspire feat/signalr-server-cloudflare-do
   ```
2. Spawn `cloudflare-adapter` (pointed at `..\dXn.SignalR-wt-cloudflare`) and `aspire-interop` (pointed at `..\dXn.SignalR-wt-aspire`) in parallel. Both implement against the frozen Cloudflare fixture contract in [context.md](./context.md) (`tests/cloudflare-fixture/` endpoints `/health`, `/test`, `/hubs/chat`, `/__dispatch` and `wrangler.toml` bindings).
3. Once both post `[done]` with clean commits, land them into `d:\Work\projects\dXn\dXn.SignalR-wt-server` in order:
   - First merge `feat/signalr-server-cloudflare-do/cloudflare-adapter`.
   - Then merge `feat/signalr-server-cloudflare-do/aspire-interop`.
4. Run integrated Cloudflare `wrangler dev` + Aspire E2E checks inside `..\dXn.SignalR-wt-server`; fix any fixture/AppHost wiring issues via the owning worker before Wave 4.

### Wave 4 — Independent Verification & Cleanup (`verifier`)
1. Spawn `verifier` (`workspace: "inherit"`) pointed at `d:\Work\projects\dXn\dXn.SignalR-wt-server` with [workers/verifier.md](./workers/verifier.md).
2. Route any findings back to the owning worker, land fixes on `feat/signalr-server-cloudflare-do`, and have `verifier` re-check.
3. Once `verifier` posts `[done]` with all gates green:
   - Kill finished workers (never kill `monitor` unless requested).
   - Remove the 4 temporary per-worker worktrees and branches (`..\dXn.SignalR-wt-server-core`, `..\dXn.SignalR-wt-server-tokio`, `..\dXn.SignalR-wt-cloudflare`, `..\dXn.SignalR-wt-aspire`).
   - Verify primary checkout `d:\Work\projects\dXn\dXn.SignalR` has clean `git status --short` on `master`.
   - Post `[done] <summary>` on the board and report the completed integration worktree (`d:\Work\projects\dXn\dXn.SignalR-wt-server`, branch `feat/signalr-server-cloudflare-do`) to the user.

## Ready-to-Use `/swarm` Kickoff Prompt

```text
/swarm Implement the plan in `todo/26-12-04-signalr-server-cloudflare-do/` inside dedicated git worktrees (do not modify the main checkout directly).

Start by reading `todo/26-12-04-signalr-server-cloudflare-do/README.md` and `todo/26-12-04-signalr-server-cloudflare-do/context.md`.
Create the integration worktree defined in `README.md` before spawning Wave 0, and pass each worker its assigned worktree path explicitly in its brief.
Set the swarm title and write the Swarm UI overview `plan.json` matching the Overview section in `README.md`.
Execute the waves in order (Wave 0 -> Wave 1 -> Wave 2 parallel -> Wave 3 parallel -> Wave 4 verification), spawning each worker with the assignment from its brief in `todo/26-12-04-signalr-server-cloudflare-do/workers/<worker>.md` (and pointing it at `context.md` and its assigned worktree).
Land each wave's changes cleanly into the integration worktree before starting dependent waves, run the final verification wave inside that worktree, clean up temporary per-worker worktrees, keep the primary checkout untouched on `master`, and do not merge to `master` or push unless asked.
```
