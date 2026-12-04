# Worker Brief: `workspace-proto`

- **Role:** Workspace & Protocol Foundation Engineer
- **Workspace:** `inherit`
- **Target Worktree:** `d:\Work\projects\dXn\dXn.SignalR-wt-server` (assigned by `@coordinator` — never edit `d:\Work\projects\dXn\dXn.SignalR`)
- **Wave:** 0 (depends on: none)
- **Thread:** `t-workspace-protocol`

## Read First

1. `todo/26-12-04-signalr-server-cloudflare-do/context.md`
2. Inside your assigned worktree (`d:\Work\projects\dXn\dXn.SignalR-wt-server`):
   - `Cargo.toml`, `build.rs`, `release-plz.toml`, `.gitignore`, `.github/workflows/*.yml`
   - `src/platform.rs`, `src/error.rs`, `src/protocol/*.rs`, `src/communication/{transport,liveness,stateful}.rs`
   - `tests/wasm-fixture/Cargo.toml`, `tests/e2e-scenarios/Cargo.toml`, `tests/android-harness/Cargo.toml`
   - `dotnet/dXn.SignalR.E2E.Tests/src/Contracts/*.cs`, `Scenarios/CellRunners.cs`, `Scenarios/MobileCellRunners.cs`, `Performance/*.cs`
   - `AGENTS.md`, `CLAUDE.md`, `README.md`, `docs/releasing.md`
3. Read-only upstream reference (`d:\Work\projects\dXn\dXn.SignalR\artifacts-temp\upstream-aspnetcore-signalr\src\SignalR`):
   - `common/SignalR.Common/src/`, `common/Http.Connections.Common/src/`, `common/Protocols.Json/src/`, `common/Protocols.MessagePack/src/`, `common/Shared/`
   - `common/SignalR.Common/test/` (all 122 tests across 14 test files)
   - `docs/specs/HubProtocol.md`, `docs/specs/TransportProtocols.md`

## Ownership & Boundaries

- **You own (Wave 0 sole writer inside `d:\Work\projects\dXn\dXn.SignalR-wt-server`):**
  - Root `Cargo.toml` (convert to pure virtual `[workspace]`)
  - `crates/dxn-signalr-protocol/**` `(new)`
  - `crates/dxn-signalr-client/**` `(new — moved & renamed from root src/, build.rs, tests/, benches/)`
  - `tests/wasm-fixture/Cargo.toml`, `tests/e2e-scenarios/Cargo.toml`, `tests/android-harness/Cargo.toml` (update dependency name/path to `dxn-signalr-client` at `../../crates/dxn-signalr-client`)
  - `tests/parity/test-parity-manifest.json` `(new — populated for SignalR.Common.Tests 122 tests)`
  - `release-plz.toml`, `.github/workflows/{quality,e2e,perf,release-plz}.yml`, `.gitignore`
  - `dotnet/dXn.SignalR.E2E.Tests/src/**` and `dotnet/dXn.SignalR.AppHost/src/**` (workspace `-p dxn-signalr-client` updates + removing `RayX` comments)
  - Cleanup of all `RayX`, `RayX.GameX`, `rayx_devkit`, and unrelated consumer mentions across `AGENTS.md`, `CLAUDE.md`, `README.md`, `docs/**`, `website/**`, `.claude/skills/dxn-signalr/**`
  - Removal of `.agentx/**` directory and the `<!-- agentx:begin --> ... <!-- agentx:end -->` section in `AGENTS.md`/`CLAUDE.md`
- **Do NOT modify:**
  - The primary checkout `d:\Work\projects\dXn\dXn.SignalR` or anything inside `artifacts-temp/upstream-aspnetcore-signalr/`.
  - Do NOT create `crates/dxn-signalr-server*` or `crates/dxn-signalr-cloudflare` yet (Wave 1 owns scaffolding those crates).

## Tasks

1. Verify `git rev-parse --show-toplevel` equals `d:\Work\projects\dXn\dXn.SignalR-wt-server` on branch `feat/signalr-server-cloudflare-do`.
2. **Convert to Pure Virtual Workspace & Rename Client Crate:**
   - Move `src/`, `build.rs`, `tests/public_*.rs`, `tests/documentation_examples.rs`, `tests/e2e/`, `tests/perf/`, `benches/` into `crates/dxn-signalr-client/` with package name `dxn-signalr-client` (`lib.name = "dxn_signalr_client"` or document re-export conventions cleanly; keep `crate-type = ["rlib"]`, `publish = false`, and all existing client features/cfgs).
   - Convert root `Cargo.toml` into a pure virtual `[workspace]` with `members = ["crates/dxn-signalr-protocol", "crates/dxn-signalr-client"]` and `exclude = ["tests/wasm-fixture", "tests/e2e-scenarios", "tests/android-harness", "tests/rust-test-server", "tests/cloudflare-fixture"]`, plus `[workspace.package]` for single lockstep versioning.
   - Update `tests/wasm-fixture/Cargo.toml`, `tests/e2e-scenarios/Cargo.toml`, `tests/android-harness/Cargo.toml` and their Rust imports to point at `dxn-signalr-client = { path = "../../crates/dxn-signalr-client", ... }`.
   - Delete the uncompiled orphan `src/protocol/close.rs`.
3. **Extract & Complete `crates/dxn-signalr-protocol` `(new)`:**
   - Extract shared pure-Rust modules with **zero** Tokio/Hyper/browser/DOM dependencies: `platform` (`MaybeSend`, `MaybeSendSync`, `BoxFuture`, `LockExt`), `hub_protocol`, `transport`, `negotiate`, `handshake`, `framing` (`TextRecords`, `BinaryRecords`), `codec`, `invoke`, `msgpack`, `stateful` (`Ack`, `Sequence`, `StatefulMessageBuffer`), `case_insensitive`, `liveness` (`LivenessConfig`, `LivenessClock`, `LivenessTracker`), and lean `ProtocolError`.
   - Preserve `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing))]` and `#![warn(missing_docs)]`.
   - Close all **8 server-symmetry gaps** documented in `context.md` §3.2:
     1. Decode inbound `StreamInvocation` (type `4`).
     2. Decode inbound `CancelInvocation` (type `5`).
     3. Preserve `headers` and `stream_ids` on inbound `Invocation` (1), `StreamItem` (2), `Completion` (3).
     4. Encode outbound `Close` (7) with optional `error: Option<&str>` and `allow_reconnect: bool` (JSON + MessagePack).
     5. Server-side `parse_handshake_request` (splitting at first `0x1E`, preserving coalesced trailing bytes) and `encode_handshake_response`.
     6. Server-side `NegotiateResponseV0`/`V1`, `NegotiateRedirect`, `NegotiateError`, `tokenLifetimeSeconds`, `useStatefulReconnect`, and protocol `version = 2` support (`is_version_supported(v) => v == 1 || v == 2`).
     7. Optional headers on outbound `Completion` and `StreamItem`.
     8. Clean mapping from `ProtocolError` into `dxn_signalr_client::Error` preserving client error semantics.
   - Update `crates/dxn-signalr-client` to depend on `dxn-signalr-protocol` and re-export all existing public types (`HubProtocolKind`, `TransportKind`, `Transports`, etc.).
4. **Port 100% of Upstream `Microsoft.AspNetCore.SignalR.Common.Tests` (122 tests):**
   - Port every behavioral/protocol/framing/handshake/JSON/MessagePack test from `common/SignalR.Common/test/` into `crates/dxn-signalr-protocol/tests/protocol_parity.rs` (preserving every `[Theory]` case).
   - Create `tests/parity/test-parity-manifest.json` `(new)` recording all 122 `SignalR.Common.Tests` entries (mapping ported tests to exact Rust test names and explicitly logging `.NET`-only internals such as `NewtonsoftJsonHubProtocolTests`, `MemoryBufferWriterTests`, `Utf8BufferTextReaderTests`, `Utf8BufferTextWriterTests` with clear `exclusion_reason`).
5. **Cleanup Unrelated Mentions & Remove `.agentx/`:**
   - Remove `.agentx/` completely (`git rm -r .agentx`) and remove the AgentX section from `AGENTS.md`/`CLAUDE.md` and `.agentx/` ignore entries from `.gitignore`.
   - Remove all `RayX`, `RayX.GameX`, `rayx_devkit`, and unrelated external-consumer mentions from `AGENTS.md`, `CLAUDE.md`, `README.md`, `docs/09-platforms.md`, `docs/14-testing.md`, `docs/releasing.md`, `website/**`, `.claude/skills/dxn-signalr/**`, and comments in `dotnet/dXn.SignalR.AppHost/src/{AppHost,ThreadedWasm,WasmBindgenToolchain}.cs` and `dotnet/dXn.SignalR.E2E.Tests/src/Contracts/ThreadedWasmBuildTests.cs`.
   - Update `README.md` / `docs/` / `documentation_examples.rs` crate imports (`dxn_signalr_client`) so `documentation_examples` compiles cleanly.
6. **Update CI, Aspire Contracts & Single Lockstep `release-plz` Config:**
   - Update `dotnet/dXn.SignalR.E2E.Tests/src/Contracts/Cargo.cs` (`PackageAsync` selects by package name `dxn-signalr-client`, `NormalGraphAsync` passes `-p dxn-signalr-client`), plus `ManifestHygieneTests`, `MobileTlsTests`, `WasmGatingTests`, `WasmTransportTests`, `ThreadedWasmBuildTests`, `RepositoryTests`, `WorkflowContractTests`, `ReleaseAutomationTests`, `ReleaseConsumptionTests`, `CellRunners`, `MobileCellRunners`, and `Performance/*` for the new virtual workspace paths and `-p dxn-signalr-client`.
   - Update `.github/workflows/{quality,e2e,perf,release-plz}.yml` cache keys (`Cargo.toml`, `crates/*/Cargo.toml`) and `-p` / `--workspace` flags.
   - Configure `release-plz.toml` (and `.github/workflows/release-plz.yml` if needed for `git_only = true` single-tag lockstep behavior) for single lockstep `vX.Y.Z` tag and GitHub Release across all workspace crates; test with `release-plz update --dry-run` (if installed locally) and document any nuance clearly.

## Acceptance Criteria & Verification

- [ ] Zero hits for `RayX` / `RayX.GameX` / `rayx_devkit` across active docs, skills, website, `.NET` comments, and Rust code, and `.agentx/` is completely removed.
- [ ] `crates/dxn-signalr-protocol` has zero runtime/DOM deps and compiles cleanly for both host and `wasm32-unknown-unknown`.
- [ ] All 122 `SignalR.Common.Tests` entries are accounted for in `tests/parity/test-parity-manifest.json` and every ported test passes.
- [ ] Run and pass inside `d:\Work\projects\dXn\dXn.SignalR-wt-server`:
  ```powershell
  cargo fmt --all --check
  cargo clippy --workspace --all-targets --all-features -- -D warnings
  cargo clippy -p dxn-signalr-client --test e2e --all-features -- -D warnings
  cargo check -p dxn-signalr-protocol --target wasm32-unknown-unknown --all-features --lib
  cargo check -p dxn-signalr-client --target wasm32-unknown-unknown --all-features --lib
  cargo test --workspace --all-features
  $env:RUSTDOCFLAGS="-D warnings"; cargo doc --workspace --all-features --no-deps
  dotnet build dXn.SignalR.slnx
  dotnet test dotnet/dXn.SignalR.E2E.Tests --filter "Category=WorkflowContract|Category=Repository|Category=Catalog|Category=Toolchain|Category=Platform"
  ```
- [ ] Commit all Wave 0 work cleanly on branch `feat/signalr-server-cloudflare-do` with Conventional Commits.

## Reporting & Handoff

When finished, post `@coordinator [done] ...` on the board including:
- Worktree path (`d:\Work\projects\dXn\dXn.SignalR-wt-server`) and commit hash(es) on `feat/signalr-server-cloudflare-do`.
- Summary of extracted `dxn-signalr-protocol` APIs, 122-test parity counts (`ported` vs `excluded`), cleanup hits removed, and `release-plz` lockstep verification result.
- Exact verification commands run and their pass status.
- Any notes for `server-tests` (Wave 1).
