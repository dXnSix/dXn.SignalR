# Worker Brief: `server-core`

- **Role:** Runtime-Agnostic Server Core & Proc-Macros Engineer
- **Workspace:** `inherit`
- **Target Worktree:** `d:\Work\projects\dXn\dXn.SignalR-wt-server-core` (per-worker worktree branched from Wave 1 — never edit `d:\Work\projects\dXn\dXn.SignalR`)
- **Wave:** 2 — Parallel Track A with `server-tokio` (depends on: `server-tests` landed on `feat/signalr-server-cloudflare-do`)
- **Thread:** `t-rust-server`

## Read First

1. `todo/26-12-04-signalr-server-cloudflare-do/context.md`
2. Wave 1 board summary and frozen stubs inside `d:\Work\projects\dXn\dXn.SignalR-wt-server-core`:
   - `crates/dxn-signalr-protocol/src/`
   - `crates/dxn-signalr-macros/src/`
   - `crates/dxn-signalr-server/src/` and `crates/dxn-signalr-server/tests/`
3. Read-only upstream reference (`d:\Work\projects\dXn\dXn.SignalR\artifacts-temp\upstream-aspnetcore-signalr\src\SignalR`):
   - `server/Core/src/**` (74 files, 7,157 LOC)
   - `common/Shared/{MessageBuffer,ClientResultsManager,AsyncEnumerableAdapters}.cs`

## Ownership & Boundaries

- **You own (strictly inside `d:\Work\projects\dXn\dXn.SignalR-wt-server-core`):**
  - `crates/dxn-signalr-macros/**`
  - `crates/dxn-signalr-server/**`
- **Do NOT modify:**
  - The primary checkout `d:\Work\projects\dXn\dXn.SignalR`.
  - `crates/dxn-signalr-server-tokio/**` (owned in parallel by `server-tokio` in Wave 2!).
  - `crates/dxn-signalr-protocol/**`, `crates/dxn-signalr-client/**`, `crates/dxn-signalr-cloudflare/**`, root `Cargo.toml`, `dotnet/**`, or `tests/parity/test-parity-manifest.json`.
  - If you find an unavoidable bug in `dxn-signalr-protocol` or a needed change to a frozen trait used by `server-tokio`, post to `@coordinator` on the board immediately instead of editing outside your ownership.

## Tasks

1. Verify `git rev-parse --show-toplevel` equals `d:\Work\projects\dXn\dXn.SignalR-wt-server-core` on branch `feat/signalr-server-cloudflare-do/server-core`.
2. **Implement `crates/dxn-signalr-macros`:**
   - `#[hub]` macro on an `impl` block generating method dispatch tables, case-insensitive method lookup, no-overloading compile-time validation, typed argument extraction (including `HubCallerContext`, `HubCallerClients`, `GroupManager`, `CancellationToken`, and client upload streams), `#[hub_method("CustomName")]` override support, and optional method-level authorization attribute metadata (`#[authorize(...)]`).
   - `#[hub_client]` macro on a client trait generating a zero-reflection strongly-typed client proxy struct implementing `Hub<TClient>` / `HubClients<TClient>` / `HubCallerClients<TClient>` (supporting both one-way `send` methods and `invoke` methods returning client results!).
3. **Implement `crates/dxn-signalr-server` (100% Runtime-Agnostic, `MaybeSend`/`MaybeSendSync`, Zero Tokio/DOM/Worker Deps):**
   - **Sans-I/O `ConnectionMachine` (`src/machine.rs`):** Panic-free (`deny(unwrap_used, expect_used, panic, indexing_slicing)`) deterministic `step_connection(&mut ConnectionSnapshot, RawFrame, now_ms, &HubOptions) -> Vec<ServerAction>` handling:
     - JSON handshake (`{"protocol":...}\x1e`, protocol resolution against `SupportedProtocols`, coalesced trailing frames, error response + close).
     - `TextRecords` (`0x1E`) and `BinaryRecords` (LEB128 VarInt) framing with `MaximumReceiveMessageSize` enforcement (32 KB default).
     - All 9 message types (`Invocation`, `StreamItem`, `Completion`, `StreamInvocation`, `CancelInvocation`, `Ping`, `Close`, `Ack`, `Sequence`, unknown type ignored).
   - **Hub Runtime & Connection Loop (`src/connection.rs`, `src/dispatcher.rs`):**
     - `HubConnectionHandler`: handshake timeout (15s), keep-alive (15s), client timeout (30s, disabled on LongPolling), `OnConnectedAsync`, `OnDisconnectedAsync(err)`, `OnAuthenticationRefreshedAsync` (serialized via `MaximumParallelInvocationsPerClient`, client results disallowed), clean `CloseMessage` on shutdown, upload stream & buffer cleanup.
     - `DefaultHubDispatcher`: case-insensitive method lookup, parameter binding with binding-failure reporting, `MaximumParallelInvocationsPerClient` semaphore (default 1, bypassed by streaming invocations), `HubException` passthrough vs generic error when `enable_detailed_errors = false`, method-level authorization checks.
   - **Hub Filters (`src/filter.rs`):** Composable `IHubFilter` middleware chain wrapping `invoke_method`, `on_connected`, and `on_disconnected` in registration order with argument mutation, short-circuiting, and error interception.
   - **Streaming (`src/streaming.rs`):**
     - Server-to-client streaming (`StreamInvocation` → `0..N` `StreamItem` → `Completion`, respecting `CancelInvocation` cancellation token).
     - Client-to-server upload streaming (`StreamTracker`, bounded channel capacity `StreamBufferCapacity = 10`, multiple streams per invocation, error propagation, cleanup on disconnect).
   - **Client Results (`src/client_results.rs`):** `ClientResultsManager` + `ISingleClientProxy::invoke_core<T>`, unique invocation IDs, timeout/disconnect cancellation, `HubException` on client error, disallowing calls inside `OnConnectedAsync`/`OnAuthenticationRefreshedAsync`, `RawResult` forwarding support for scaleout.
   - **Lifetime Manager, Groups & Broadcast Optimization (`src/lifetime.rs`, `src/store.rs`, `src/groups.rs`, `src/serialized.rs`):**
     - `DefaultHubLifetimeManager`, `HubConnectionStore`, `HubGroupList` (with automatic disconnect cleanup), `SerializedHubMessage` (serialize once per protocol across fan-out recipients), per-recipient fault isolation (one failing socket never aborts a broadcast).
     - Full `IHubClients` / `IHubCallerClients` / `IHubContext` (`All`, `AllExcept`, `Client`, `Clients`, `Group`, `GroupExcept`, `Groups`, `User`, `Users`, `Caller`, `Others`, `OthersInGroup`).
   - **Stateful Reconnect (`MessageBuffer`):** Bounded outbound replay buffer (`stateful_reconnect_buffer_size = 100_000`), monotonic 1-based sequence IDs, periodic `Ack` emission, `Sequence` exchange on resume, duplicate suppression.
   - **Make ALL Cloned Tests Green:** Drive every test in `crates/dxn-signalr-server/tests/*` and `crates/dxn-signalr-macros/tests/*` to 100% pass without weakening any upstream assertion!

## Acceptance Criteria & Verification

- [ ] 100% of cloned tests in `crates/dxn-signalr-server` (Hub/Dispatcher, LifetimeManager + 12 spec tests, Filters, Streaming, ClientResults, StatefulReconnect, Auth/Refresh, Macros/TypedClient) pass.
- [ ] `dxn-signalr-server` has zero Tokio/Hyper/browser/worker dependencies and compiles cleanly on `wasm32-unknown-unknown`.
- [ ] Run and pass inside `d:\Work\projects\dXn\dXn.SignalR-wt-server-core`:
  ```powershell
  cargo fmt --all --check
  cargo clippy -p dxn-signalr-macros -p dxn-signalr-server --all-targets --all-features -- -D warnings
  cargo check -p dxn-signalr-server --target wasm32-unknown-unknown --all-features --lib
  cargo test -p dxn-signalr-macros -p dxn-signalr-server --all-features
  $env:RUSTDOCFLAGS="-D warnings"; cargo doc -p dxn-signalr-macros -p dxn-signalr-server --all-features --no-deps
  ```
- [ ] Commit all changes cleanly on branch `feat/signalr-server-cloudflare-do/server-core` ready for merge into `..\dXn.SignalR-wt-server`.

## Reporting & Handoff

When finished, post `@coordinator [done] ...` on the board including:
- Worktree path (`d:\Work\projects\dXn\dXn.SignalR-wt-server-core`) and branch/commit hash.
- Exact test pass counts per test file in `dxn-signalr-macros` and `dxn-signalr-server`.
- Confirmation of clean `wasm32-unknown-unknown` build and zero Clippy/rustdoc warnings.
- Any integration notes for merging with `server-tokio` and for `cloudflare-adapter` (Wave 3).
