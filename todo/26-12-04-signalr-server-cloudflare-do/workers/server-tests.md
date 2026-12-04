# Worker Brief: `server-tests`

- **Role:** Test Parity & Server API Contract Architect
- **Workspace:** `inherit`
- **Target Worktree:** `d:\Work\projects\dXn\dXn.SignalR-wt-server` (assigned by `@coordinator` — never edit `d:\Work\projects\dXn\dXn.SignalR`)
- **Wave:** 1 (depends on: `workspace-proto` landed cleanly on `feat/signalr-server-cloudflare-do`)
- **Thread:** `t-parity-suite`

## Read First

1. `todo/26-12-04-signalr-server-cloudflare-do/context.md` (especially §3.3 Frozen Traits and §3.5 Parity Manifest Schema)
2. Wave 0 outputs in `d:\Work\projects\dXn\dXn.SignalR-wt-server`:
   - `Cargo.toml`
   - `crates/dxn-signalr-protocol/src/lib.rs`
   - `tests/parity/test-parity-manifest.json`
3. Read-only upstream ASP.NET Core SignalR reference (`d:\Work\projects\dXn\dXn.SignalR\artifacts-temp\upstream-aspnetcore-signalr\src\SignalR`):
   - Public API contracts: `server/Core/src/PublicAPI.Shipped.txt`, `server/SignalR/src/PublicAPI.Shipped.txt`, `common/Http.Connections/src/PublicAPI.Shipped.txt`, `common/SignalR.Common/src/PublicAPI.Shipped.txt`
   - All remaining upstream test projects (675 tests across 40 test files):
     - `server/SignalR/test/Microsoft.AspNetCore.SignalR.Tests/` (383 tests)
     - `server/Specification.Tests/src/` (35 tests: 12 `HubLifetimeManagerTestBase` + 23 `ScaleoutHubLifetimeManagerTests`)
     - `common/Http.Connections/test/` (257 tests)

## Ownership & Boundaries

- **You own (Wave 1 sole writer inside `d:\Work\projects\dXn\dXn.SignalR-wt-server`):**
  - Root `Cargo.toml` (add `crates/dxn-signalr-macros`, `crates/dxn-signalr-server`, `crates/dxn-signalr-server-tokio`, `crates/dxn-signalr-cloudflare` to `[workspace] members`, keeping `tests/rust-test-server` and `tests/cloudflare-fixture` in `exclude`; update `release-plz.toml` with the new workspace crates)
  - `tests/parity/test-parity-manifest.json` (complete to **all 797 upstream tests**)
  - `crates/dxn-signalr-macros/**` `(new — crate manifest + proc-macro entrypoints & compile-ready stub expansion)`
  - `crates/dxn-signalr-server/**` `(new — complete frozen public API surface with todo!() stubs + cloned test suites for all Core/Hub/Dispatcher/LifetimeManager/Filter/Streaming/ClientResult/StatefulReconnect/Auth/Specification tests)`
  - `crates/dxn-signalr-server-tokio/**` `(new — complete frozen public host API surface with todo!() stubs + cloned test suites for all Http.Connections/Negotiation/Transports/AuthRefresh/Functional tests)`
  - `crates/dxn-signalr-cloudflare/**` `(new — minimal Cargo.toml + lib.rs skeleton so workspace resolves cleanly; full implementation belongs to Wave 3)`
- **Do NOT modify:**
  - The primary checkout `d:\Work\projects\dXn\dXn.SignalR` or `artifacts-temp/`.
  - `crates/dxn-signalr-client/**` or `dotnet/**` (unless a trivial workspace contract test update is needed — if so, coordinate with `@coordinator` first).
  - Do NOT implement the full runtime bodies of `dxn-signalr-server` or `dxn-signalr-server-tokio` here — your job is **freezing 100% of the public API contracts and cloning 100% of the upstream test suite first** so Wave 2 parallel workers (`server-core` and `server-tokio`) execute cleanly against exact, compiling test targets!

## Tasks

1. Verify `git rev-parse --show-toplevel` equals `d:\Work\projects\dXn\dXn.SignalR-wt-server` on `feat/signalr-server-cloudflare-do`.
2. **Design & Freeze 100% of Server Public API Surface (`dxn-signalr-server` + `dxn-signalr-macros` + `dxn-signalr-server-tokio`):**
   - Cross-check every symbol in upstream `PublicAPI.Shipped.txt` so no server capability is missed:
     - `dxn-signalr-server` (zero Tokio/browser/worker deps, `MaybeSend`/`MaybeSendSync` throughout):
       - `Hub` trait (`on_connected`, `on_disconnected`, `on_authentication_refreshed`), `HubBuilder` / manual method registration (macro-free API)
       - `HubCallerContext` (`connection_id`, `user_identifier`, `user`, `items`, `features`, `connection_aborted`, `abort()`)
       - `ClientProxy` (`send_core`, `send`), `SingleClientProxy` (`invoke_core<T>`, `invoke<T>`), `HubClients` (`all`, `all_except`, `client`, `clients`, `group`, `group_except`, `groups`, `user`, `users`), `HubCallerClients` (`caller`, `others`, `others_in_group`), `GroupManager` (`add_to_group`, `remove_from_group`), `HubContext<H>` / typed `HubContext<H, C>`
       - `HubLifetimeManager`, `DefaultHubLifetimeManager`, `HubConnectionStore`, `HubGroupList`, `SerializedHubMessage`, `UserIdProvider` / `DefaultUserIdProvider`, `HubActivator`
       - `HubFilter`, `HubInvocationContext`, `HubLifetimeContext`, `HubException`
       - `HubConnectionHandler`, `HubConnectionContext`, `DefaultHubDispatcher`, `StreamTracker`, `ClientResultsManager`, `HubOptions` (exact upstream defaults), authorization interfaces (`AuthorizePolicy`, `HubAuthorizationService`)
       - Sans-I/O `ConnectionMachine` (`ConnectionSnapshot`, `RawFrame`, `ServerAction`, `step_connection`) and runtime adapter traits (`FrameSink`, `GroupStore`, `Clock`, `TimerScheduler`) matching `context.md` §3.3 verbatim
       - Reusable generic spec runners exported behind a `test-support` feature: `run_lifetime_manager_spec` (12 tests) and `run_scaleout_lifetime_manager_spec` (all **23 tests** from `ScaleoutHubLifetimeManagerTests.cs`!) so both `DefaultHubLifetimeManager` and Wave 3's multi-shard Cloudflare DO backplane run the exact upstream spec!
     - `dxn-signalr-macros`: proc-macro signatures for `#[hub]`, `#[hub_method("CustomName")]`, `#[hub_client]` (strongly-typed `Hub<T>` client proxy).
     - `dxn-signalr-server-tokio`: `HttpConnectionDispatcher`, `HttpConnectionDispatcherOptions` (exact upstream defaults: `65_536` buffer sizes, `10s` send timeout, `90s` LP poll timeout, `5s` WS close timeout, `15s` disconnect timeout, `allow_stateful_reconnects`, `close_on_authentication_expiration`, `enable_authentication_refresh`, `on_authentication_refresh`, `maximum_authentication_expiration`), `HttpConnectionManager`, `NegotiateHandler`, `RefreshHandler`, `WebSocketsTransport`, `ServerSentEventsTransport`, `LongPollingTransport`, and Axum/Hyper router adapters (`SignalRRouterExt::map_hub`).
3. **Clone ALL Remaining 675 Upstream Tests into Structured, Selectable Rust Test Modules:**
   - Port tests preserving upstream test names (snake_case), assertions, and every `[Theory]` data case (using `rstest` or clean table-driven helpers):
     - In `crates/dxn-signalr-server/tests/`:
       - `hub_connection_handler.rs` (core dispatch, cancellation, activity/tracing, error handling, `HubException`, `MaximumParallelInvocationsPerClient`, `MaximumReceiveMessageSize`, handshake timeout, keep-alive, client timeout)
       - `lifetime_manager.rs` (`DefaultHubLifetimeManagerTests`, `HubGroupListTests`, `SerializedHubMessageTests`, `ClientProxyTests`, plus running the 12 `HubLifetimeManagerTestBase` specs)
       - `scaleout_spec.rs` (all 23 `ScaleoutHubLifetimeManagerTests` extracted as a reusable generic test suite ready for Wave 3's Cloudflare multi-shard backplane!)
       - `filters.rs` (all 23 `HubFilterTests`)
       - `streaming.rs` (all 40 server-to-client + client-to-server streaming & `StreamTrackerTests`)
       - `client_results.rs` (all 13 `HubConnectionHandlerTests.ClientResult`)
       - `stateful_reconnect.rs` (`MessageBufferTests` + handler stateful reconnect tests)
       - `auth_refresh.rs` (hub method authorization & `HubConnectionHandlerTests.AuthenticationRefresh`)
       - `macros_typed_client.rs` (behavioral parity for `TypedClientBuilderTests` / `HubMethodDescriptorTests` / `DefaultHubActivatorTests` / `DefaultHubProtocolResolverTests` via Rust traits + `#[hub]`/`#[hub_client]` macros)
     - In `crates/dxn-signalr-server-tokio/tests/`:
       - `http_connection_dispatcher.rs` (core dispatcher, status codes 200/204/400/404/409/500, negotiate v0/v1, `skipNegotiation`, stateful reconnect dispatch)
       - `http_connection_manager.rs` (`HttpConnectionManagerTests`, heartbeat, disconnect timeout)
       - `negotiate_protocol.rs` (`NegotiateProtocolTests`, `DefaultTransportFactoryTests`, `MapConnectionHandlerTests`)
       - `transports.rs` (`WebSocketsTests`, `LongPollingTests`, `ServerSentEventsTests`, `ServerSentEventsMessageFormatterTests`, `ServerSentEventsRequestDetectionTests`)
       - `auth_refresh.rs` (`HttpConnectionDispatcherTests.AuthenticationRefresh`, `ConnectionBindingRefresh`, auth expiration/identity tests)
       - `functional_e2e.rs` (`EndToEndTests`, `MapSignalRTests`, `WebSocketsTransportTests`, `UserAgentHeaderTest`)
   - Note on Wave 2 parallelism: ensure `crates/dxn-signalr-server-tokio/tests/` pure `Http.Connections` tests use a lightweight mock `ConnectionHandler` so `server-tokio` can make them 100% green in parallel during Wave 2 even before merging `server-core`! (Full Hub `functional_e2e.rs` tests exercise both crates together right after Wave 2 merge.)
4. **Complete `tests/parity/test-parity-manifest.json` to Exactly 797 Entries:**
   - Write a small validation test inside `crates/dxn-signalr-server/tests/parity_manifest_check.rs` that parses `tests/parity/test-parity-manifest.json` and asserts:
     - Total entries == `797` (matching upstream commit `d9f12370740b5a2a09b9f878d7ce77bf9c02dbb3`).
     - Zero duplicate `(upstream_file, upstream_test)` pairs.
     - Every `"ported"` entry specifies non-empty `rust_crate` and `rust_test`.
     - Every `"excluded"` entry specifies a non-empty `.NET`-runtime-only `exclusion_reason`.
5. **Create Minimal `crates/dxn-signalr-cloudflare/` Skeleton:**
   - `Cargo.toml` (with `worker` dependency gated cleanly for `wasm32-unknown-unknown` or host-mockable `DoPlatform` trait, `dxn-signalr-protocol`, `dxn-signalr-server`) and minimal `src/lib.rs` so `--workspace` builds cleanly while Wave 3 implements it.

## Acceptance Criteria & Verification

- [ ] `tests/parity/test-parity-manifest.json` covers **all 797** upstream tests with zero unmapped tests, and `parity_manifest_check` passes.
- [ ] All frozen public APIs compile cleanly across the workspace and every cloned test file compiles (`cargo check --workspace --tests --all-features` passes with zero errors!).
- [ ] `crates/dxn-signalr-server` compiles cleanly for `wasm32-unknown-unknown` with zero Tokio/browser/worker deps:
  ```powershell
  cargo fmt --all --check
  cargo check --workspace --tests --all-features
  cargo check -p dxn-signalr-server --target wasm32-unknown-unknown --all-features --lib
  cargo test -p dxn-signalr-protocol --all-features
  cargo test -p dxn-signalr-server --test parity_manifest_check
  ```
- [ ] Commit all Wave 1 scaffolding cleanly on branch `feat/signalr-server-cloudflare-do`.

## Reporting & Handoff

When finished, post `@coordinator [done] ...` on the board including:
- Exact breakdown of `tests/parity/test-parity-manifest.json` (`ported` count vs `excluded` count, summing to `797`, listing every excluded test group and why).
- Summary of frozen API traits/types in `dxn-signalr-server`, `dxn-signalr-macros`, and `dxn-signalr-server-tokio`.
- Any concrete interface notes `server-core` and `server-tokio` need for Wave 2.
- Verification commands run and commit hash on `feat/signalr-server-cloudflare-do`.
