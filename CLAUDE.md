# dXn.SignalR contributor guidance

dXn.SignalR is a 6-crate Rust Cargo workspace for full-stack ASP.NET Core SignalR: a runtime-free
wire protocol crate (`dxn-signalr-protocol`), a cross-platform client (`dxn-signalr-client`) for
native Tokio targets (Windows, Linux, macOS, Android, iOS) and browser WebAssembly, proc-macros
(`dxn-signalr-macros`), a runtime-agnostic server core (`dxn-signalr-server`), a native
Tokio/Hyper/Axum server host (`dxn-signalr-server-tokio`), and a Cloudflare Workers & SQLite
Durable Objects adapter (`dxn-signalr-cloudflare`). Use the
[dxn-signalr skill](.claude/skills/dxn-signalr/SKILL.md) for library usage, consumer setup,
platform prerequisites, server hosting, and validation routing. The
[documentation](docs/README.md) is the long-form reference.

## Repository Layout

- Root `Cargo.toml` is a pure virtual Cargo `[workspace]` with shared `[workspace.package]`
  metadata (`publish = false` because all 6 crates release in lockstep under git tags `vX.Y.Z`,
  never a registry; see [docs/releasing.md](docs/releasing.md)).
- `crates/dxn-signalr-protocol/`: runtime-free SignalR wire protocol (JSON & MessagePack codec,
  text/binary framing, handshake, negotiate v0/v1, stateful reconnect buffer, liveness). Zero
  Tokio, Hyper, Cloudflare Worker, or browser/DOM dependencies.
- `crates/dxn-signalr-client/`: cross-platform client (`rlib`). `build.rs` derives `dxn_tls` from
  TLS features; keep it. Target splits use `cfg(target_arch = "wasm32")`; only
  `wasm32-unknown-unknown` is supported, and other wasm32 targets fail to compile on purpose.
- `crates/dxn-signalr-macros/`: procedural macros (`#[hub]`, `#[hub_method("...")]`,
  `#[hub_client]`).
- `crates/dxn-signalr-server/`: runtime-agnostic SignalR server core (Sans-I/O
  `ConnectionMachine`, `Hub`, `HubBuilder`, `DefaultHubDispatcher`, `DefaultHubLifetimeManager`,
  filters, streaming, client results, stateful reconnect buffer, authorization). Zero Tokio,
  Hyper, Axum, Cloudflare Worker, or browser dependencies.
- `crates/dxn-signalr-server-tokio/`: native Tokio/Hyper/Axum HTTP Connections host (WebSockets
  HTTP/1.1 Upgrade & HTTP/2 RFC 8441 Extended CONNECT, Server-Sent Events, Long Polling,
  `/negotiate`, `/refresh`, optional `rustls` TLS).
- `crates/dxn-signalr-cloudflare/`: Cloudflare Workers & SQLite-backed Durable Objects adapter
  (WebSocket Hibernation API, zero-wake JSON ping auto-response, MessagePack ping fast path,
  multiplexed SQLite alarms, single/sharded/multi-shard global fan-out).
- `examples/`: 22 standalone, Aspire-orchestrated runnable example projects across
  `examples/client/` (6), `examples/server/` (6), `examples/cloudflare-do/` (6), and
  `examples/cloudflare-actors/` (4); see [docs/examples/README.md](docs/examples/README.md) and
  [examples/README.md](examples/README.md).
- Standalone excluded test fixtures:
  - `tests/wasm-fixture/`: browser WASM fixture (`cdylib`), driven by Playwright in `tools-node/`.
  - `tests/rust-test-server/`: standalone Rust Tokio SignalR test server binary orchestrated by
    Aspire (`DXN_SIGNALR_E2E_SERVERS=rust`).
  - `tests/cloudflare-fixture/`: standalone Cloudflare Worker & Durable Object fixture (`cdylib`)
    built by `worker-build` and served by `wrangler dev` via Aspire
    (`DXN_SIGNALR_E2E_SERVERS=cloudflare`) and Vitest `workerd`.
  - `tests/e2e-scenarios/` & `tests/android-harness/`: Android test app scenario harness.
- `dotnet/` holds the .NET test infrastructure: `dXn.SignalR.AppHost` (Aspire multi-server
  orchestrator), `dXn.SignalR.E2E.Tests` (xUnit runner, bidirectional `.NET`/`JS` interop, and
  static contracts), `dXn.SignalR.FixtureHost`, `dXn.SignalR.TestProxy`, and
  `dXn.SignalR.TestService` (reference ASP.NET Core hub). Every project keeps its C# sources under
  `src/` beside the `.csproj`.
- Dependencies come from crates.io. Git dependencies and `[patch]` entries are forbidden.
- Library code carries no test hooks; fault controls and probes live in test services. No test
  scripts (`.ps1`, `.sh`, `.mjs`, `.cmd`, `.bat`): service-dependent tests run only through Aspire.
- Raw diagnostics and build caches go to the ignored `artifacts-temp/`.

## API and Documentation

- Preserve exported names and behavior unless a change is explicitly authorized. The crates stay
  general network libraries with no UI framework coupling.
- Keep native and browser client behavior aligned, and keep Rust Tokio, Cloudflare DO, and ASP.NET
  Core wire behavior aligned across JSON and MessagePack.
- A public API or behavior change updates the README examples, the matching `docs/` chapter, and
  the skill references in the same change. Every ` ```rust ` example in `README.md` and `docs/`
  must compile: `crates/dxn-signalr-client/tests/documentation_examples.rs` checks `README.md`,
  top-level `docs/*.md`, and `docs/client/*.md`; `tests/rust-test-server/tests/documentation_examples.rs`
  checks `docs/server/*.md`; and `crates/dxn-signalr-cloudflare/tests/documentation_examples.rs`
  checks `docs/cloudflare/*.md`.

## Validation

Test only what you changed. While iterating, run the touched area's focused checks and tests:

```bash
cargo fmt --all --check
cargo test -p dxn-signalr-protocol --all-features
cargo test -p dxn-signalr-server --all-features
cargo test -p dxn-signalr-server-tokio --all-features
cargo test -p dxn-signalr-client --features messagepack
cargo check -p dxn-signalr-protocol --target wasm32-unknown-unknown --all-features --lib
cargo check -p dxn-signalr-client --target wasm32-unknown-unknown --all-features --lib
cargo check -p dxn-signalr-server --target wasm32-unknown-unknown --all-features --lib
cargo check -p dxn-signalr-cloudflare --target wasm32-unknown-unknown --all-features --lib
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy -p dxn-signalr-client --test e2e --all-features -- -D warnings
```

Before committing a library change, run the full workspace checks once:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy -p dxn-signalr-client --test e2e --all-features -- -D warnings
cargo check --workspace --all-targets --all-features
cargo test --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo test --manifest-path tests/rust-test-server/Cargo.toml
```

Runtime proof runs through Aspire ([docs/testing.md](docs/testing.md) lists the
prerequisites):

```bash
DXN_SIGNALR_E2E_TARGETS=native DXN_SIGNALR_E2E_SCENARIOS=<scenario> dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
DXN_SIGNALR_E2E_SERVERS=rust DXN_SIGNALR_E2E_TARGETS=native dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
DXN_SIGNALR_E2E_SERVERS=cloudflare dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
DXN_SIGNALR_E2E_TARGETS=chromium,firefox,webkit DXN_SIGNALR_E2E_SCENARIOS=<scenario> dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
```

- Repository, workflow, or .NET changes run `dotnet build dXn.SignalR.slnx` and
  `dotnet test dotnet/dXn.SignalR.E2E.Tests --filter "Category=WorkflowContract|Category=Repository|Category=Catalog|Category=Toolchain"`;
  add `Category=Platform` for dependency-graph, gating, mobile, or threaded-build changes and
  `Category=DependencySecurity` (needs `cargo-audit`) for dependency changes.
- Never start any test service by hand or point tests at fixed ports.

## Consumers

Consumers pin a release tag (`dxn-signalr-client = { git = "https://github.com/dXnSix/dXn.SignalR",
tag = "vX.Y.Z" }`). Release this workspace first before bumping downstream consumer tags.

## Releases

- Conventional Commits drive the lockstep version through release-plz: `fix`/`perf` bump the
  patch, `feat` the minor. Test- or CI-only fixes are `test`/`ci` commits, never `fix`.
- 1.x policy: never write `!` or a `BREAKING CHANGE:` footer. A breaking change is a `feat` (or
  `fix`) whose body states the break, with consumer notes in a `Migration:` footer.
- A release is merging release-plz's release pull request, with the owner's go-ahead, after
  checking that the proposed version is still `1.x`, that it changes only `Cargo.toml` and
  `CHANGELOG.md`, and that `quality / rustfmt` and `quality / clippy` are green. The merge tags
  `vX.Y.Z` and creates the GitHub Release.
- Push implementation straight to `master`, never through feature branches or pull requests:
  `git fetch origin && git rebase origin/master && git push --force-with-lease origin master`.
- [docs/releasing.md](docs/releasing.md) has the details, the release token and the by-hand
  fallback.

## Commits

Use Conventional Commits with meaningful scopes. Never add Claude co-author lines.
