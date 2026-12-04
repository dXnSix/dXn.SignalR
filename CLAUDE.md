# dXn.SignalR contributor guidance

dXn.SignalR is a multi-crate Rust Cargo workspace for ASP.NET Core SignalR: a runtime-free
protocol crate (`dxn-signalr-protocol`) and a cross-platform client (`dxn-signalr-client`) for
native Tokio targets (Windows, Linux, macOS, Android, iOS) and browser WebAssembly over WebSockets,
Server-Sent Events, and Long Polling with the JSON and MessagePack hub protocols. Use the
[dxn-signalr skill](.claude/skills/dxn-signalr/SKILL.md) for library usage, consumer setup,
platform prerequisites, ASP.NET Core server setup, and validation routing. The
[documentation](docs/README.md) is the long-form reference.

## Repository Layout

- Root `Cargo.toml` is a pure virtual Cargo `[workspace]` with shared `[workspace.package]`
  metadata (`publish = false` because releases are git tags `vX.Y.Z`, never a registry; see
  [docs/releasing.md](docs/releasing.md)).
- `crates/dxn-signalr-protocol/`: package `dxn-signalr-protocol`, Rust name `dxn_signalr_protocol`.
  Runtime-free SignalR wire protocol (JSON & MessagePack codec, text/binary framing, handshake,
  negotiate v0/v1, stateful reconnect buffer, liveness). Zero Tokio, Hyper, or browser/DOM
  dependencies.
- `crates/dxn-signalr-client/`: package `dxn-signalr-client`, Rust name `dxn_signalr_client`,
  library type `rlib`. `build.rs` derives the `dxn_tls` cfg from the TLS features; keep it. Target
  splits use `cfg(target_arch = "wasm32")`; the only supported wasm target is
  `wasm32-unknown-unknown`, and other wasm32 targets fail to compile on purpose.
- `crates/dxn-signalr-client/tests/public_connection_configuration.rs` is a service-free public API
  test. `crates/dxn-signalr-client/tests/e2e/` holds the native end-to-end scenarios (`test = false`,
  run only through Aspire). `tests/wasm-fixture/` is the browser fixture (its own `cdylib`
  workspace), driven by the Playwright specs in `tools-node/`.
- `dotnet/` holds the .NET test infrastructure: `dXn.SignalR.AppHost` (Aspire),
  `dXn.SignalR.E2E.Tests` (xUnit runner and static contracts), `dXn.SignalR.FixtureHost`, and
  `dXn.SignalR.TestService` (the ASP.NET Core hub). Every project keeps its C# sources under
  `src/` beside the `.csproj`.
- Dependencies come from crates.io. Git dependencies and `[patch]` entries are forbidden.
- Library code carries no test hooks; fault controls and probes live in the test service. No
  scripts: service-dependent tests run only through the Aspire runner.
- Raw diagnostics and build caches go to the ignored `artifacts-temp/`; the AppHost also uses it
  (`tools/`, fixture targets, per-run TLS certificates, `e2e/` failure output).

## API and Documentation

- Preserve exported names and behavior unless a change is explicitly authorized. The crates stay
  general network libraries with no UI framework coupling.
- Keep native and browser behavior aligned, with JSON and MessagePack.
- A public API or behavior change updates the README examples, the matching `docs/` chapter, and
  the skill references in the same change. Every Rust example in the README and `docs/` must
  compile: `crates/dxn-signalr-client/tests/documentation_examples.rs` holds a compiled copy of
  each, and its `documentation_examples_` test fails when a block has no matching copy.

## Validation

Test only what you changed. While iterating, run the touched area's focused checks and tests:

```bash
cargo fmt --all --check
cargo test -p dxn-signalr-protocol --all-features <filter>
cargo test -p dxn-signalr-client --features messagepack <filter>
cargo check -p dxn-signalr-protocol --target wasm32-unknown-unknown --all-features --lib
cargo check -p dxn-signalr-client --target wasm32-unknown-unknown --all-features --lib
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy -p dxn-signalr-client --test e2e --all-features -- -D warnings
```

Before committing a library change, run the full list once:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy -p dxn-signalr-client --test e2e --all-features -- -D warnings
cargo check --workspace --all-targets --all-features
cargo check -p dxn-signalr-protocol --target wasm32-unknown-unknown --all-features --lib
cargo check -p dxn-signalr-client --target wasm32-unknown-unknown --all-features --lib
cargo test --workspace
cargo test --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
```

Runtime proof runs through Aspire ([docs/14-testing.md](docs/14-testing.md) lists the
prerequisites). Select only the touched scenarios while iterating:

```bash
DXN_SIGNALR_E2E_TARGETS=native DXN_SIGNALR_E2E_SCENARIOS=<scenario> dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
DXN_SIGNALR_E2E_TARGETS=chromium,firefox,webkit DXN_SIGNALR_E2E_SCENARIOS=<scenario> dotnet test dotnet/dXn.SignalR.E2E.Tests --filter Category=E2E
```

- Interoperability, lifecycle, or reconnect changes need native **and** browser cells; mobile
  claims need the `android` or `ios` cells.
- A new scenario goes into `ScenarioCatalog.cs`, `crates/dxn-signalr-client/tests/e2e/<scenario>.rs`,
  and the fixture plus Playwright spec together.
- Repository, workflow, or .NET changes run
  `dotnet build dXn.SignalR.slnx` and
  `dotnet test dotnet/dXn.SignalR.E2E.Tests --filter "Category=WorkflowContract|Category=Repository|Category=Catalog|Category=Toolchain"`;
  add `Category=Platform` for dependency-graph, gating, mobile, or threaded-build changes and
  `Category=DependencySecurity` (needs `cargo-audit`) for dependency changes.
- Never start the test service by hand or point tests at fixed ports.

## Consumers

Consumers pin a release tag (`dxn-signalr-client = { git = "https://github.com/dXnSix/dXn.SignalR",
tag = "vX.Y.Z" }`). Release this workspace first before bumping downstream consumer tags.

## Releases

- Conventional Commits drive the version through release-plz: `fix`/`perf` bump the patch, `feat`
  the minor. Test- or CI-only fixes are `test`/`ci` commits, never `fix`.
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
