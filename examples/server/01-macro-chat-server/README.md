# 01 — Macro Chat Server (`#[hub]` + `#[hub_client]` on Axum)

A strongly-typed multi-room chat server built with `#[hub]`, `#[hub_method("...")]`, and
`#[hub_client]` (`TypedHubCallerClients`), mounted on `axum::Router` via
`SignalRRouterExt::map_hub`.

## What this example demonstrates

- Compile-time validated hub methods via `#[hub]` and `#[hub_method("CustomName")]`.
- Strongly-typed client proxy generation via `#[hub_client]` (`ChatClientProxy`).
- Group management (`GroupManager::add_to_group` / `remove_from_group`).
- Caller-aware routing (`caller()`, `others_in_group(...)`, and `all_except(...)`).
- A companion 3-client Rust driver (`Alice`, `Bob`, `Charlie`) that exercises room join,
  group messaging, exclusion broadcasts, and room departure automatically.

## Run with Aspire

```bash
cd examples/server/01-macro-chat-server
aspire run
```

Open the Aspire Dashboard URL printed in the terminal to inspect live logs for:

- `chat-server-build` & `chat-client-build`
- `macro-chat-server` (dynamic HTTP endpoint + `/health` + `/hubs/chat`)
- `macro-chat-client` (connects 3 live clients and verifies all chat operations)
