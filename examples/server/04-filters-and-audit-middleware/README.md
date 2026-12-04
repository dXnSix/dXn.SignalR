# 04 — Hub Filters & Audit Middleware (`HubFilter` Pipeline)

A full-stack `HubFilter` middleware playground demonstrating structured lifecycle & invocation
audit logging, input validation and sliding-window rate limiting short-circuiting with
`HubException`, and in-flight argument normalization, cleanly separated into a **pure SignalR
backend API** (`filters-audit-server`) and a **Rust `dxn-signalr-client` interactive playground**
(`filters-audit-client`).

## What this example demonstrates

- **Pure SignalR backend (`filters-audit-server`):** Hosts `/hubs/orders` with the 3-stage
  `HubFilter` pipeline, returns JSON metadata at `GET /`, and serves `GET /health`.
- Composing multiple `HubFilter` implementations via `HubOptions::add_filter` (executed outermost
  to innermost):
  1. `AuditLoggingFilter` — logs `on_connected`, `on_disconnected`, and `invoke_method` timings
     into a `ServiceProvider`-managed `AuditLog` and streams live `AuditEvent` updates.
  2. `ValidationAndRateLimitFilter` — validates arguments and enforces a per-connection sliding
     window rate limit (`3 SubmitOrder / 2s`), short-circuiting with
     `ServerError::Hub(HubException::new(...))`.
  3. `ArgumentNormalizationFilter` — mutates `HubInvocationContext::hub_method_arguments` in place
     to trim whitespace and uppercase ticker symbols before `OrderHub::submit_order` runs.
- Error masking with `enable_detailed_errors = Some(false)` vs explicit `HubException` messages.
- **Client-hosted interactive UI (`filters-audit-client`):** Hosts the Filter Pipeline Playground
  on its own Aspire HTTP URL (`CLIENT_PORT`) powered by a dedicated interactive Rust
  `dxn-signalr-client` connection + SSE (`/events`) alongside a periodic background Rust peer
  (pass `--once` for single-shot smoke runs).

## Run with Aspire

```bash
cd examples/server/04-filters-and-audit-middleware
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the `filters-audit-client` HTTP
URL** to open the Filter Pipeline & Rate-Limit Playground powered by `dxn-signalr-client`.

## Interactive Client UI Workflows

- **Visual 3-Stage Pipeline**: Stages light up green (passed), purple (normalized), or red
  (short-circuited) after every Rust `dxn-signalr-client` invocation.
- **Submit Order**: Enter any symbol, quantity, and note to invoke `SubmitOrder`.
- **Send Messy Input (Normalize)**: Sends `"   nvda   "` and `"   urgent market buy   "` and shows
  the before/after diff produced by `ArgumentNormalizationFilter`.
- **Send Burst (5x — Trigger Rate Limit)**: Fires 5 rapid Rust client calls so 3 pass and 2
  short-circuit with `Rate limit exceeded: max 3 orders per 2s.`
- **Send Invalid Input** & **Trigger Internal Error (Masked)**: Verify validation `HubException`
  messages vs masked internal server errors (`enable_detailed_errors = false`).
- **Live Audit Stream**: Watch `AuditLoggingFilter` entries arrive in real time via Rust client
  `AuditEvent` callbacks forwarded over SSE.
