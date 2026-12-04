# 04 — Hub Filters & Audit Middleware (`HubFilter` Pipeline)

A full-stack `HubFilter` middleware playground demonstrating structured lifecycle & invocation
audit logging, input validation and sliding-window rate limiting short-circuiting with
`HubException`, and in-flight argument normalization, served interactively at `GET /`.

## What this example demonstrates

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
- Both `filters-audit-server` and `filters-audit-client` stay **`Running`** continuously under
  `aspire run` (the Rust client sends periodic audited orders; pass `--once` for single-shot runs).

## Run with Aspire

```bash
cd examples/server/04-filters-and-audit-middleware
aspire run
```

Open the Aspire Dashboard URL printed in the terminal and **click the `filters-audit-server` HTTP
URL** to open the Filter Pipeline & Rate-Limit Playground.

## Interactive Web UI Workflows

- **Visual 3-Stage Pipeline**: Stages light up green (passed), purple (normalized), or red
  (short-circuited) after every invocation.
- **Submit Order**: Enter any symbol, quantity, and note to invoke `SubmitOrder`.
- **Send Messy Input (Normalize)**: Sends `"   nvda   "` and `"   urgent market buy   "` and shows
  the before/after diff produced by `ArgumentNormalizationFilter`.
- **Send Burst (5x — Trigger Rate Limit)**: Fires 5 rapid orders so 3 pass and 2 short-circuit with
  `Rate limit exceeded: max 3 orders per 2s.`
- **Send Invalid Input** & **Trigger Internal Error (Masked)**: Verify validation `HubException`
  messages vs masked internal server errors (`enable_detailed_errors = false`).
- **Live Audit Stream**: Watch `AuditLoggingFilter` entries arrive in real time from both your
  browser and the always-running Rust companion client.
