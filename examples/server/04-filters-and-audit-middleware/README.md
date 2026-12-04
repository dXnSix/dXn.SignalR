# 04 — Hub Filters & Audit Middleware (`HubFilter` Pipeline)

A production `HubFilter` middleware chain demonstrating structured lifecycle & invocation audit
logging, input validation and sliding-window rate limiting short-circuiting with `HubException`,
and in-flight argument normalization.

## What this example demonstrates

- Composing multiple `HubFilter` implementations via `HubOptions::add_filter` (executed outermost
  to innermost):
  1. `AuditLoggingFilter` — logs `on_connected`, `on_disconnected`, and `invoke_method` timings
     into a `ServiceProvider`-managed `AuditLog`.
  2. `ValidationAndRateLimitFilter` — validates arguments and enforces a per-connection sliding
     window rate limit, short-circuiting with `ServerError::Hub(HubException::new(...))`.
  3. `ArgumentNormalizationFilter` — mutates `HubInvocationContext::hub_method_arguments` in place
     to trim and uppercase ticker symbols before the hub method executes.
- Error masking with `enable_detailed_errors = Some(false)` vs explicit `HubException` messages.

## Run with Aspire

```bash
cd examples/server/04-filters-and-audit-middleware
aspire run
```
