# Example 05: Edge HS256 JWT Auth & External `CloudflareHubContext` Webhook Push

Securing a Cloudflare Durable Object SignalR hub at the Edge and pushing real-time updates from an external HTTP webhook via `CloudflareHubContext`.

## What this demonstrates

- **Stateless Edge HS256 JWT validation (`JwtHs256Validator`)**: rejects unauthenticated `/negotiate` requests (`401 Unauthorized`) at the Edge with zero DO wake.
- **Anti-spoofing header sanitization**: strips untrusted client `X-SignalR-*` headers before injecting verified identity metadata for the DO.
- **Public `/__dispatch` blocking**: rejects external requests to internal DO control routes with `403 Forbidden`.
- **External webhook push (`CloudflareHubContext::for_partition`)**: `POST /webhooks/order-event` pushes real-time notifications to both authenticated users (`uid:<id>`) and SQLite groups (`merchant:<name>`).

## Run with Aspire

```bash
cd examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook
aspire run
```

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler secret put JWT_HS256_SECRET
wrangler secret put WEBHOOK_API_KEY
wrangler deploy
```
