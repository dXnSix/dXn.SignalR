# Example 05: Edge HS256 JWT Auth & External `CloudflareHubContext` Webhook Push

Securing a Cloudflare Durable Object SignalR hub at the Edge and pushing real-time updates from an external HTTP webhook via `CloudflareHubContext`, paired with an interactive Edge JWT & Order Webhook Simulator and an always-running authenticated Rust client.

## What this demonstrates

- **Stateless Edge HS256 JWT validation (`JwtHs256Validator`)**: rejects unauthenticated or expired `/negotiate` requests (`401 Unauthorized`) at the Edge with zero DO wake.
- **Anti-spoofing header sanitization**: strips untrusted client `X-SignalR-*` headers before injecting verified identity metadata for the DO.
- **Public `/__dispatch` blocking**: rejects external requests to internal DO control routes with `403 Forbidden`.
- **External webhook push (`CloudflareHubContext::for_partition`)**: `POST /webhooks/order-event` pushes real-time notifications to both authenticated users (`uid:<id>`) and SQLite groups (`merchant:<name>`).

## Run with Aspire

```bash
cd examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook
aspire run
```

Aspire launches `cf-edge-jwt-webhook` with the interactive simulator at `GET /` and keeps the Rust `customer-42` companion connected live on `merchant:acme` (pass `--once` to exit after initial security verification).

### Try the interactive UI

1. Open the **`cf-edge-jwt-webhook`** endpoint URL from the Aspire Dashboard (`GET /`).
2. Click **Probe POST `/__dispatch`** (`403 Forbidden`), **Probe Unauthenticated `/negotiate`** (`401 Unauthorized`), and **Probe Expired HS256 JWT** (`401 Unauthorized`) to watch Edge security enforcement at zero DO cost.
3. Mint valid or expired HS256 JWTs with custom `sub`/`role` claims, connect to `/hubs/orders`, and invoke **WhoAmI** to verify the DO identity profile (never spoofed by client `X-SignalR-*` headers).
4. Customize an order payload in the **External Order Webhook Simulator** and click **Fire `POST /webhooks/order-event`** to watch real-time `OrderStatusChanged` (`send_user`) and `MerchantOrderAlert` (`send_group`) notifications arrive via `CloudflareHubContext`.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler secret put JWT_HS256_SECRET
wrangler secret put WEBHOOK_API_KEY
wrangler deploy
```
