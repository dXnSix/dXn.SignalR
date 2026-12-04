# Example 05: Edge HS256 JWT Auth & External `CloudflareHubContext` Webhook Push

Securing a Cloudflare Durable Object SignalR hub at the Edge and pushing real-time updates from an external HTTP webhook via `CloudflareHubContext`, paired with a dedicated Rust `dxn-signalr-client` interactive simulator (`signalr-client-demo`) on its own Aspire HTTP endpoint.

## What this demonstrates

- **Pure Cloudflare DO Backend (`cf-edge-jwt-webhook`)**: exposes `GET /` JSON metadata, `GET /health`, authenticated `/hubs/orders`, and `POST /webhooks/order-event` without serving static frontend files.
- **Stateless Edge HS256 JWT validation (`JwtHs256Validator`)**: rejects unauthenticated or expired `/negotiate` requests (`401 Unauthorized`) at the Edge with zero DO wake.
- **Anti-spoofing header sanitization**: strips untrusted client `X-SignalR-*` headers before injecting verified identity metadata for the DO.
- **Public `/__dispatch` blocking**: rejects external requests to internal DO control routes with `403 Forbidden`.
- **External webhook push (`CloudflareHubContext::for_partition`)**: `POST /webhooks/order-event` pushes real-time notifications to both authenticated users (`uid:<id>`) and SQLite groups (`merchant:<name>`).

## Run with Aspire

```bash
cd examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook
aspire run
```

Aspire launches the pure Cloudflare DO backend (`cf-edge-jwt-webhook`) and the interactive Rust `dxn-signalr-client` simulator UI (`signalr-client-demo` on its own `http://localhost:<port>` endpoint; pass `--once` to exit after startup security verification).

### Try the interactive UI

1. In the Aspire Dashboard, click the **`signalr-client-demo`** HTTP endpoint URL (`GET /`) to open the Edge JWT & Order Webhook Simulator powered by Rust `dxn-signalr-client`.
2. Click **Probe POST `/__dispatch`** (`403 Forbidden`), **Probe Unauthenticated `/negotiate`** (`401 Unauthorized`), and **Probe Expired HS256 JWT** (`401 Unauthorized`) to verify Edge security enforcement at zero DO cost.
3. Mint valid or expired HS256 JWTs with custom `sub`/`role` claims via Rust `JwtHs256Validator::sign_jwt`, reconnect `dxn-signalr-client` to `/hubs/orders`, and invoke **WhoAmI** to verify `X-SignalR-User-Id` spoofing is stripped.
4. Customize an order payload in the **External Order Webhook Simulator** and click **Fire `POST /webhooks/order-event`** to watch real-time `OrderStatusChanged` (`send_user`) and `MerchantOrderAlert` (`send_group`) notifications land in Rust `dxn-signalr-client` and stream to the UI via SSE `/events`.

## Deploy to Cloudflare

```bash
cd examples/cloudflare-do/05-edge-jwt-and-hub-context-webhook/worker
worker-build --release
wrangler secret put SIGNALR_TOKEN_SECRET
wrangler secret put JWT_HS256_SECRET
wrangler secret put WEBHOOK_API_KEY
wrangler deploy
```
