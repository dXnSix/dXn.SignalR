# 05 — Auth, TLS & Custom Headers Workbench

Full-stack SignalR security workbench with a clean Aspire separation between the pure HTTPS/WSS SignalR backend API (`security-server`) and the live Rust `dxn-signalr-client` app (`security-client`) hosting its own interactive dark-mode workbench over Aspire's ephemeral ECDSA P-256 CA.

## Demonstrated Features

- Clean client/server separation in Aspire: `security-server` is a pure SignalR backend API (`GET /` returns JSON service metadata; `/secure` and `/direct` require Bearer auth over unproxied `rustls` HTTPS/WSS), while `security-client` hosts the interactive UI at its own clickable `http://localhost:<port>` endpoint and executes every connection and RPC over real HTTPS/WSS via Rust `dxn-signalr-client`
- Ephemeral ECDSA P-256 CA + `localhost` server certificate generated into `artifacts-temp/` by `AppHost.cs` (zero committed certificates)
- `tls-webpki-roots` + `use_webpki_roots()` + `with_additional_root_certificates_pem(...)`
- Dynamic Bearer token rotation (`with_access_token_factory`) across `user`, `admin`, and `service` roles
- Direct `wss://` mode via `skip_negotiation()` + `Transports::WEB_SOCKETS`
- Custom HTTP headers (`X-Client-App`, `X-Correlation-Id`), per-request hooks (`with_request_hook`), and W3C invocation trace headers (`with_invocation_headers`)
- Real HTTPS `401 Unauthorized` probes (`ErrorKind::Authentication`) and `AdminAction` role enforcement (`HubException` for `user`, allowed for `admin`/`service`) (pass `--once` for one-shot verification)

## Run with Aspire

```bash
cd examples/client/05-auth-tls-and-headers
aspire run
```

1. Open the Aspire Dashboard URL printed in your terminal — both `security-server` (pure HTTPS/WSS SignalR backend) and `security-client` (interactive Rust HTTPS/WSS client UI) stay **Running (Healthy)**.
2. Click the **`security-client`** HTTP URL to launch the **Auth, Ephemeral-CA TLS, Token Rotation & Headers Workbench** at `/`.
3. Try these interactive controls in your browser (all executed over real HTTPS/WSS by Rust `dxn-signalr-client`):
   - Connect as **User**, **Admin**, or **Service** over custom-CA HTTPS/WSS and inspect `WhoAmI` claims and custom headers.
   - Click **Rotate Token & Reconnect (HTTPS/WSS)** to watch `with_access_token_factory` issue the next token generation.
   - Click **Probe No Token** and **Probe Invalid Token** to observe `ErrorKind::Authentication` rejections over HTTPS.
   - Toggle **`skip_negotiation()` Direct `wss://` Mode**, invoke **VerifyEcho**, and test role enforcement with **AdminAction**.
