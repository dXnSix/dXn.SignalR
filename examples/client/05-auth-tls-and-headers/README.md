# 05 — Auth, TLS & Headers

Demonstrates production security features of `dxn-signalr-client` over HTTPS/WSS with an ephemeral self-signed CA generated dynamically by Aspire:

- Ephemeral ECDSA P-256 CA + `localhost` server certificate generated into `artifacts-temp/` by `AppHost.cs` (zero committed certificates)
- `tls-webpki-roots` + `use_webpki_roots()` + `with_additional_root_certificates_pem(...)`
- Dynamic Bearer token provider (`with_access_token_factory`) with token refresh verification across reconnects/restarts
- Static `authenticate_bearer(...)` + `skip_negotiation()` direct `wss://` WebSocket mode (`Transports::WEB_SOCKETS`)
- Custom HTTP headers (`with_header`), per-request dynamic headers (`with_request_hook`), and W3C invocation trace headers (`with_invocation_headers`)
- Negative verification that invalid Bearer credentials fail with `ErrorKind::Authentication`

## Run with Aspire

```bash
cd examples/client/05-auth-tls-and-headers
aspire run
```
