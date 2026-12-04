use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
};

use dxn_signalr_client::{ErrorKind, SignalRClient, Transports};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SecuritySnapshot {
    user: String,
    token_generation: u32,
    client_app: String,
    correlation_id: String,
}

fn parse_https_endpoint(url: &str) -> Result<(String, Option<i32>), String> {
    let rest = url
        .strip_prefix("https://")
        .ok_or_else(|| format!("SIGNALR_HTTPS_URL must start with https://: {url}"))?;
    let authority = rest.split('/').next().unwrap_or_default();
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (
            h.to_string(),
            Some(
                p.parse::<i32>()
                    .map_err(|e| format!("invalid port in {url}: {e}"))?,
            ),
        ),
        None => (authority.to_string(), None),
    };
    Ok((host, port))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let https_url = std::env::var("SIGNALR_HTTPS_URL").map_err(|_| {
        "SIGNALR_HTTPS_URL is not set. Run via `aspire run` to generate TLS certificates and wire endpoints."
    })?;
    let ca_path = std::env::var("SIGNALR_CA_PATH").map_err(|_| {
        "SIGNALR_CA_PATH is not set. Run via `aspire run` to generate the ephemeral CA certificate."
    })?;

    let ca_pem = std::fs::read(&ca_path)?;
    let (host, port) = parse_https_endpoint(&https_url)?;
    log::info!(
        "Loaded custom root CA ({} bytes) from {ca_path}; targeting {https_url}",
        ca_pem.len()
    );

    // =========================================================================
    // 1. Negotiated HTTPS + Dynamic Bearer Token Factory + Custom Headers + TLS
    // =========================================================================
    log::info!(
        "=== 1. Negotiated HTTPS with dynamic token provider, custom headers & custom CA ==="
    );
    let token_gen = Arc::new(AtomicU32::new(0));
    let request_seq = Arc::new(AtomicU32::new(0));

    let token_gen_factory = token_gen.clone();
    let request_seq_hook = request_seq.clone();
    let ca_pem_negotiated = ca_pem.clone();

    let mut negotiated_client = SignalRClient::new(&host, "secure", move |c| {
        c.secure();
        if let Some(port) = port {
            c.with_port(port);
        }
        // Use bundled Mozilla roots (`tls-webpki-roots`) plus our ephemeral self-signed CA.
        c.use_webpki_roots();
        c.with_additional_root_certificates_pem(ca_pem_negotiated);

        // Dynamic Bearer token provider called on negotiate and WebSocket upgrade.
        c.with_access_token_factory(move || {
            let next_gen = token_gen_factory.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Ok::<_, String>(format!("dxn-secret-gen-{next_gen}")) }
        });

        // Static application header + dynamic per-request header + invocation trace header.
        c.with_header("X-Client-App", "dxn-security-demo");
        c.with_request_hook(move |request| {
            let seq = request_seq_hook.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = request.set_header("X-Correlation-Id", format!("corr-{seq:04}"));
        });
        c.with_invocation_headers(|target| {
            vec![(
                "traceparent".to_string(),
                format!(
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                    target.len()
                ),
            )]
        });
    })?;

    negotiated_client.start().await?;
    let first_snapshot: SecuritySnapshot = negotiated_client.invoke("WhoAmI".to_string()).await?;
    log::info!("First connect snapshot: {first_snapshot:?}");
    assert_eq!(first_snapshot.client_app, "dxn-security-demo");
    assert!(first_snapshot.correlation_id.starts_with("corr-"));
    assert!(first_snapshot.token_generation >= 1);

    // Restarting invokes the access token factory again, proving token refresh across connections.
    negotiated_client.stop().await;
    negotiated_client.start().await?;
    let refreshed_snapshot: SecuritySnapshot =
        negotiated_client.invoke("WhoAmI".to_string()).await?;
    log::info!("After restart snapshot (refreshed token): {refreshed_snapshot:?}");
    assert!(
        refreshed_snapshot.token_generation > first_snapshot.token_generation,
        "expected fresh token generation after restart"
    );

    let echoed: String = negotiated_client
        .invoke_with_args("VerifyEcho".to_string(), |args| {
            args.argument("mutual trust over custom CA");
        })
        .await?;
    log::info!("VerifyEcho response: {echoed}");
    negotiated_client.stop().await;

    // =========================================================================
    // 2. Direct WebSocket Mode (`skip_negotiation`) + `authenticate_bearer`
    // =========================================================================
    log::info!("=== 2. Direct wss:// connection with skip_negotiation() & authenticate_bearer ===");
    let ca_pem_direct = ca_pem.clone();
    let mut direct_client = SignalRClient::connect_with(&host, "direct", move |c| {
        c.secure();
        if let Some(port) = port {
            c.with_port(port);
        }
        c.use_webpki_roots();
        c.with_additional_root_certificates_pem(ca_pem_direct.clone());
        c.authenticate_bearer("dxn-secret-gen-99".to_string());
        c.with_header("X-Client-App", "dxn-direct-ws");
        c.with_header("X-Correlation-Id", "corr-direct-0001");
        c.with_transports(Transports::WEB_SOCKETS);
        c.skip_negotiation();
    })
    .await?;

    assert!(
        direct_client.connection_id().is_none(),
        "skip_negotiation() bypasses /negotiate so connection_id() is None"
    );
    let direct_snapshot: SecuritySnapshot = direct_client.invoke("WhoAmI".to_string()).await?;
    log::info!("Direct skip_negotiation snapshot: {direct_snapshot:?}");
    assert_eq!(direct_snapshot.token_generation, 99);
    assert_eq!(direct_snapshot.client_app, "dxn-direct-ws");
    direct_client.stop().await;

    // =========================================================================
    // 3. Negative Verification: Invalid Bearer Token Rejected with 401
    // =========================================================================
    log::info!("=== 3. Verifying invalid Bearer token fails with ErrorKind::Authentication ===");
    let rejected = SignalRClient::connect_with(&host, "secure", move |c| {
        c.secure();
        if let Some(port) = port {
            c.with_port(port);
        }
        c.use_webpki_roots();
        c.with_additional_root_certificates_pem(ca_pem.clone());
        c.authenticate_bearer("invalid-token".to_string());
    })
    .await;

    match rejected {
        Err(err) if err.kind() == ErrorKind::Authentication => {
            log::info!("Observed expected authentication rejection: {err}");
        }
        Ok(_) => {
            return Err("expected invalid token connection to be rejected".into());
        }
        Err(other) => {
            return Err(format!("expected ErrorKind::Authentication, got {other:?}").into());
        }
    }

    log::info!("05-auth-tls-and-headers completed cleanly.");
    Ok(())
}
