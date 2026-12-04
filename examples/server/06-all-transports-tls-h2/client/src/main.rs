use std::time::{Duration, Instant};

use dxn_signalr_client::{
    CallbackHandler, HttpVersion, SignalRClient, StatefulReconnectConfig, Transports,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectionDetails {
    connection_id: String,
    transport: String,
    transfer_format: String,
    stateful_reconnect: bool,
}

fn parse_endpoint(raw: &str) -> Result<(bool, String, u16), Box<dyn std::error::Error>> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (secure, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else {
        return Err(
            format!("endpoint URL must start with http:// or https://, got '{raw}'").into(),
        );
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port_str) = authority
        .rsplit_once(':')
        .ok_or_else(|| format!("endpoint URL must include an explicit port, got '{raw}'"))?;
    let port: u16 = port_str.parse()?;
    Ok((secure, host.to_string(), port))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let once_mode = std::env::args().any(|a| a == "--once");
    let http_url = std::env::var("SIGNALR_URL").map_err(|_| {
        "SIGNALR_URL is not set. Run via `aspire run` or set SIGNALR_URL=http://127.0.0.1:<port>."
    })?;
    let (http_secure, http_host, http_port) = parse_endpoint(&http_url)?;

    // 1. HTTP/1.1 WebSockets (JSON)
    log::info!("[1/5] testing HTTP/1.1 WebSockets on {http_url}/hubs/transport");
    let mut ws_client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
        if http_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(http_port));
        c.with_transports(Transports::WEB_SOCKETS);
        c.with_http_version(HttpVersion::Http1);
    })
    .await?;
    let ws_info: ConnectionDetails = ws_client.invoke("InspectConnection".to_string()).await?;
    let ws_echo: String = ws_client
        .invoke_with_args("Echo".to_string(), |a| {
            a.argument("hello-ws-http1");
        })
        .await?;
    log::info!("  WS HTTP/1.1 => {ws_info:?}, echo='{ws_echo}'");
    assert!(!ws_info.connection_id.is_empty());
    assert_eq!(ws_info.transport, "WebSockets");
    assert_eq!(ws_echo, "hello-ws-http1");
    ws_client.stop().await;

    // 2. Server-Sent Events (SSE, JSON text transport)
    log::info!("[2/5] testing Server-Sent Events (SSE) on {http_url}/hubs/transport");
    let mut sse_client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
        if http_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(http_port));
        c.with_transports(Transports::SERVER_SENT_EVENTS);
    })
    .await?;
    let sse_info: ConnectionDetails = sse_client.invoke("InspectConnection".to_string()).await?;
    let sse_echo: String = sse_client
        .invoke_with_args("Echo".to_string(), |a| {
            a.argument("hello-sse");
        })
        .await?;
    log::info!("  SSE => {sse_info:?}, echo='{sse_echo}'");
    assert_eq!(sse_info.transport, "ServerSentEvents");
    assert_eq!(sse_info.transfer_format, "Text");
    assert_eq!(sse_echo, "hello-sse");
    sse_client.stop().await;

    // 3. Long Polling (MessagePack binary transport + clean DELETE on stop)
    log::info!("[3/5] testing Long Polling (MessagePack) on {http_url}/hubs/transport");
    let mut lp_client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
        if http_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(http_port));
        c.with_transports(Transports::LONG_POLLING);
        c.with_messagepack_protocol();
    })
    .await?;
    let lp_info: ConnectionDetails = lp_client.invoke("InspectConnection".to_string()).await?;
    let lp_echo: String = lp_client
        .invoke_with_args("Echo".to_string(), |a| {
            a.argument("hello-long-polling-msgpack");
        })
        .await?;
    log::info!("  LongPolling => {lp_info:?}, echo='{lp_echo}'");
    assert_eq!(lp_info.transport, "LongPolling");
    assert_eq!(lp_echo, "hello-long-polling-msgpack");
    lp_client.stop().await;

    // 4. Stateful Reconnect over WebSockets
    log::info!("[4/5] testing Stateful Reconnect on {http_url}/hubs/transport");
    let mut sr_client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
        if http_secure {
            c.secure();
        } else {
            c.unsecure();
        }
        c.with_port(i32::from(http_port));
        c.with_transports(Transports::WEB_SOCKETS);
        c.with_stateful_reconnect(StatefulReconnectConfig::default());
    })
    .await?;
    let sr_info: ConnectionDetails = sr_client.invoke("InspectConnection".to_string()).await?;
    let c1: i64 = sr_client.invoke("IncrementCounter".to_string()).await?;
    let c2: i64 = sr_client.invoke("IncrementCounter".to_string()).await?;
    log::info!("  StatefulReconnect => {sr_info:?}, counter={c1}->{c2}");
    assert!(sr_info.stateful_reconnect);
    assert_eq!((c1, c2), (1, 2));
    sr_client.stop().await;

    // 5. rustls TLS + HTTP/2 Extended CONNECT (RFC 8441) WebSockets
    let https_info = if let (Ok(https_url), Ok(ca_path)) = (
        std::env::var("SIGNALR_HTTPS_URL"),
        std::env::var("SIGNALR_TLS_CA_PATH"),
    ) {
        log::info!(
            "[5/5] testing TLS + HTTP/2 Extended CONNECT (RFC 8441) on {https_url}/hubs/transport"
        );
        let (_, https_host, https_port) = parse_endpoint(&https_url)?;
        let ca_pem = std::fs::read(&ca_path)?;

        let ca_clone = ca_pem.clone();
        let mut h2_ws = SignalRClient::connect_with(&https_host, "hubs/transport", move |c| {
            c.secure();
            c.with_port(i32::from(https_port));
            c.with_additional_root_certificates_pem(ca_clone.clone());
            c.with_transports(Transports::WEB_SOCKETS);
            c.with_http_version(HttpVersion::Http2);
        })
        .await?;
        let h2_info: ConnectionDetails = h2_ws.invoke("InspectConnection".to_string()).await?;
        let h2_echo: String = h2_ws
            .invoke_with_args("Echo".to_string(), |a| {
                a.argument("hello-tls-h2-rfc8441");
            })
            .await?;
        log::info!("  TLS + HTTP/2 RFC 8441 WS => {h2_info:?}, echo='{h2_echo}'");
        assert_eq!(h2_info.transport, "WebSockets");
        assert_eq!(h2_echo, "hello-tls-h2-rfc8441");
        h2_ws.stop().await;
        Some((https_host, https_port, ca_pem))
    } else {
        log::info!(
            "[5/5] skipping TLS + HTTP/2 check (SIGNALR_HTTPS_URL / SIGNALR_TLS_CA_PATH not set)"
        );
        None
    };

    log::info!("06-all-transports-tls-h2 live verification PASSED!");

    if once_mode {
        return Ok(());
    }

    // Continuous health monitor: keep a live client connected (TLS HTTP/2 if configured, else WS)
    // and publish periodic latency & transport probes visible in the browser tester UI.
    let (mut monitor, transport_label) = if let Some((https_host, https_port, ca_pem)) = https_info
    {
        let client = SignalRClient::connect_with(&https_host, "hubs/transport", move |c| {
            c.secure();
            c.with_port(i32::from(https_port));
            c.with_additional_root_certificates_pem(ca_pem.clone());
            c.with_transports(Transports::WEB_SOCKETS);
            c.with_http_version(HttpVersion::Http2);
            c.with_stateful_reconnect(StatefulReconnectConfig::default());
        })
        .await?;
        (client, "TLS+HTTP/2 RFC 8441 WebSockets (StatefulReconnect)")
    } else {
        let client = SignalRClient::connect_with(&http_host, "hubs/transport", move |c| {
            if http_secure {
                c.secure();
            } else {
                c.unsecure();
            }
            c.with_port(i32::from(http_port));
            c.with_transports(Transports::WEB_SOCKETS);
            c.with_stateful_reconnect(StatefulReconnectConfig::default());
        })
        .await?;
        (client, "HTTP/1.1 WebSockets (StatefulReconnect)")
    };

    let broadcast_reg = monitor.register_typed(
        "Broadcast",
        move |_ctx, (sender, text): (String, String)| {
            log::info!("[rust-monitor] Broadcast from {sender}: {text}");
        },
    );

    log::info!("Rust transport monitor staying online over {transport_label}... (Ctrl+C to stop)");

    let mut probe_tick = tokio::time::interval(Duration::from_secs(15));
    probe_tick.tick().await;
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut probe_seq = 1u64;

    loop {
        tokio::select! {
            _ = &mut ctrl_c => {
                log::info!("shutdown signal received, disconnecting transport monitor...");
                break;
            }
            _ = probe_tick.tick() => {
                let started = Instant::now();
                let payload = format!("probe-{probe_seq}");
                match monitor
                    .invoke_with_args::<String, _>("Echo".to_string(), |a| {
                        a.argument(&payload);
                    })
                    .await
                {
                    Ok(echoed) => {
                        let rtt_ms = started.elapsed().as_secs_f64() * 1000.0;
                        let counter: i64 = monitor
                            .invoke("IncrementCounter".to_string())
                            .await
                            .unwrap_or(0);
                        let summary = format!(
                            "{transport_label} ok — echo='{echoed}', rtt={rtt_ms:.2}ms, counter={counter}"
                        );
                        log::info!("[rust-monitor] {summary}");
                        let _ = monitor
                            .invoke_with_args::<(), _>("BroadcastMessage".to_string(), |a| {
                                a.argument("Rust Monitor (TLS/H2)").argument(&summary);
                            })
                            .await;
                        probe_seq = probe_seq.wrapping_add(1);
                    }
                    Err(err) => {
                        log::warn!("[rust-monitor] echo probe failed: {err}");
                        break;
                    }
                }
            }
        }
    }

    broadcast_reg.unregister();
    monitor.stop().await;
    Ok(())
}
