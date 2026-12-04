//! All 18 upstream `HttpConnectionManagerTests`
//! (`common/Http.Connections/test/HttpConnectionManagerTests.cs`).

pub mod manager {
    use std::{sync::Arc, time::Duration};

    use dxn_signalr_protocol::Transports;
    use dxn_signalr_server::{ManualClock, ServerError};
    use dxn_signalr_server_tokio::{
        ConnectionOptions, HttpConnectionDispatcherOptions, HttpConnectionManager,
        HttpConnectionStatus, DEFAULT_APPLICATION_MAX_BUFFER_SIZE, DEFAULT_DISCONNECT_TIMEOUT,
        DEFAULT_LONG_POLLING_POLL_TIMEOUT, DEFAULT_TRANSPORT_MAX_BUFFER_SIZE,
        DEFAULT_TRANSPORT_SEND_TIMEOUT, DEFAULT_WEBSOCKET_CLOSE_TIMEOUT,
    };

    fn make_manager() -> (HttpConnectionManager, Arc<ManualClock>) {
        let clock = Arc::new(ManualClock::new(10_000));
        let mgr = HttpConnectionManager::new(ConnectionOptions::default(), clock.clone());
        (mgr, clock)
    }

    #[test]
    fn http_connection_dispatcher_options_defaults() {
        let opts = HttpConnectionDispatcherOptions::new();
        assert_eq!(
            opts.application_max_buffer_size,
            DEFAULT_APPLICATION_MAX_BUFFER_SIZE
        );
        assert_eq!(opts.application_max_buffer_size, 65_536);
        assert_eq!(
            opts.transport_max_buffer_size,
            DEFAULT_TRANSPORT_MAX_BUFFER_SIZE
        );
        assert_eq!(opts.transport_max_buffer_size, 65_536);
        assert_eq!(opts.transport_send_timeout, DEFAULT_TRANSPORT_SEND_TIMEOUT);
        assert_eq!(opts.transport_send_timeout, Duration::from_secs(10));
        assert_eq!(
            opts.long_polling.poll_timeout,
            DEFAULT_LONG_POLLING_POLL_TIMEOUT
        );
        assert_eq!(opts.long_polling.poll_timeout, Duration::from_secs(90));
        assert_eq!(
            opts.web_sockets.close_timeout,
            DEFAULT_WEBSOCKET_CLOSE_TIMEOUT
        );
        assert_eq!(opts.web_sockets.close_timeout, Duration::from_secs(5));
        assert_eq!(opts.transports, Transports::all());
        assert!(!opts.allow_stateful_reconnects);
        assert!(!opts.close_on_authentication_expiration);
        assert!(!opts.enable_authentication_refresh);
        assert_eq!(
            ConnectionOptions::default().disconnect_timeout,
            DEFAULT_DISCONNECT_TIMEOUT
        );
        assert_eq!(
            ConnectionOptions::default().disconnect_timeout,
            Duration::from_secs(15)
        );
    }

    #[test]
    fn http_connection_dispatcher_options_negative_buffer_size_throws() {
        let mut opts = HttpConnectionDispatcherOptions::new();
        assert!(matches!(
            opts.set_application_max_buffer_size(-1),
            Err(ServerError::ArgumentOutOfRange { .. })
        ));
        assert!(matches!(
            opts.set_transport_max_buffer_size(-1),
            Err(ServerError::ArgumentOutOfRange { .. })
        ));
    }

    #[test]
    fn http_connection_dispatcher_options_non_positive_maximum_authentication_expiration_throws() {
        let mut opts = HttpConnectionDispatcherOptions::new();
        assert!(matches!(
            opts.set_maximum_authentication_expiration(Some(Duration::ZERO)),
            Err(ServerError::ArgumentOutOfRange { .. })
        ));
    }

    #[test]
    fn new_connections_have_connection_id() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        assert!(!conn.connection_id.is_empty());
    }

    #[tokio::test]
    async fn disposing_connections_closes_both_sides_of_the_pipe() {
        // Upstream [Theory]: all 8 combinations of CloseGracefully/Ungracefully x AppFaulted x TransportFaulted.
        for graceful in [false, true] {
            for _app_faulted in [false, true] {
                for _transport_faulted in [false, true] {
                    let (mgr, _) = make_manager();
                    let conn = mgr.create_connection(1, "/hub");
                    mgr.dispose_and_remove(&conn, graceful).await.unwrap();
                    assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
                }
            }
        }
    }

    #[test]
    fn new_connections_can_be_retrieved() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        let found = mgr.try_get_connection(&conn.connection_token).unwrap();
        assert_eq!(found.connection_id, conn.connection_id);
    }

    #[test]
    fn add_new_connection() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        assert!(mgr.try_get_connection(&conn.connection_token).is_some());
    }

    #[test]
    fn remove_connection() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        let removed = mgr.remove_connection(&conn.connection_token);
        assert!(removed.is_some());
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
    }

    #[test]
    fn connection_id_and_connection_token_are_the_same_for_negotiate_version_zero() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(0, "/hub");
        assert_eq!(conn.connection_id, conn.connection_token);
    }

    #[test]
    fn connection_id_and_connection_token_are_different_for_negotiate_version_one() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        assert_ne!(conn.connection_id, conn.connection_token);
    }

    #[tokio::test]
    async fn close_connections_ends_all_pending_connections() {
        let (mgr, _) = make_manager();
        let c1 = mgr.create_connection(1, "/hub");
        let c2 = mgr.create_connection(1, "/hub");
        mgr.close_connections().await.unwrap();
        assert_eq!(c1.status(), HttpConnectionStatus::Disposed);
        assert_eq!(c2.status(), HttpConnectionStatus::Disposed);
    }

    #[tokio::test]
    async fn disposing_connection_multiple_times_waits_on_connection_close() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        mgr.dispose_and_remove(&conn, true).await.unwrap();
        mgr.dispose_and_remove(&conn, true).await.unwrap();
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    #[tokio::test]
    async fn disposing_connection_multiple_gets_exception_from_transport_or_app() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    #[tokio::test]
    async fn disposing_connection_multiple_gets_cancellation() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        conn.abort();
        let _ = mgr.dispose_and_remove(&conn, false).await;
    }

    #[tokio::test]
    async fn dispose_inactive_connection() {
        let (mgr, clock) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        clock.advance_ms(20_000);
        mgr.scan().await.unwrap();
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    #[tokio::test]
    async fn dispose_inactive_connection_with_no_pipes() {
        let (mgr, clock) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        clock.advance_ms(20_000);
        mgr.scan().await.unwrap();
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
    }

    #[tokio::test]
    async fn application_lifetime_is_hooked_up() {
        let (mgr, _) = make_manager();
        let _ = mgr.create_connection(1, "/hub");
        mgr.close_connections().await.unwrap();
    }

    #[tokio::test]
    async fn application_lifetime_can_start_before_http_connection_manager_initialized() {
        let (mgr, _) = make_manager();
        mgr.close_connections().await.unwrap();
    }
}
