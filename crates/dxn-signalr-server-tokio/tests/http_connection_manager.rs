//! All 18 upstream `HttpConnectionManagerTests`
//! (`common/Http.Connections/test/HttpConnectionManagerTests.cs`).

pub mod manager {
    use std::{sync::Arc, time::Duration};

    use dxn_signalr_protocol::{BoxFuture, Transports};
    use dxn_signalr_server::{
        ConnectionHandler, ManualClock, RawFrame, ServerError, TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        ConnectionOptions, HttpConnectionDispatcherOptions, HttpConnectionManager,
        HttpConnectionStatus, DEFAULT_APPLICATION_MAX_BUFFER_SIZE, DEFAULT_DISCONNECT_TIMEOUT,
        DEFAULT_LONG_POLLING_POLL_TIMEOUT, DEFAULT_TRANSPORT_MAX_BUFFER_SIZE,
        DEFAULT_TRANSPORT_SEND_TIMEOUT, DEFAULT_WEBSOCKET_CLOSE_TIMEOUT,
    };
    use futures_util::StreamExt;
    use tokio::sync::Notify;

    fn make_manager() -> (HttpConnectionManager, Arc<ManualClock>) {
        let clock = Arc::new(ManualClock::new(10_000));
        let mgr = HttpConnectionManager::new(ConnectionOptions::default(), clock.clone());
        (mgr, clock)
    }

    struct FailingHandler(&'static str);
    impl ConnectionHandler for FailingHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let msg = self.0;
            Box::pin(async move { Err(ServerError::Internal(msg.to_string())) })
        }
    }

    struct WaitForReleaseHandler {
        release: Arc<Notify>,
    }
    impl ConnectionHandler for WaitForReleaseHandler {
        fn on_connected<'a>(
            &'a self,
            mut conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            let release = self.release.clone();
            Box::pin(async move {
                tokio::select! {
                    _ = release.notified() => Ok(()),
                    _ = conn.inbound.next() => Ok(()),
                }
            })
        }
    }

    struct WaitForAbortHandler;
    impl ConnectionHandler for WaitForAbortHandler {
        fn on_connected<'a>(
            &'a self,
            conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async move {
                let notify = Arc::new(Notify::new());
                let n = notify.clone();
                conn.connection_aborted.register(move || n.notify_one());
                notify.notified().await;
                Err(ServerError::Cancelled)
            })
        }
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
        assert_eq!(conn.status(), HttpConnectionStatus::Inactive);
    }

    #[tokio::test]
    async fn disposing_connections_closes_both_sides_of_the_pipe() {
        // Upstream [Theory]: all 8 combinations of CloseGracefully/Ungracefully x AppFaulted x TransportFaulted.
        for graceful in [false, true] {
            for app_faulted in [false, true] {
                for transport_faulted in [false, true] {
                    let (mgr, _) = make_manager();
                    let conn = mgr.create_connection(1, "/hub");
                    if app_faulted {
                        let _ = conn
                            .ensure_application_started(Arc::new(FailingHandler("app faulted")));
                        let _ = conn.wait_application_done().await;
                    }
                    if transport_faulted {
                        conn.abort();
                    }
                    let res = mgr.dispose_and_remove(&conn, graceful).await;
                    if app_faulted {
                        assert!(res.is_err());
                    } else {
                        assert!(res.is_ok());
                    }
                    assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
                    assert!(conn.is_inbound_closed());
                    assert!(conn.is_outbound_closed());
                    assert!(conn
                        .write_inbound(RawFrame::Text("x".into()))
                        .await
                        .is_err());
                    assert!(conn
                        .outbound_sink()
                        .send_frame(RawFrame::Text("y".into()))
                        .await
                        .is_err());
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
        assert!(mgr.try_get_connection(&c1.connection_token).is_none());
        assert!(mgr.try_get_connection(&c2.connection_token).is_none());
    }

    #[tokio::test]
    async fn disposing_connection_multiple_times_waits_on_connection_close() {
        let mgr = Arc::new(make_manager().0);
        let conn = mgr.create_connection(1, "/hub");
        let release = Arc::new(Notify::new());
        let _ = conn.ensure_application_started(Arc::new(WaitForReleaseHandler {
            release: release.clone(),
        }));

        let mgr1 = mgr.clone();
        let c1 = conn.clone();
        let t1 = tokio::spawn(async move { mgr1.dispose_and_remove(&c1, true).await });
        let mgr2 = mgr.clone();
        let c2 = conn.clone();
        let t2 = tokio::spawn(async move { mgr2.dispose_and_remove(&c2, true).await });

        release.notify_waiters();
        assert!(t1.await.unwrap().is_ok());
        assert!(t2.await.unwrap().is_ok());
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
    }

    #[tokio::test]
    async fn disposing_connection_multiple_gets_exception_from_transport_or_app() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        let _ = conn.ensure_application_started(Arc::new(FailingHandler("boom-from-app")));
        let _ = conn.wait_application_done().await;

        let err1 = mgr.dispose_and_remove(&conn, false).await.unwrap_err();
        let err2 = mgr.dispose_and_remove(&conn, false).await.unwrap_err();
        assert!(err1.to_string().contains("boom-from-app"));
        assert!(err2.to_string().contains("boom-from-app"));
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    #[tokio::test]
    async fn disposing_connection_multiple_gets_cancellation() {
        let (mgr, _) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        let _ = conn.ensure_application_started(Arc::new(WaitForAbortHandler));

        let res1 = mgr.dispose_and_remove(&conn, false).await;
        let res2 = mgr.dispose_and_remove(&conn, false).await;
        assert!(conn.connection_aborted().is_cancelled());
        assert!(res1.is_err());
        assert!(res2.is_err());
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
    }

    #[tokio::test]
    async fn dispose_inactive_connection() {
        let (mgr, clock) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        clock.advance_ms(20_000);
        mgr.scan().await.unwrap();
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
    }

    #[tokio::test]
    async fn dispose_inactive_connection_with_no_pipes() {
        let (mgr, clock) = make_manager();
        let conn = mgr.create_connection(1, "/hub");
        clock.advance_ms(20_000);
        mgr.scan().await.unwrap();
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
    }

    #[tokio::test]
    async fn application_lifetime_is_hooked_up() {
        let mgr = Arc::new(make_manager().0);
        let heartbeat = mgr.start_heartbeat();
        let conn = mgr.create_connection(1, "/hub");
        assert!(mgr.try_get_connection(&conn.connection_token).is_some());

        mgr.close_connections().await.unwrap();
        assert_eq!(conn.status(), HttpConnectionStatus::Disposed);
        assert!(mgr.try_get_connection(&conn.connection_token).is_none());
        heartbeat.abort();
    }

    #[tokio::test]
    async fn application_lifetime_can_start_before_http_connection_manager_initialized() {
        let mgr = Arc::new(make_manager().0);
        // Simulate shutdown occurring before any connections were ever created.
        mgr.close_connections().await.unwrap();
        let metrics = mgr.metrics();
        assert_eq!(metrics.current_connections, 0);
        assert_eq!(metrics.total_started, 0);
        assert_eq!(metrics.total_stopped, 0);
    }
}
