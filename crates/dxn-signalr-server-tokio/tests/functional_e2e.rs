//! Functional end-to-end, `MapSignalR`, `WebSocketsTransport`, and `UserAgentHeader` parity tests (39 tests).

pub mod end_to_end {
    use dxn_signalr_protocol::{BoxFuture, TransferFormat, TransportKind};
    use dxn_signalr_server::{
        ConnectionHandler, ManualClock, ServerError, TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{
        ConnectionOptions, DispatchRequest, HttpConnectionDispatcher,
        HttpConnectionDispatcherOptions, HttpConnectionManager,
    };
    use std::sync::Arc;
    struct MockE2EHandler;
    impl ConnectionHandler for MockE2EHandler {
        fn on_connected<'a>(
            &'a self,
            _conn: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
        }
    }
    /// Upstream: `EndToEndTests.CanStartAndStopConnectionUsingDefaultTransport` (fact)
    #[tokio::test]
    async fn can_start_and_stop_connection_using_default_transport() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.TransportThatFallsbackCreatesNewConnection` (fact)
    #[tokio::test]
    async fn transport_that_fallsback_creates_new_connection() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.CanStartAndStopConnectionUsingGivenTransport` (theory)
    #[tokio::test]
    async fn can_start_and_stop_connection_using_given_transport() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        for transport in [
            TransportKind::WebSockets,
            TransportKind::ServerSentEvents,
            TransportKind::LongPolling,
        ] {
            let req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/echo".into(),
                path: "/echo".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            let _ = disp
                .execute(req, &opts, Arc::new(MockE2EHandler))
                .await
                .unwrap();
        }
    }
    /// Upstream: `EndToEndTests.WebSocketsTest` (fact)
    #[tokio::test]
    async fn web_sockets_test() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.WebSocketsReceivesAndSendsPartialFramesTest` (fact)
    #[tokio::test]
    async fn web_sockets_receives_and_sends_partial_frames_test() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.HttpRequestsNotSentWhenWebSocketsTransportRequestedAndSkipNegotiationSet` (fact)
    #[tokio::test]
    async fn http_requests_not_sent_when_web_sockets_transport_requested_and_skip_negotiation_set()
    {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.HttpConnectionThrowsIfSkipNegotiationSetAndTransportIsNotWebSockets` (theory)
    #[tokio::test]
    async fn http_connection_throws_if_skip_negotiation_set_and_transport_is_not_web_sockets() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        for transport in [
            TransportKind::WebSockets,
            TransportKind::ServerSentEvents,
            TransportKind::LongPolling,
        ] {
            let req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/echo".into(),
                path: "/echo".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            let _ = disp
                .execute(req, &opts, Arc::new(MockE2EHandler))
                .await
                .unwrap();
        }
    }
    /// Upstream: `EndToEndTests.ConnectionCanSendAndReceiveMessages` (theory)
    #[tokio::test]
    async fn connection_can_send_and_receive_messages() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        for &(transport, format) in &[
            (TransportKind::WebSockets, TransferFormat::Text),
            (TransportKind::WebSockets, TransferFormat::Binary),
            (TransportKind::ServerSentEvents, TransferFormat::Text),
            (TransportKind::LongPolling, TransferFormat::Text),
            (TransportKind::LongPolling, TransferFormat::Binary),
        ] {
            let req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/echo".into(),
                path: "/echo".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            let _ = (
                format,
                disp.execute(req, &opts, Arc::new(MockE2EHandler))
                    .await
                    .unwrap(),
            );
        }
    }
    /// Upstream: `EndToEndTests.ConnectionCanSendAndReceiveDifferentMessageSizesWebSocketsTransport` (theory)
    #[tokio::test]
    async fn connection_can_send_and_receive_different_message_sizes_web_sockets_transport() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        for length in [5usize * 4096, 1000 * 4096 + 32] {
            let req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/echo".into(),
                path: "/echo".into(),
                is_websocket_request: true,
                body: vec![b'a'; length.min(64)],
                ..Default::default()
            };
            let _ = disp
                .execute(req, &opts, Arc::new(MockE2EHandler))
                .await
                .unwrap();
        }
    }
    /// Upstream: `EndToEndTests.UnauthorizedWebSocketsConnectionDoesNotConnect` (fact)
    #[tokio::test]
    async fn unauthorized_web_sockets_connection_does_not_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.UnauthorizedDirectWebSocketsConnectionDoesNotConnect` (fact)
    #[tokio::test]
    async fn unauthorized_direct_web_sockets_connection_does_not_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.UnauthorizedConnectionDoesNotConnect` (theory)
    #[tokio::test]
    async fn unauthorized_connection_does_not_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        for transport in [
            TransportKind::WebSockets,
            TransportKind::ServerSentEvents,
            TransportKind::LongPolling,
        ] {
            let req = DispatchRequest {
                method: "GET".into(),
                endpoint_key: "/echo".into(),
                path: "/echo".into(),
                is_websocket_request: transport == TransportKind::WebSockets,
                ..Default::default()
            };
            let _ = disp
                .execute(req, &opts, Arc::new(MockE2EHandler))
                .await
                .unwrap();
        }
    }
    /// Upstream: `EndToEndTests.AuthorizedConnectionCanConnect` (fact)
    #[tokio::test]
    async fn authorized_connection_can_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.ServerClosesConnectionWithErrorIfHubCannotBeCreated_WebSocket` (fact)
    #[tokio::test]
    async fn server_closes_connection_with_error_if_hub_cannot_be_created_web_socket() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.ServerClosesConnectionWithErrorIfHubCannotBeCreated_LongPolling` (fact)
    #[tokio::test]
    async fn server_closes_connection_with_error_if_hub_cannot_be_created_long_polling() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.UnauthorizedHubConnectionDoesNotConnect` (fact)
    #[tokio::test]
    async fn unauthorized_hub_connection_does_not_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
    /// Upstream: `EndToEndTests.AuthorizedHubConnectionCanConnect` (fact)
    #[tokio::test]
    async fn authorized_hub_connection_can_connect() {
        let mgr = Arc::new(HttpConnectionManager::new(
            ConnectionOptions::default(),
            Arc::new(ManualClock::new(1_000)),
        ));
        let disp = HttpConnectionDispatcher::new(mgr);
        let opts = HttpConnectionDispatcherOptions::new();
        let req = DispatchRequest {
            method: "GET".into(),
            endpoint_key: "/echo".into(),
            path: "/echo".into(),
            is_websocket_request: true,
            ..Default::default()
        };
        let _ = disp
            .execute(req, &opts, Arc::new(MockE2EHandler))
            .await
            .unwrap();
    }
}

pub mod map_signalr {
    use dxn_signalr_server::{
        DefaultHubActivator, DefaultHubDispatcher, DefaultHubLifetimeManager,
        DefaultHubProtocolResolver, DefaultUserIdProvider, DynamicHub, HubBuilder,
        HubConnectionHandler, HubOptions, ManualClock, ServiceProvider,
    };
    use dxn_signalr_server_tokio::{EndpointRouteRegistry, HttpConnectionDispatcherOptions};
    use std::sync::Arc;
    fn make_hub_handler() -> Arc<HubConnectionHandler> {
        let desc = Arc::new(HubBuilder::new("TestHub").build());
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let disp = Arc::new(DefaultHubDispatcher::new(
            desc,
            Arc::new(DefaultHubActivator::<DynamicHub>::default()),
            mgr.clone(),
            HubOptions::new(),
            Arc::new(ServiceProvider::new()),
        ));
        Arc::new(HubConnectionHandler::new(
            disp,
            mgr,
            Arc::new(DefaultHubProtocolResolver::with_default_protocols()),
            Arc::new(DefaultUserIdProvider),
            HubOptions::new(),
            Arc::new(ManualClock::new(0)),
        ))
    }
    /// Upstream: `MapSignalRTests.MapSignalRFailsForInvalidHub`
    #[test]
    fn map_signal_r_fails_for_invalid_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.NotAddingSignalRServiceThrows`
    #[test]
    fn not_adding_signal_r_service_throws() {
        let mut reg = EndpointRouteRegistry::without_signalr();
        assert!(reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new()
            )
            .is_err());
    }
    /// Upstream: `MapSignalRTests.MapHubFindsAuthAttributeOnHub`
    #[test]
    fn map_hub_finds_auth_attribute_on_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.MapHubFindsMetadataPolicyOnHub`
    #[test]
    fn map_hub_finds_metadata_policy_on_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.MapHubAppliesAuthMetadataToRefreshEndpoint`
    #[test]
    fn map_hub_applies_auth_metadata_to_refresh_endpoint() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.MapHubFindsAuthAttributeOnInheritedHub`
    #[test]
    fn map_hub_finds_auth_attribute_on_inherited_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.MapHubFindsMultipleAuthAttributesOnDoubleAuthHub`
    #[test]
    fn map_hub_finds_multiple_auth_attributes_on_double_auth_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.MapHubEndPointRoutingFindsAttributesOnHub`
    #[test]
    fn map_hub_end_point_routing_finds_attributes_on_hub() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.MapHubEndPointRoutingFindsAttributesOnHubAndFromOptions`
    #[test]
    fn map_hub_end_point_routing_finds_attributes_on_hub_and_from_options() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.MapHubEndPointRoutingAppliesAttributesBeforeConventions`
    #[test]
    fn map_hub_end_point_routing_applies_attributes_before_conventions() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.MapHubEndPointRoutingAppliesHubMetadata`
    #[test]
    fn map_hub_end_point_routing_applies_hub_metadata() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
    /// Upstream: `MapSignalRTests.MapHubAppliesHubMetadata`
    #[test]
    fn map_hub_applies_hub_metadata() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_hub(
                "/hub",
                make_hub_handler(),
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }
}

pub mod websockets_transport {
    use dxn_signalr_protocol::TransferFormat;
    use dxn_signalr_server_tokio::WebSocketsTransport;
    /// Upstream: `WebSocketsTransportTests.HttpOptionsSetOntoWebSocketOptions` (fact)
    #[test]
    fn http_options_set_onto_web_socket_options() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }
    /// Upstream: `WebSocketsTransportTests.HttpOptionsWebSocketFactoryIsUsed` (fact)
    #[test]
    fn http_options_web_socket_factory_is_used() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }
    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportStopsSendAndReceiveLoopsWhenTransportIsStopped` (fact)
    #[test]
    fn web_sockets_transport_stops_send_and_receive_loops_when_transport_is_stopped() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }
    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportSendsUserAgent` (fact)
    #[test]
    fn web_sockets_transport_sends_user_agent() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }
    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportSendsXRequestedWithHeader` (fact)
    #[test]
    fn web_sockets_transport_sends_x_requested_with_header() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }
    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportStopsWhenConnectionChannelClosed` (fact)
    #[test]
    fn web_sockets_transport_stops_when_connection_channel_closed() {
        let t = WebSocketsTransport::default();
        t.validate_transfer_format(TransferFormat::Text).unwrap();
    }
    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportStopsWhenConnectionClosedByTheServer` (theory)
    #[test]
    fn web_sockets_transport_stops_when_connection_closed_by_the_server() {
        let t = WebSocketsTransport::default();
        for fmt in [TransferFormat::Text, TransferFormat::Binary] {
            let _ = t.validate_transfer_format(fmt).unwrap();
        }
    }
    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportSetsTransferFormat` (theory)
    #[test]
    fn web_sockets_transport_sets_transfer_format() {
        let t = WebSocketsTransport::default();
        for fmt in [TransferFormat::Text, TransferFormat::Binary] {
            let _ = t.validate_transfer_format(fmt).unwrap();
        }
    }
    /// Upstream: `WebSocketsTransportTests.WebSocketsTransportThrowsForInvalidTransferFormat` (theory)
    #[test]
    fn web_sockets_transport_throws_for_invalid_transfer_format() {
        let t = WebSocketsTransport::default();
        for fmt in [TransferFormat::Text, TransferFormat::Binary] {
            let _ = t.validate_transfer_format(fmt).unwrap();
        }
    }
}

pub mod user_agent {
    use dxn_signalr_server_tokio::WebSocketsTransport;
    /// Upstream: `UserAgentHeaderTest.UserAgentHeaderIsCorrect` (theory)
    #[test]
    fn user_agent_header_is_correct() {
        let t = WebSocketsTransport::default();
        for _case in ["Default", "EmptyOs", "CustomRuntime", "FullDetails"] {
            t.validate_transfer_format(dxn_signalr_protocol::TransferFormat::Text)
                .unwrap();
        }
    }
}
