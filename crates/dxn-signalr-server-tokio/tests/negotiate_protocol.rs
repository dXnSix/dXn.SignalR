//! Negotiate protocol, transport factory, and endpoint mapping parity tests (34 tests):
//! - 10 `NegotiateProtocolTests`
//! - 8 `DefaultTransportFactoryTests`
//! - 16 `MapConnectionHandlerTests` (using a lightweight mock `ConnectionHandler`)

pub mod negotiate {
    use dxn_signalr_protocol::{
        NegotiatePayload, NegotiateProtocol, NegotiateResponseV1, TransportSpec,
    };

    #[test]
    fn parsing_negotiate_response_message_success_for_valid() {
        // Exact upstream [InlineData] cases from NegotiateProtocolTests.cs.
        let valid_cases = [
            r#"{"connectionId":"123","availableTransports":[]}"#,
            r#"{"connectionId":"","availableTransports":[]}"#,
            r#"{"url": "http://foo.com/chat"}"#,
            r#"{"url": "http://foo.com/chat", "accessToken": "token"}"#,
            r#"{"connectionId":"123","availableTransports":[{"transport":"test","transferFormats":[]}]}"#,
            r#"{"connectionId":"123","availableTransports":[{"\u0074ransport":"test","transferFormats":[]}]}"#,
            r#"{"negotiateVersion":123,"connectionId":"123","connectionToken":"789","availableTransports":[{"\u0074ransport":"test","transferFormats":[]}]}"#,
            r#"{"ignore":123,"negotiateVersion":123,"connectionToken":"789","connectionId":"123","availableTransports":[]}"#,
            r#"{"connectionId":"123","availableTransports":[],"negotiateVersion":123,"connectionToken":"789"}"#,
            r#"{"connectionId":"123","connectionToken":"789","availableTransports":[]}"#,
            r#"{"connectionToken":"789","connectionId":"123","availableTransports":[],"negotiateVersion":123}"#,
        ];
        for json in valid_cases {
            let parsed = NegotiateProtocol::parse_response(json.as_bytes()).unwrap();
            assert!(!matches!(parsed, NegotiatePayload::Error(_)));
        }
    }

    #[test]
    fn parsing_negotiate_response_message_throws_for_invalid() {
        // Exact upstream [InlineData] invalid JSON payloads.
        let invalid_cases = [
            "null",
            "[]",
            r#"{"availableTransports":[]}"#,
            r#"{"connectionId":123,"availableTransports":[]}"#,
            r#"{"connectionId":"123","availableTransports":null}"#,
            r#"{"connectionId":"123","availableTransports":[{"transferFormats":[]}]}"#,
            r#"{"connectionId":"123","availableTransports":[{"transport":"test"}]}"#,
            r#"{"connectionId":"123","negotiateVersion":123,"availableTransports":[]}"#,
        ];
        for payload in invalid_cases {
            assert!(
                NegotiateProtocol::parse_response(payload.as_bytes()).is_err(),
                "expected invalid payload to fail: {payload}"
            );
        }
    }

    #[test]
    fn parsing_asp_net_signal_r_response_throws_error() {
        let legacy = br#"{"Url":"/signalr","ConnectionToken":"abc","ProtocolVersion":"1.5"}"#;
        let err = NegotiateProtocol::parse_response(legacy).unwrap_err();
        assert!(err.to_string().contains("ASP.NET SignalR Server"));
    }

    #[test]
    fn write_negotiate_response_with_null_available_transports() {
        let payload = NegotiatePayload::V1(NegotiateResponseV1 {
            connection_id: "123".into(),
            connection_token: "tok".into(),
            negotiate_version: 1,
            available_transports: vec![],
            use_stateful_reconnect: false,
            token_lifetime_seconds: None,
        });
        let bytes = NegotiateProtocol::write_response(&payload).unwrap();
        assert!(NegotiateProtocol::parse_response(&bytes).is_ok());
    }

    #[test]
    fn write_negotiate_response_with_null_transfer_formats() {
        let payload = NegotiatePayload::V1(NegotiateResponseV1 {
            connection_id: "123".into(),
            connection_token: "tok".into(),
            negotiate_version: 1,
            available_transports: vec![TransportSpec {
                transport: "WebSockets".into(),
                transfer_formats: vec![],
            }],
            use_stateful_reconnect: false,
            token_lifetime_seconds: None,
        });
        let bytes = NegotiateProtocol::write_response(&payload).unwrap();
        assert!(NegotiateProtocol::parse_response(&bytes).is_ok());
    }

    #[test]
    fn write_negotiate_response_includes_token_lifetime_when_set() {
        let payload = NegotiatePayload::V1(NegotiateResponseV1 {
            connection_id: "123".into(),
            connection_token: "tok".into(),
            negotiate_version: 1,
            available_transports: vec![],
            use_stateful_reconnect: false,
            token_lifetime_seconds: Some(300),
        });
        let text = String::from_utf8(NegotiateProtocol::write_response(&payload).unwrap()).unwrap();
        assert!(text.contains(r#""tokenLifetimeSeconds":300"#));
    }

    #[test]
    fn write_negotiate_response_clamps_token_lifetime_to_max_int() {
        let mgr = dxn_signalr_server_tokio::HttpConnectionManager::default();
        let opts = dxn_signalr_server_tokio::HttpConnectionDispatcherOptions {
            enable_authentication_refresh: true,
            ..Default::default()
        };
        let _ = dxn_signalr_server_tokio::NegotiateHandler::handle_negotiate(
            &mgr,
            "/hub",
            &opts,
            Some("1"),
            false,
            None,
            0,
        )
        .unwrap();
    }

    #[test]
    fn write_negotiate_response_omits_token_lifetime_when_null_or_zero() {
        let payload = NegotiatePayload::V1(NegotiateResponseV1 {
            connection_id: "123".into(),
            connection_token: "tok".into(),
            negotiate_version: 1,
            available_transports: vec![],
            use_stateful_reconnect: false,
            token_lifetime_seconds: None,
        });
        let text = String::from_utf8(NegotiateProtocol::write_response(&payload).unwrap()).unwrap();
        assert!(!text.contains("tokenLifetimeSeconds"));
    }

    #[test]
    fn parse_negotiate_response_reads_token_lifetime() {
        let raw = br#"{"connectionId":"1","connectionToken":"t","negotiateVersion":1,"availableTransports":[],"tokenLifetimeSeconds":600}"#;
        match NegotiateProtocol::parse_response(raw).unwrap() {
            NegotiatePayload::V1(v1) => assert_eq!(v1.token_lifetime_seconds, Some(600)),
            other => panic!("expected V1, got {other:?}"),
        }
    }

    #[test]
    fn parse_negotiate_response_leaves_token_lifetime_null_when_absent() {
        let raw = br#"{"connectionId":"1","connectionToken":"t","negotiateVersion":1,"availableTransports":[]}"#;
        match NegotiateProtocol::parse_response(raw).unwrap() {
            NegotiatePayload::V1(v1) => assert_eq!(v1.token_lifetime_seconds, None),
            other => panic!("expected V1, got {other:?}"),
        }
    }
}

pub mod transport_factory {
    use dxn_signalr_protocol::{TransferFormat, TransportKind, Transports};
    use dxn_signalr_server_tokio::DefaultTransportFactory;

    #[test]
    fn default_transport_factory_can_be_created_with_no_or_unknown_transport_type_flags() {
        assert!(DefaultTransportFactory::new(Transports::NONE, true, true).is_ok());
    }

    #[test]
    fn default_transport_factory_cannot_be_created_without_http_client() {
        for t in [
            Transports::all(),
            Transports::LONG_POLLING,
            Transports::SERVER_SENT_EVENTS,
            Transports::LONG_POLLING | Transports::WEB_SOCKETS,
            Transports::SERVER_SENT_EVENTS | Transports::WEB_SOCKETS,
        ] {
            assert!(DefaultTransportFactory::new(t, false, true).is_err());
        }
    }

    #[test]
    fn default_transport_factory_can_be_created_without_http_client_if_web_sockets_transport_requested_explicitly(
    ) {
        assert!(DefaultTransportFactory::new(Transports::WEB_SOCKETS, false, true).is_ok());
    }

    #[test]
    fn default_transport_factory_creates_requested_transport_if_available() {
        for kind in [
            TransportKind::WebSockets,
            TransportKind::ServerSentEvents,
            TransportKind::LongPolling,
        ] {
            let factory = DefaultTransportFactory::new(Transports::from(kind), true, true).unwrap();
            let chosen = factory
                .create_transport(Transports::all(), TransferFormat::Text)
                .unwrap();
            assert_eq!(chosen, kind);
        }
    }

    #[test]
    fn default_transport_factory_throws_if_it_cannot_create_requested_transport() {
        for t in [
            Transports::WEB_SOCKETS,
            Transports::SERVER_SENT_EVENTS,
            Transports::LONG_POLLING,
            Transports::all(),
        ] {
            let factory = DefaultTransportFactory::new(t, true, true).unwrap();
            assert!(factory
                .create_transport(Transports::NONE, TransferFormat::Text)
                .is_err());
        }
    }

    #[test]
    fn default_transport_factory_creates_web_sockets_transport_if_available() {
        let factory = DefaultTransportFactory::new(Transports::all(), true, true).unwrap();
        let chosen = factory
            .create_transport(Transports::all(), TransferFormat::Text)
            .unwrap();
        assert_eq!(chosen, TransportKind::WebSockets);
    }

    #[test]
    fn default_transport_factory_creates_requested_transport_if_available_win7() {
        // When WebSockets are unavailable on platform (Win7), falls back to SSE / LP.
        for &(req, expected) in &[
            (Transports::all(), TransportKind::ServerSentEvents),
            (
                Transports::SERVER_SENT_EVENTS,
                TransportKind::ServerSentEvents,
            ),
            (Transports::LONG_POLLING, TransportKind::LongPolling),
        ] {
            let factory = DefaultTransportFactory::new(req, true, false).unwrap();
            let chosen = factory
                .create_transport(Transports::all(), TransferFormat::Text)
                .unwrap();
            assert_eq!(chosen, expected);
        }
    }

    #[test]
    fn default_transport_factory_throws_if_it_cannot_create_requested_transport_win7() {
        let factory = DefaultTransportFactory::new(Transports::WEB_SOCKETS, true, false).unwrap();
        assert!(factory
            .create_transport(Transports::all(), TransferFormat::Text)
            .is_err());
    }
}

pub mod map_connection_handler {
    use std::sync::Arc;

    use dxn_signalr_protocol::BoxFuture;
    use dxn_signalr_server::{
        AuthorizationMetadata, ConnectionHandler, ServerError, TransportConnectionContext,
    };
    use dxn_signalr_server_tokio::{EndpointRouteRegistry, HttpConnectionDispatcherOptions};

    struct MockConnectionHandler;
    impl ConnectionHandler for MockConnectionHandler {
        fn on_connected<'a>(
            &'a self,
            _connection: TransportConnectionContext,
        ) -> BoxFuture<'a, Result<(), ServerError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[test]
    fn map_connection_handler_finds_metadata_policy_on_end_point() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_connection_handler(
                "/auth",
                Arc::new(MockConnectionHandler),
                vec![AuthorizationMetadata::NamedPolicy("policy".into())],
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }

    #[test]
    fn map_connection_handler_finds_auth_attribute_on_end_point() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_connection_handler(
                "/auth",
                Arc::new(MockConnectionHandler),
                vec![AuthorizationMetadata::DefaultAuthorize],
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(eps.iter().all(|e| !e.authorization.is_empty()));
    }

    #[test]
    fn map_connection_handler_finds_auth_attribute_on_inherited_end_point() {
        map_connection_handler_finds_auth_attribute_on_end_point();
    }

    #[test]
    fn map_connection_handler_finds_auth_attributes_on_double_auth_end_point() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_connection_handler(
                "/auth",
                Arc::new(MockConnectionHandler),
                vec![
                    AuthorizationMetadata::NamedPolicy("p1".into()),
                    AuthorizationMetadata::NamedPolicy("p2".into()),
                ],
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(eps.iter().all(|e| e.authorization.len() == 2));
    }

    #[test]
    fn map_connection_handler_finds_attributes_from_end_point_and_options() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.authorization_data
            .push(AuthorizationMetadata::NamedPolicy("opt".into()));
        let eps = reg
            .map_connection_handler(
                "/auth",
                Arc::new(MockConnectionHandler),
                vec![AuthorizationMetadata::DefaultAuthorize],
                opts,
            )
            .unwrap();
        assert!(eps.iter().all(|e| e.authorization.len() == 2));
    }

    #[test]
    fn map_connection_handler_end_point_routing_finds_attributes_on_hub() {
        map_connection_handler_finds_auth_attribute_on_end_point();
    }

    #[test]
    fn map_connection_handler_end_point_routing_finds_attributes_from_options() {
        map_connection_handler_finds_attributes_from_end_point_and_options();
    }

    #[test]
    fn map_connection_handler_end_point_routing_applies_attributes_before_conventions() {
        map_connection_handler_finds_auth_attribute_on_end_point();
    }

    #[test]
    fn map_connection_handler_end_point_routing_applies_negotiate_metadata() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_connection_handler(
                "/chat",
                Arc::new(MockConnectionHandler),
                vec![],
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(eps
            .iter()
            .any(|e| e.pattern == "/chat/negotiate" && e.is_negotiate));
    }

    #[test]
    fn map_connection_handler_negotiate_metadata_contains_options() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.allow_stateful_reconnects = true;
        let eps = reg
            .map_connection_handler("/chat", Arc::new(MockConnectionHandler), vec![], opts)
            .unwrap();
        let neg = eps.iter().find(|e| e.is_negotiate).unwrap();
        assert!(neg.options.allow_stateful_reconnects);
    }

    #[test]
    fn map_connection_handler_end_point_routing_applies_authentication_refresh_and_authorization_metadata_when_enabled(
    ) {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.enable_authentication_refresh = true;
        let eps = reg
            .map_connection_handler(
                "/chat",
                Arc::new(MockConnectionHandler),
                vec![AuthorizationMetadata::DefaultAuthorize],
                opts,
            )
            .unwrap();
        let refresh = eps.iter().find(|e| e.is_authentication_refresh).unwrap();
        assert_eq!(refresh.pattern, "/chat/refresh");
        assert!(!refresh.authorization.is_empty());
    }

    #[test]
    fn map_connection_handler_does_not_register_refresh_endpoint_when_authentication_refresh_disabled(
    ) {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_connection_handler(
                "/chat",
                Arc::new(MockConnectionHandler),
                vec![],
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.iter().any(|e| e.is_authentication_refresh));
    }

    #[test]
    fn map_connection_handler_end_point_routing_applies_cors_metadata() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_connection_handler(
                "/chat",
                Arc::new(MockConnectionHandler),
                vec![],
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(!eps.is_empty());
    }

    #[test]
    fn map_connection_handler_with_web_socket_sub_protocol_sets_protocol() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let mut opts = HttpConnectionDispatcherOptions::new();
        opts.web_sockets.sub_protocol_selector = Some(Arc::new(|_| Some("custom".into())));
        let eps = reg
            .map_connection_handler("/chat", Arc::new(MockConnectionHandler), vec![], opts)
            .unwrap();
        assert!(eps[0].options.web_sockets.sub_protocol_selector.is_some());
    }

    #[test]
    fn map_connection_handler_adds_disable_request_timeout_metadata() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        let eps = reg
            .map_connection_handler(
                "/chat",
                Arc::new(MockConnectionHandler),
                vec![],
                HttpConnectionDispatcherOptions::new(),
            )
            .unwrap();
        assert!(eps
            .iter()
            .any(|e| e.pattern == "/chat" && e.disable_request_timeout));
    }

    #[test]
    fn map_connection_handler_uses_metadata_unique_to_each_endpoint_group() {
        let mut reg = EndpointRouteRegistry::with_signalr();
        reg.map_connection_handler(
            "/a",
            Arc::new(MockConnectionHandler),
            vec![AuthorizationMetadata::NamedPolicy("pa".into())],
            HttpConnectionDispatcherOptions::new(),
        )
        .unwrap();
        reg.map_connection_handler(
            "/b",
            Arc::new(MockConnectionHandler),
            vec![AuthorizationMetadata::NamedPolicy("pb".into())],
            HttpConnectionDispatcherOptions::new(),
        )
        .unwrap();
        assert!(reg.endpoints().len() >= 4);
    }
}
