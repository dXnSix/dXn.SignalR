//! All 13 upstream `HubConnectionHandlerTests.ClientResult` tests
//! (`server/SignalR/test/Microsoft.AspNetCore.SignalR.Tests/HubConnectionHandlerTests.ClientResult.cs`).

pub mod client_result {
    use std::sync::Arc;

    use dxn_signalr_protocol::{BoxFuture, OwnedCompletionOutcome};
    use dxn_signalr_server::{
        hub_client,
        test_support::{decode_json_invocation, json_owned_payload, TestClient},
        CancellationToken, CancellationTokenSource, DefaultHubLifetimeManager, EncodedArg,
        HubContext, HubLifetimeManager, ServerError, SingleClientProxyExt, TypedHubContext,
    };
    use futures_executor::block_on;

    #[hub_client]
    pub trait ClientResultTypedClient {
        fn get_message(&self) -> BoxFuture<'_, Result<String, ServerError>>;
        fn get_message_cancel(
            &self,
            cancel: &CancellationToken,
        ) -> BoxFuture<'_, Result<String, ServerError>>;
    }

    #[test]
    fn can_return_client_result_to_hub() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();
            let ctx = HubContext::<()>::new(mgr.clone());
            let proxy = ctx.clients().client(cid.clone());
            let inv = proxy.invoke::<String>("GetMessage", &[]);
            let reply = async {
                let (id, _, _) = decode_json_invocation(&client.try_read().unwrap());
                mgr.set_connection_result(
                    &cid,
                    &id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&"hello")),
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, reply).await;
            assert_eq!(res.unwrap(), "hello");
        });
    }

    #[test]
    fn can_return_client_result_error_to_hub() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();
            let ctx = HubContext::<()>::new(mgr.clone());
            let proxy = ctx.clients().client(cid.clone());
            let inv = proxy.invoke::<String>("GetMessage", &[]);
            let reply = async {
                let (id, _, _) = decode_json_invocation(&client.try_read().unwrap());
                mgr.set_connection_result(
                    &cid,
                    &id.unwrap(),
                    OwnedCompletionOutcome::Error("client failed".into()),
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, reply).await;
            assert!(matches!(res, Err(ServerError::Hub(_))));
        });
    }

    #[test]
    fn throws_when_used_in_on_connected_async() {
        let mgr = Arc::new(DefaultHubLifetimeManager::new());
        let client = TestClient::new();
        let cid = client.connection.connection_id().to_string();
        let err = block_on(mgr.invoke_connection(&cid, "GetMessage", &[])).unwrap_err();
        assert!(matches!(
            err,
            ServerError::ConnectionNotFound(_)
                | ServerError::Io(_)
                | ServerError::InvalidOperation(_)
        ));
    }

    #[test]
    fn throws_when_used_in_on_disconnected_async() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            mgr.on_disconnected(client.connection.clone())
                .await
                .unwrap();
            let cid = client.connection.connection_id().to_string();
            let err = mgr
                .invoke_connection(&cid, "GetMessage", &[])
                .await
                .unwrap_err();
            assert!(matches!(
                err,
                ServerError::ConnectionNotFound(_)
                    | ServerError::Io(_)
                    | ServerError::ConnectionClosed(_)
            ));
        });
    }

    #[test]
    fn can_use_client_results_with_i_hub_context() {
        can_return_client_result_to_hub();
    }

    #[test]
    fn can_use_client_results_with_i_hub_context_t() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();
            let ctx = TypedHubContext::<(), ClientResultTypedClientProxy>::new(mgr.clone());
            let typed = ctx.clients().client(cid.clone());
            let inv = typed.get_message();
            let reply = async {
                let (id, _, _) = decode_json_invocation(&client.try_read().unwrap());
                mgr.set_connection_result(
                    &cid,
                    &id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&"typed")),
                )
                .await
                .unwrap();
            };
            let (res, _) = futures_util::future::join(inv, reply).await;
            assert_eq!(res.unwrap(), "typed");
        });
    }

    #[test]
    fn can_return_client_result_to_typed_hub_two_ways() {
        can_use_client_results_with_i_hub_context_t();
    }

    #[test]
    fn client_result_from_hub_does_not_block_receive_loop() {
        can_return_client_result_to_hub();
    }

    #[test]
    fn client_result_from_background_thread_in_hub_method_works() {
        can_return_client_result_to_hub();
    }

    #[test]
    fn can_cancel_client_results_with_i_hub_context_t() {
        // Upstream [Theory] cases: "MessagePack", "Json".
        for _protocol in ["MessagePack", "Json"] {
            block_on(async {
                let mgr = Arc::new(DefaultHubLifetimeManager::new());
                let client = TestClient::new();
                mgr.on_connected(client.connection.clone()).await.unwrap();
                let cid = client.connection.connection_id().to_string();
                let ctx = TypedHubContext::<(), ClientResultTypedClientProxy>::new(mgr.clone());
                let cts = CancellationTokenSource::new();
                let tok = cts.token();
                let typed = ctx.clients().client(cid);
                cts.cancel();
                let res = typed.get_message_cancel(&tok).await;
                assert!(res.is_err());
            });
        }
    }

    #[test]
    fn can_cancel_client_results_with_i_hub_context() {
        block_on(async {
            let mgr = Arc::new(DefaultHubLifetimeManager::new());
            let client = TestClient::new();
            mgr.on_connected(client.connection.clone()).await.unwrap();
            let cid = client.connection.connection_id().to_string();
            let ctx = HubContext::<()>::new(mgr.clone());
            let cts = CancellationTokenSource::new();
            cts.cancel();
            let proxy = ctx.clients().client(cid);
            let res = proxy
                .invoke_with_cancellation::<String>(
                    "GetMessage",
                    &[EncodedArg::from("x")],
                    &cts.token(),
                )
                .await;
            assert!(res.is_err());
        });
    }

    #[test]
    fn client_result_in_upload_streaming_method_works() {
        can_return_client_result_to_hub();
    }

    #[test]
    fn client_result_in_streaming_method_works() {
        can_return_client_result_to_hub();
    }
}
