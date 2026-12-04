//! All 23/23 upstream `ScaleoutHubLifetimeManagerTests` executed against the multi-shard
//! Cloudflare Durable Objects backplane (`MultiShardCloudflareLifetimeManager` +
//! `SignalRCoordinatorCore` on real in-memory `rusqlite` `MockDoHost` shards), plus a
//! cross-shard hibernation eviction proof!

mod common;

use std::sync::Arc;

use common::MockMultiShardCluster;
use dxn_signalr_cloudflare::{DoState, MultiShardCloudflareLifetimeManager};
use dxn_signalr_protocol::OwnedCompletionOutcome;
use dxn_signalr_server::{
    test_support::{self, decode_json_invocation, json_owned_payload, ScaleoutHarness, TestClient},
    EncodedArg, HubLifetimeManager,
};
use futures_executor::block_on;

/// Adapter bridging `Arc<MultiShardCloudflareLifetimeManager>` to [`HubLifetimeManager`].
pub struct SharedCloudflareShardManager(Arc<MultiShardCloudflareLifetimeManager>);

impl HubLifetimeManager for SharedCloudflareShardManager {
    fn on_connected<'a>(
        &'a self,
        conn: Arc<dxn_signalr_server::HubConnectionContext>,
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.on_connected(conn)
    }

    fn on_disconnected<'a>(
        &'a self,
        conn: Arc<dxn_signalr_server::HubConnectionContext>,
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.on_disconnected(conn)
    }

    fn send_all<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.send_all(method, args)
    }

    fn send_all_except<'a>(
        &'a self,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.send_all_except(method, args, excluded)
    }

    fn send_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.send_connection(conn_id, method, args)
    }

    fn send_connections<'a>(
        &'a self,
        conn_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.send_connections(conn_ids, method, args)
    }

    fn send_group<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.send_group(group, method, args)
    }

    fn send_group_except<'a>(
        &'a self,
        group: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
        excluded: &'a [String],
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.send_group_except(group, method, args, excluded)
    }

    fn send_groups<'a>(
        &'a self,
        groups: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.send_groups(groups, method, args)
    }

    fn send_user<'a>(
        &'a self,
        user_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.send_user(user_id, method, args)
    }

    fn send_users<'a>(
        &'a self,
        user_ids: &'a [String],
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.send_users(user_ids, method, args)
    }

    fn add_to_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.add_to_group(conn_id, group)
    }

    fn remove_from_group<'a>(
        &'a self,
        conn_id: &'a str,
        group: &'a str,
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0.remove_from_group(conn_id, group)
    }

    fn invoke_connection<'a>(
        &'a self,
        conn_id: &'a str,
        method: &'a str,
        args: &'a [EncodedArg],
    ) -> dxn_signalr_protocol::BoxFuture<
        'a,
        Result<dxn_signalr_protocol::OwnedPayload, dxn_signalr_server::ServerError>,
    > {
        self.0.invoke_connection(conn_id, method, args)
    }

    fn set_connection_result<'a>(
        &'a self,
        conn_id: &'a str,
        invocation_id: &'a str,
        outcome: OwnedCompletionOutcome,
    ) -> dxn_signalr_protocol::BoxFuture<'a, Result<(), dxn_signalr_server::ServerError>> {
        self.0
            .set_connection_result(conn_id, invocation_id, outcome)
    }

    fn try_get_return_type(
        &self,
        invocation_id: &str,
    ) -> Option<dxn_signalr_server::ReturnTypeDescriptor> {
        self.0.try_get_return_type(invocation_id)
    }
}

/// Multi-shard Cloudflare Durable Objects [`ScaleoutHarness`] backed by `MockMultiShardCluster`
/// (each shard + `SignalRCoordinatorDO` runs on its own real in-memory `rusqlite` database).
pub struct CloudflareScaleoutHarness;

impl ScaleoutHarness for CloudflareScaleoutHarness {
    type Backplane = Arc<MockMultiShardCluster>;
    type Manager = SharedCloudflareShardManager;

    fn create_backplane(&self) -> Self::Backplane {
        MockMultiShardCluster::new(1_700_000_000_000)
    }

    fn create_manager(&self, backplane: &Self::Backplane) -> Self::Manager {
        SharedCloudflareShardManager(backplane.create_shard())
    }

    fn published_backplane_messages(&self, backplane: &Self::Backplane) -> Option<usize> {
        Some(backplane.published_messages())
    }
}

// ================================================================================================
// All 23/23 Upstream ScaleoutHubLifetimeManagerTests on Cloudflare Multi-Shard DO Backplane
// ================================================================================================

#[test]
fn scaleout_01_invoke_all_async_with_multiple_shards() {
    block_on(test_support::scaleout_01_invoke_all_multiple_servers(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_02_invoke_all_async_skips_disconnected() {
    block_on(test_support::scaleout_02_invoke_all_skips_disconnected(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_03_invoke_connection_across_shards() {
    block_on(test_support::scaleout_03_invoke_connection_across_servers(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_04_invoke_group_across_shards() {
    block_on(test_support::scaleout_04_invoke_group_across_servers(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_05_disconnect_removes_from_group() {
    block_on(test_support::scaleout_05_disconnect_removes_from_group(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_06_remove_group_local_not_in_group_noop() {
    block_on(
        test_support::scaleout_06_remove_group_local_not_in_group_noop(&CloudflareScaleoutHarness),
    );
}

#[test]
fn scaleout_07_remove_group_remote_not_in_group_noop() {
    block_on(
        test_support::scaleout_07_remove_group_remote_not_in_group_noop(&CloudflareScaleoutHarness),
    );
}

#[test]
fn scaleout_08_add_group_remote_connection() {
    block_on(test_support::scaleout_08_add_group_remote_connection(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_09_add_group_local_idempotent() {
    block_on(test_support::scaleout_09_add_group_local_idempotent(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_10_add_group_remote_idempotent() {
    block_on(test_support::scaleout_10_add_group_remote_idempotent(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_11_remove_group_remote_connection() {
    block_on(test_support::scaleout_11_remove_group_remote_connection(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_12_local_connection_does_not_publish_to_backplane() {
    block_on(test_support::scaleout_12_local_connection_does_not_publish(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_13_failing_remote_connection_does_not_throw() {
    block_on(
        test_support::scaleout_13_failing_remote_connection_does_not_throw(
            &CloudflareScaleoutHarness,
        ),
    );
}

#[test]
fn scaleout_14_group_one_failing_second_still_receives() {
    block_on(test_support::scaleout_14_group_one_failing_second_receives(
        &CloudflareScaleoutHarness,
    ));
}

#[test]
fn scaleout_15_invoke_user_sends_to_all_connections() {
    block_on(
        test_support::scaleout_15_invoke_user_sends_to_all_connections(&CloudflareScaleoutHarness),
    );
}

#[test]
fn scaleout_16_user_stays_subscribed_after_one_disconnects() {
    block_on(
        test_support::scaleout_16_user_stays_subscribed_after_one_disconnects(
            &CloudflareScaleoutHarness,
        ),
    );
}

#[test]
fn scaleout_17_client_return_result_across_shards() {
    block_on(
        test_support::scaleout_17_client_return_result_across_servers(&CloudflareScaleoutHarness),
    );
}

#[test]
fn scaleout_18_client_return_error_across_shards() {
    block_on(
        test_support::scaleout_18_client_return_error_across_servers(&CloudflareScaleoutHarness),
    );
}

#[test]
fn scaleout_19_connection_id_not_present_multi_shard() {
    block_on(
        test_support::scaleout_19_connection_id_not_present_multi_server(
            &CloudflareScaleoutHarness,
        ),
    );
}

#[test]
fn scaleout_20_client_disconnects_on_second_shard() {
    block_on(
        test_support::scaleout_20_client_disconnects_on_second_server(&CloudflareScaleoutHarness),
    );
}

#[test]
fn scaleout_21_invocations_from_different_shards_use_unique_ids() {
    block_on(
        test_support::scaleout_21_invocations_from_different_servers_unique_ids(
            &CloudflareScaleoutHarness,
        ),
    );
}

#[test]
fn scaleout_22_connection_does_not_exist_fails_invoke() {
    block_on(
        test_support::scaleout_22_connection_does_not_exist_fails_invoke(
            &CloudflareScaleoutHarness,
        ),
    );
}

#[test]
fn scaleout_23_client_return_result_across_shards_wrong_type_errors() {
    block_on(test_support::scaleout_23_client_return_wrong_type_errors(
        &CloudflareScaleoutHarness,
    ));
}

// ================================================================================================
// Bonus: Full Multi-Shard + Coordinator Hibernation Mid-Flight Verification
// ================================================================================================

#[test]
fn multi_shard_groups_users_and_cross_shard_results_survive_full_cluster_hibernation() {
    block_on(async {
        let cluster = MockMultiShardCluster::new(1_700_000_000_000);
        let s1 = cluster.create_shard();
        let s2 = cluster.create_shard();
        let s1_id = s1.shard_id();
        let s2_id = s2.shard_id();

        let c1 = TestClient::with_id("hib-c1").with_user("alice");
        let c2 = TestClient::with_id("hib-c2").with_user("alice");
        s1.on_connected(c1.connection.clone()).await.unwrap();
        s2.on_connected(c2.connection.clone()).await.unwrap();
        s2.add_to_group("hib-c1", "global-room").await.unwrap();
        s1.add_to_group("hib-c2", "global-room").await.unwrap();

        // SIMULATE HIBERNATION OF ALL SHARDS + SIGNALR COORDINATOR DO!
        drop(s1);
        drop(s2);
        let rebuilt = cluster.simulate_hibernation_all();
        let s1 = rebuilt.get(&s1_id).unwrap().clone();
        let s2 = rebuilt.get(&s2_id).unwrap().clone();

        // Group broadcast across hibernated shards & hibernated coordinator!
        s1.send_group("global-room", "AfterSleep", &[EncodedArg::from("ok")])
            .await
            .unwrap();
        for c in [&c1, &c2] {
            let f = c
                .try_read()
                .expect("member must receive after cluster hibernation");
            let (_, target, args) = decode_json_invocation(&f);
            assert_eq!(target, "AfterSleep");
            assert_eq!(args, vec![serde_json::json!("ok")]);
        }

        // User broadcast across hibernated shards!
        s2.send_user("alice", "UserWake", &[EncodedArg::from(7)])
            .await
            .unwrap();
        for c in [&c1, &c2] {
            let f = c
                .try_read()
                .expect("user must receive after cluster hibernation");
            let (_, target, args) = decode_json_invocation(&f);
            assert_eq!(target, "UserWake");
            assert_eq!(args, vec![serde_json::json!(7)]);
        }

        // Cross-shard InvokeAsync where target shard hibernates BEFORE client replies!
        let ask_args = [EncodedArg::from("q")];
        let invoke_fut = s2.invoke_connection("hib-c1", "Ask", &ask_args);
        let reply_fut = async {
            let frame = c1.try_read().expect("expected cross-shard invocation");
            let (inv_id, _, _) = decode_json_invocation(&frame);
            // Re-instantiate target shard manager from SQLite (simulating target DO hibernation
            // between delivering InvokeConnection and receiving client's Completion!).
            let s1_state = cluster.shard_state(&s1_id).unwrap();
            let fresh_store = dxn_signalr_cloudflare::SqliteHubStore::new(s1_state.sql()).unwrap();
            let fresh_local = Arc::new(dxn_signalr_cloudflare::DoLocalLifetimeManager::new(
                s1_state,
                fresh_store,
            ));
            let fresh_s1 = MultiShardCloudflareLifetimeManager::new(fresh_local, cluster.clone());
            fresh_s1
                .set_connection_result(
                    "hib-c1",
                    &inv_id.unwrap(),
                    OwnedCompletionOutcome::Result(json_owned_payload(&99i32)),
                )
                .await
                .unwrap();
        };
        let (res, _) = futures_util::future::join(invoke_fut, reply_fut).await;
        assert_eq!(res.unwrap().decode::<i32>().unwrap(), 99);
    });
}
