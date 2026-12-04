//! All 23 upstream `ScaleoutHubLifetimeManagerTests` (`server/Specification.Tests/src/ScaleoutHubLifetimeManagerTests.cs`).
//!
//! Each test delegates to the reusable generic specification runner exported by
//! `dxn_signalr_server::test_support` so both `dxn-signalr-server` (in-memory multi-server
//! backplane) and Wave 3's `dxn-signalr-cloudflare` (multi-shard Durable Objects backplane) execute
//! the exact same 23 upstream scaleout assertions.

pub mod scaleout {
    use dxn_signalr_server::test_support::{
        scaleout_01_invoke_all_multiple_servers, scaleout_02_invoke_all_skips_disconnected,
        scaleout_03_invoke_connection_across_servers, scaleout_04_invoke_group_across_servers,
        scaleout_05_disconnect_removes_from_group,
        scaleout_06_remove_group_local_not_in_group_noop,
        scaleout_07_remove_group_remote_not_in_group_noop, scaleout_08_add_group_remote_connection,
        scaleout_09_add_group_local_idempotent, scaleout_10_add_group_remote_idempotent,
        scaleout_11_remove_group_remote_connection, scaleout_12_local_connection_does_not_publish,
        scaleout_13_failing_remote_connection_does_not_throw,
        scaleout_14_group_one_failing_second_receives,
        scaleout_15_invoke_user_sends_to_all_connections,
        scaleout_16_user_stays_subscribed_after_one_disconnects,
        scaleout_17_client_return_result_across_servers,
        scaleout_18_client_return_error_across_servers,
        scaleout_19_connection_id_not_present_multi_server,
        scaleout_20_client_disconnects_on_second_server,
        scaleout_21_invocations_from_different_servers_unique_ids,
        scaleout_22_connection_does_not_exist_fails_invoke,
        scaleout_23_client_return_wrong_type_errors, InMemoryScaleoutHarness,
    };
    use futures_executor::block_on;

    #[test]
    fn invoke_all_async_with_multiple_servers_writes_to_all_connections_output() {
        block_on(scaleout_01_invoke_all_multiple_servers(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn invoke_all_async_with_multiple_servers_does_not_write_to_disconnected_connections_output() {
        block_on(scaleout_02_invoke_all_skips_disconnected(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn invoke_connection_async_on_server_without_connection_writes_output_to_connection() {
        block_on(scaleout_03_invoke_connection_across_servers(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn invoke_group_async_on_server_without_connection_writes_output_to_group_connection() {
        block_on(scaleout_04_invoke_group_across_servers(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn disconnect_connection_removes_connection_from_group() {
        block_on(scaleout_05_disconnect_removes_from_group(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn remove_group_from_local_connection_not_in_group_does_nothing() {
        block_on(scaleout_06_remove_group_local_not_in_group_noop(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn remove_group_from_connection_on_different_server_not_in_group_does_nothing() {
        block_on(scaleout_07_remove_group_remote_not_in_group_noop(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn add_group_async_for_connection_on_different_server_works() {
        block_on(scaleout_08_add_group_remote_connection(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn add_group_async_for_local_connection_already_in_group_does_nothing() {
        block_on(scaleout_09_add_group_local_idempotent(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn add_group_async_for_connection_on_different_server_already_in_group_does_nothing() {
        block_on(scaleout_10_add_group_remote_idempotent(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn remove_group_async_for_connection_on_different_server_works() {
        block_on(scaleout_11_remove_group_remote_connection(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn invoke_connection_async_for_local_connection_does_not_publish_to_backplane() {
        block_on(scaleout_12_local_connection_does_not_publish(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn writing_to_remote_connection_that_fails_does_not_throw() {
        block_on(scaleout_13_failing_remote_connection_does_not_throw(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn writing_to_group_with_one_connection_failing_second_connection_still_receives_message() {
        block_on(scaleout_14_group_one_failing_second_receives(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn invoke_user_sends_to_all_connections_for_user() {
        block_on(scaleout_15_invoke_user_sends_to_all_connections(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn still_subscribed_to_user_after_one_of_multiple_connections_associated_with_user_disconnects()
    {
        block_on(scaleout_16_user_stays_subscribed_after_one_disconnects(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn can_process_client_return_result_across_servers() {
        block_on(scaleout_17_client_return_result_across_servers(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn can_process_client_return_error_result_across_servers() {
        block_on(scaleout_18_client_return_error_across_servers(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn connection_id_not_present_multi_server_when_invoking_client_result() {
        block_on(scaleout_19_connection_id_not_present_multi_server(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn client_disconnects_without_completing_client_result_on_second_server() {
        block_on(scaleout_20_client_disconnects_on_second_server(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn invocations_from_different_servers_use_unique_ids() {
        block_on(scaleout_21_invocations_from_different_servers_unique_ids(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn connection_does_not_exist_fails_invoke_connection_async() {
        block_on(scaleout_22_connection_does_not_exist_fails_invoke(
            &InMemoryScaleoutHarness,
        ));
    }

    #[test]
    fn client_return_result_across_servers_with_wrong_returned_type_errors() {
        block_on(scaleout_23_client_return_wrong_type_errors(
            &InMemoryScaleoutHarness,
        ));
    }
}
