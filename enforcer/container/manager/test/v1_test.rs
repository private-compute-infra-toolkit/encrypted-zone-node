// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use container::{Container, ContainerRunStatus};
use container_manager::sanitize_path_component;
use container_manager_request::{
    GetRunStatusRequest, MountReadOnlyDirectory, MountReadOnlyFile, MountWritableDirectory,
    MountWritableFile, ResetIsolateRequest, ResetType,
};
use container_manager_test_utils::*;
use container_test_utils::{FakeContainer, Status};
use data_scope::error::DataScopeError;
use data_scope::request::{GetIsolateRequest, ValidateBackendDependencyRequest};
use data_scope_proto::enforcer::v1::DataScopeType;
use enforcer_proto::enforcer::v1::IsolateState;
use interceptor::RequestType;
use isolate_info::{IsolateId, IsolateServiceIndex, IsolateServiceInfo};
use manifest_proto::enforcer::v1::IsolateRuntimeConfigs;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use tokio::time::Duration;

const TEST_ENFORCER_WRITE_DIR: &str = "test_enforcer_write_dir";
const TEST_CONTAINER_WRITE_DIR: &str = "/container/test_write_dir";
const TEST_ENFORCER_READ_DIR: &str = "test_enforcer_read_dir";
const TEST_CONTAINER_READ_DIR: &str = "/container/test_read_dir";
const TEST_OPERATOR_ROLE: &str = "test_operator_role";
const TEST_OPERATOR_ROLE_ENV: &str = "EZ_OPERATOR_ROLE=test_operator_role";
const EMPTY_OPERATOR_ROLE_ENV: &str = "EZ_OPERATOR_ROLE=";
const EXPECTED_HELLOWORLD_ISOLATE_NAME_ENV: &str = "EZ_ISOLATE_NAME=ezpkg://helloworld.com";
const EXPECTED_HELLOWORLD_PUBLISHER_ID_ENV: &str = "EZ_PUBLISHER_ID=helloworld_domain";

#[tokio::test]
async fn test_mount_directories() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");
    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let isolate_id = *harness.isolate_junction.connected_isolates.iter().next().unwrap().key();
    ensure_isolate_ready(&mut harness, isolate_ez_bridge_enforcer_side_uds_path, isolate_id)
        .await
        .expect("Isolate should be ready");
    let host_write_dir = format!("{DEV_SHM_PATH}{TEST_ENFORCER_WRITE_DIR}");
    let host_read_dir = format!("{DEV_SHM_PATH}{TEST_ENFORCER_READ_DIR}");
    let _ = std::fs::remove_dir_all(&host_write_dir);
    assert!(harness
        .container_manager_requester
        .mount_writable_directory(MountWritableDirectory {
            isolate_id,
            enforcer_dir_name: TEST_ENFORCER_WRITE_DIR.to_string(),
            container_dir_name: TEST_CONTAINER_WRITE_DIR.to_string(),
        })
        .await
        .is_ok());
    assert!(std::path::Path::new(&host_write_dir).is_dir());
    assert!(harness
        .container_manager_requester
        .mount_read_only_directory(MountReadOnlyDirectory {
            isolate_id,
            enforcer_dir_name: TEST_ENFORCER_READ_DIR.to_string(),
            container_dir_name: TEST_CONTAINER_READ_DIR.to_string(),
        })
        .await
        .is_ok());
    {
        let tracker = FakeContainer::get_tracker();
        let tracked_container = tracker.get(&fake_container_id).expect("Should have isolate");
        assert_eq!(
            tracked_container.value().mounts.get(&host_write_dir).map(String::as_str),
            Some(TEST_CONTAINER_WRITE_DIR)
        );
        assert_eq!(
            tracked_container.value().readonly_mounts.get(&host_read_dir).map(String::as_str),
            Some(TEST_CONTAINER_READ_DIR)
        );
    }
    let unrecognized_id = IsolateId::new(isolate_id.get_binary_services_index());
    assert!(harness
        .container_manager_requester
        .mount_writable_directory(MountWritableDirectory {
            isolate_id: unrecognized_id,
            enforcer_dir_name: TEST_ENFORCER_WRITE_DIR.to_string(),
            container_dir_name: TEST_CONTAINER_WRITE_DIR.to_string(),
        })
        .await
        .is_err());
    assert!(harness
        .container_manager_requester
        .mount_read_only_directory(MountReadOnlyDirectory {
            isolate_id: unrecognized_id,
            enforcer_dir_name: TEST_ENFORCER_READ_DIR.to_string(),
            container_dir_name: TEST_CONTAINER_READ_DIR.to_string(),
        })
        .await
        .is_err());
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
    let _ = std::fs::remove_dir_all(&host_write_dir);
}

#[tokio::test]
async fn test_get_run_status_and_restart_count() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");
    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let isolate_id = *harness.isolate_junction.connected_isolates.iter().next().unwrap().key();
    ensure_isolate_ready(&mut harness, isolate_ez_bridge_enforcer_side_uds_path, isolate_id)
        .await
        .expect("Isolate should be ready");
    let expected_mem = FakeContainer { fake_container_id }
        .get_memory_stats()
        .expect("get_memory_stats should succeed")
        .expect("FakeContainer should report memory stats");
    let initial_status = harness
        .container_manager_requester
        .get_run_status(GetRunStatusRequest { isolate_id })
        .await
        .expect("get_run_status should succeed for running isolate");
    assert_eq!(initial_status.status, ContainerRunStatus::Running);
    assert_eq!(initial_status.rss_bytes, Some(expected_mem.rss_bytes));
    assert_eq!(initial_status.peak_rss_bytes, expected_mem.peak_rss_bytes);
    assert_eq!(initial_status.virt_bytes, Some(expected_mem.virt_bytes));
    assert_eq!(initial_status.shared_bytes, Some(expected_mem.shared_bytes));
    assert_eq!(initial_status.data_bytes, Some(expected_mem.data_bytes));
    assert_eq!(initial_status.restart_count, 0);
    assert!(harness
        .container_manager_requester
        .reset_container(ResetIsolateRequest { isolate_id, reset_type: ResetType::Full })
        .await
        .is_ok());
    assert!(harness
        .container_manager_requester
        .get_run_status(GetRunStatusRequest { isolate_id })
        .await
        .is_err());
    let replacement_uds = {
        let tracker = FakeContainer::get_tracker();
        let entry = tracker
            .iter()
            .find(|c| *c.key() != fake_container_id && c.value().status == Status::Started)
            .expect("Replacement container should start");
        entry.value().isolate_ez_bridge_enforcer_side_uds_path.clone().unwrap()
    };
    let _client =
        notify_isolate_ready(replacement_uds).await.expect("Replacement isolate should be ready");
    let replacement_isolate_id = *harness
        .isolate_junction
        .connected_isolates
        .iter()
        .find(|entry| *entry.key() != isolate_id)
        .expect("Replacement isolate should connect to junction")
        .key();
    let restarted_status = harness
        .container_manager_requester
        .get_run_status(GetRunStatusRequest { isolate_id: replacement_isolate_id })
        .await
        .expect("get_run_status should succeed after reset");
    assert_eq!(restarted_status.status, ContainerRunStatus::Running);
    assert_eq!(restarted_status.restart_count, 1);
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Original container should stop");
}

// This test checks that:
// 1. A container is started up correctly.
// 2. The Isolate is added to the Junction.
// 3. Manifest-defined data scopes are correctly validated.
// 4. The Isolate can interact with the IsolateEZ Service.
// 5. The ContainerManager correctly tracks the state of the Isolate.
#[tokio::test]
async fn test_start_one_isolate() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ TEST_OPERATOR_ROLE.to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();

    // Assert that Isolate is added in junction
    assert_eq!(harness.isolate_junction.connected_isolates.len(), 1);
    let isolate_id = *harness.isolate_junction.connected_isolates.iter().next().unwrap().key();

    let mut client =
        ensure_isolate_ready(&mut harness, isolate_ez_bridge_enforcer_side_uds_path, isolate_id)
            .await
            .expect("Isolate should be ready");

    let binary_services_index = get_binary_service_index(
        &mut harness,
        HELLOWORLD_DOMAIN.to_string(),
        GREETER_SERVICE.to_string(),
    )
    .await
    .expect("Should get valid binary index");
    assert_eq!(binary_services_index, isolate_id.get_binary_services_index());

    check_valid_manifest_scopes(
        &mut harness,
        binary_services_index,
        DataScopeType::Public,
        DataScopeType::Public,
    )
    .await
    .expect("Valid manifest scope validation should pass");

    check_invalid_manifest_scopes(
        &mut harness,
        binary_services_index,
        DataScopeType::UserPrivate,
        DataScopeType::UserPrivate,
    )
    .await
    .expect("Invalid manifest scope validation should pass");

    // Ensure that the scope is correctly parsed.
    let get_isolate_resp = harness
        .data_scope_requester
        .get_isolate(GetIsolateRequest {
            binary_services_index,
            data_scope_type: DataScopeType::Public,
        })
        .await
        .expect("Should be valid Get Response");
    assert_eq!(get_isolate_resp.isolate_id, isolate_id);

    // Ensure that a request for a stricter scope fails.
    let get_isolate_err = harness
        .data_scope_requester
        .get_isolate(GetIsolateRequest {
            binary_services_index,
            data_scope_type: DataScopeType::UserPrivate,
        })
        .await
        .expect_err("Should fail to fetch user scope isolate");
    assert!(matches!(get_isolate_err, DataScopeError::NoMatchingIsolates));

    // Verify Isolate can interact with IsolateEZ Service
    let invoke_ez_request = create_random_request(&IsolateServiceInfo {
        operator_domain: HELLOWORLD_DOMAIN.to_string(),
        service_name: GREETER_SERVICE.to_string(),
        ..Default::default()
    });
    let expected_response = create_echo_invoke_ez_response(invoke_ez_request.clone());
    let response =
        invoke_ez(&mut client, invoke_ez_request).await.expect("should be able to invoke ez");
    assert_eq!(response, expected_response);

    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

// This test verifies the file mounting capabilities of the ContainerManager. It checks that:
// 1. An Isolate is started correctly.
// 2. A writable file can be successfully mounted into the Isolate's container.
// 3. The mounted writable file appears with the correct paths on both the enforcer and container side.
// 4. A read-only file can be successfully mounted.
// 5. The mounted read-only file also has the correct paths.
#[tokio::test]
async fn test_mount_files() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();

    // Assert that Isolate is added in junction
    assert_eq!(harness.isolate_junction.connected_isolates.len(), 1);
    let isolate_id = *harness.isolate_junction.connected_isolates.iter().next().unwrap().key();

    ensure_isolate_ready(&mut harness, isolate_ez_bridge_enforcer_side_uds_path, isolate_id)
        .await
        .expect("Isolate should be ready");

    assert!(harness
        .container_manager_requester
        .mount_writable_file(MountWritableFile {
            isolate_id,
            region_size: 128,
            enforcer_file_name: TEST_ENFORCER_WRITE_FILE.to_string(),
            container_file_name: TEST_CONTAINER_WRITE_FILE.to_string(),
        })
        .await
        .is_ok());

    // Assert that writable file was mounted
    let tracker = FakeContainer::get_tracker();
    assert_eq!(tracker.len(), 1);
    let tracked_container = tracker.get(&fake_container_id).expect("Should have isolate");
    let write_mounts_map = &tracked_container.value().mounts;
    assert_eq!(write_mounts_map.len(), 1);
    let write_mount_entry = write_mounts_map.iter().next().expect("Should have one entry");
    assert_eq!(*write_mount_entry.0, format!("{}{}", DEV_SHM_PATH, TEST_ENFORCER_WRITE_FILE));
    assert_eq!(write_mount_entry.1, TEST_CONTAINER_WRITE_FILE);
    drop(tracked_container);

    // Check that the file was created on the enforcer side.
    assert!(std::path::Path::new(&format!("{}{}", DEV_SHM_PATH, TEST_ENFORCER_WRITE_FILE)).exists());

    assert!(harness
        .container_manager_requester
        .mount_read_only_file(MountReadOnlyFile {
            isolate_id,
            enforcer_file_name: TEST_ENFORCER_READ_FILE.to_string(),
            container_file_name: TEST_CONTAINER_READ_FILE.to_string(),
        })
        .await
        .is_ok());

    // Assert that readable file was mounted
    let tracker = FakeContainer::get_tracker();
    assert_eq!(tracker.len(), 1);
    let tracked_container = tracker.get(&fake_container_id).expect("Should have isolate");
    let read_mounts_map = &tracked_container.value().readonly_mounts;
    assert_eq!(read_mounts_map.len(), 1);
    let read_mount_entry = read_mounts_map.iter().next().expect("Should have one entry");
    assert_eq!(*read_mount_entry.0, format!("{}{}", DEV_SHM_PATH, TEST_ENFORCER_READ_FILE));
    assert_eq!(read_mount_entry.1, TEST_CONTAINER_READ_FILE);
    drop(tracked_container);

    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

// This test verifies the Isolate reset functionality. It checks that:
// 1. Multiple Isolates are started correctly from a manifest.
// 2. Isolates can be made ready and are correctly tracked.
// 3. Shared memory can be created and shared between Isolates.
// 4. Manifest-defined data scopes are correctly validated for an Isolate.
// 5. A specific Isolate can be identified and requested for reset.
// 6. After a reset, the old Isolate's container is stopped.
// 7. A new Isolate is started to replace the reset one, and is connected to the junction.
// 8. State related to the old Isolate (e.g., in SharedMemManager) is cleaned up.
#[tokio::test]
async fn test_isolate_reset() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_MULTIPLE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec = start_and_ready_containers_in_dependency_order(vec![
        SUMMATION_BINARY,
        PRECOMPUTED_BACKEND_BINARY,
    ])
    .await
    .expect("Containers should start and be readied");
    assert_eq!(isolate_and_uds_vec.len(), 2);
    let fake_container_ids: Vec<u64> = isolate_and_uds_vec.iter().map(|(id, _)| *id).collect();

    // Assert that Isolate is added in junction
    assert_eq!(harness.isolate_junction.connected_isolates.len(), 2);

    let mut isolate_ids: Vec<IsolateId> = vec![];
    harness
        .isolate_junction
        .connected_isolates
        .iter()
        .for_each(|entry| isolate_ids.push(*entry.key()));
    assert_eq!(isolate_ids.len(), 2);

    let mem_share_response = harness
        .shared_memory_manager
        .create_shared_mem_file(isolate_ids[0], 128, DataScopeType::Public)
        .await
        .expect("Should create shared mem file");

    harness
        .shared_memory_manager
        .share_file(isolate_ids[0], isolate_ids[1], mem_share_response.shared_memory_handle.clone())
        .await
        .expect("File share should succeed");

    // Get Binary Service Index
    let binary_services_index = get_binary_service_index(
        &mut harness,
        PLAYGROUND_EXAMPLE_DOMAIN.to_string(),
        PRECOMPUTED_BACKEND_SERVICE.to_string(),
    )
    .await
    .expect("Should get Binary Service Index");

    check_valid_manifest_scopes(
        &mut harness,
        binary_services_index,
        DataScopeType::UserPrivate,
        DataScopeType::UserPrivate,
    )
    .await
    .expect("Valid manifest scope validation should pass");

    check_invalid_manifest_scopes(
        &mut harness,
        binary_services_index,
        DataScopeType::MultiUserPrivate,
        DataScopeType::MultiUserPrivate,
    )
    .await
    .expect("Invalid manifest scope validation should pass");

    // Get Isolate to remove
    let get_isolate_response = harness
        .data_scope_requester
        .get_isolate(GetIsolateRequest {
            binary_services_index,
            data_scope_type: DataScopeType::Public,
        })
        .await
        .expect("Isolate Get should be Successful");

    assert!(harness
        .container_manager_requester
        .reset_container(ResetIsolateRequest {
            isolate_id: get_isolate_response.isolate_id,
            reset_type: ResetType::Full,
        })
        .await
        .is_ok());

    // Isolate is already removed, so shared memory manager should fail
    harness
        .shared_memory_manager
        .share_file(isolate_ids[0], isolate_ids[1], mem_share_response.shared_memory_handle)
        .await
        .expect_err("Shared Memory Manager Map should be empty by now");
    harness
        .isolate_state_manager
        .update_state(get_isolate_response.isolate_id, IsolateState::Ready)
        .await
        .expect_err("Isolate should be unrecognized");

    let mut old_container_stopped = false;
    let containers: Vec<_> = FakeContainer::get_tracker()
        .iter()
        .map(|entry| (*entry.key(), entry.value().clone()))
        .collect();
    for (container_key, tracked_container) in containers {
        let binary_filename =
            tracked_container.binary_filename.to_owned().expect("Should have binary filename");
        if tracked_container.status == Status::Started
            && binary_filename.eq(PRECOMPUTED_BACKEND_BINARY)
        {
            // If this assert fails, the test will timeout because the read end of the ready pipe will never be opened.
            assert!(
                !fake_container_ids.contains(&container_key),
                "This should be the new isolate not in fake_container_ids"
            );
            let isolate_ez_bridge_enforcer_side_uds_path =
                tracked_container.isolate_ez_bridge_enforcer_side_uds_path.to_owned().unwrap();

            // Find the newly added Isolate and mark the Isolate ready.
            // Also consume the read end of the ready pipe for the new Isolate.
            let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
                .await
                .expect("Isolate should be ready");
        }

        // The old container for the precomputed backend should have stopped
        if fake_container_ids.contains(&container_key)
            && binary_filename.eq(PRECOMPUTED_BACKEND_BINARY)
        {
            assert_eq!(tracked_container.status, Status::Stopped);
            old_container_stopped = true;
        }
    }

    // Total container count should now be 3
    assert_eq!(harness.isolate_junction.connected_isolates.len(), 3);
    assert!(old_container_stopped, "The old container was not stopped.");

    harness.stop().await;
    // The original containers should be stopped. The new one is stopped by harness.stop().
    for fake_container_id in fake_container_ids {
        ensure_isolate_stopped(fake_container_id).await.expect("Isolate should stop");
    }
}

// This test verifies the Isolate config override functionality. It checks that:
// 1. A single container is started correctly with config configs.
// 2. Isolates can be made ready and are correctly tracked.
// 3. The created container contains the overridden configuration.
#[tokio::test]
async fn test_start_one_isolate_with_override() {
    let etc_hosts = "172.28.58.209	csd.c.googlers.com csd";
    let configs = IsolateRuntimeConfigs {
        configs: vec![manifest_proto::enforcer::v1::IsolateRuntimeConfig {
            publisher_id: HELLOWORLD_DOMAIN.to_string(),
            binary_filename: HELLOWORLD_BINARY.to_string(),
            command_line_arguments: vec!["--new_arg".to_string()],
            environment_variables: vec!["NEW_ENV=1".to_string()],
            etc_hosts: etc_hosts.to_string(),
            isolate_name: "".to_string(),
        }],
    };
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &configs,
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    {
        // We must put the check inside a scope to delete those after use.
        // Otherwise, harness.stop will hang forever.
        let tracker = FakeContainer::get_tracker();
        let tracked_container = tracker.iter().next().unwrap();
        assert_eq!(tracked_container.value().command_line_arguments, vec!["--new_arg".to_string()]);
        assert_eq!(
            tracked_container.value().env,
            vec![
                "NEW_ENV=1".to_string(),
                "EZ_MAX_DECODING_MESSAGE_SIZE=4194304".to_string(),
                "EZ_SHM_NUM_SLOTS=10".to_string(),
                "EZ_SHM_SLOT_SIZE=64".to_string(),
                "EZ_SHM_PAYLOAD_THRESHOLD=104857600".to_string(),
                "EZ_BACKEND_DEPENDENCIES=ez_backend_dependencies:[{operator_domain:\"helloworld_domain\",service_name:\"Greeter\",method_name:\"SayHello\"}]".to_string(),
                EMPTY_OPERATOR_ROLE_ENV.to_string(),
                EXPECTED_HELLOWORLD_ISOLATE_NAME_ENV.to_string(),
                EXPECTED_HELLOWORLD_PUBLISHER_ID_ENV.to_string(),
            ]
        );
        let etc_hosts_mount = tracked_container
            .value()
            .boot_mounts
            .iter()
            .find(|m| m.destination == std::path::Path::new("/etc/hosts"))
            .expect("should have /etc/hosts mount");

        let contents = std::fs::read(etc_hosts_mount.source.clone()).unwrap();
        assert_eq!(contents, etc_hosts.as_bytes().to_vec());
    }

    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

// This test verifies that Ratified Isolates are correctly identified. It checks that:
// 1. An Isolate is started from a manifest specifying it as ratified.
// 2. The resulting IsolateId correctly reports that it is for a Ratified Isolate.
// 3. The BinaryServicesIndex associated with the Isolate's binary also correctly
//    reports that it is for a ratified binary.
// 4. Manifest-defined data scopes are correctly validated.
#[tokio::test]
async fn test_ratified_isolate() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_RATIFIED_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();

    // Assert that Isolate is added in junction
    assert_eq!(harness.isolate_junction.connected_isolates.len(), 1);
    let isolate_id = *harness.isolate_junction.connected_isolates.iter().next().unwrap().key();

    let mut client =
        ensure_isolate_ready(&mut harness, isolate_ez_bridge_enforcer_side_uds_path, isolate_id)
            .await
            .expect("Isolate should be ready");

    let binary_services_index = get_binary_service_index(
        &mut harness,
        RATIFIED_ISOLATE_DOMAIN.to_string(),
        GREETER_SERVICE.to_string(),
    )
    .await
    .expect("Should get valid binary index");

    assert!(isolate_id.is_ratified_isolate());
    assert!(binary_services_index.is_ratified_binary());
    assert_eq!(binary_services_index, isolate_id.get_binary_services_index());

    check_valid_manifest_scopes(
        &mut harness,
        binary_services_index,
        DataScopeType::Public,
        DataScopeType::Public,
    )
    .await
    .expect("Valid manifest scope validation should pass");

    check_invalid_manifest_scopes(
        &mut harness,
        binary_services_index,
        DataScopeType::UserPrivate,
        DataScopeType::UserPrivate,
    )
    .await
    .expect("Invalid manifest scope validation should pass");

    // Ensure that the scope is correctly parsed.
    let get_isolate_resp = harness
        .data_scope_requester
        .get_isolate(GetIsolateRequest {
            binary_services_index,
            data_scope_type: DataScopeType::Public,
        })
        .await
        .expect("Should be valid Get Response");
    assert_eq!(get_isolate_resp.isolate_id, isolate_id);

    // Ensure that a request for a stricter scope fails.
    let get_isolate_err = harness
        .data_scope_requester
        .get_isolate(GetIsolateRequest {
            binary_services_index,
            data_scope_type: DataScopeType::UserPrivate,
        })
        .await
        .expect_err("Should fail to fetch user scope isolate");
    assert!(matches!(get_isolate_err, DataScopeError::NoMatchingIsolates));

    // Verify Isolate can interact with IsolateEZ Service
    let invoke_ez_request = create_random_request(&IsolateServiceInfo {
        operator_domain: RATIFIED_ISOLATE_DOMAIN.to_string(),
        service_name: GREETER_SERVICE.to_string(),
        ..Default::default()
    });
    let expected_response = create_echo_invoke_ez_response(invoke_ez_request.clone());
    let response =
        invoke_ez(&mut client, invoke_ez_request).await.expect("should be able to invoke ez");
    assert_eq!(response, expected_response);

    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_ratified_isolate_wrong_domain_manifest() {
    let _ = TestHarness::new(
        JSON_MANIFEST_PATH_WRONG_DOMAIN,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect_err("TestHarness::new should fail");
}

// This test verifies that backend dependencies declared in the manifest are correctly processed and enforced. It checks that:
// 1. Multiple Isolates, including one with a backend dependency, are started correctly.
// 2. The `ManifestValidator` is correctly populated with the dependency information from the manifest.
// 3. A call to `validate_backend_dependency` succeeds for a dependency that is explicitly allowed in the manifest.
// 4. A call to `validate_backend_dependency` fails for a dependency that is not listed in the manifest.
#[tokio::test]
async fn test_backend_dependencies() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_MULTIPLE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    // Wait for containers to start
    let isolate_and_uds_vec = start_and_ready_containers_in_dependency_order(vec![
        SUMMATION_BINARY,
        PRECOMPUTED_BACKEND_BINARY,
    ])
    .await
    .expect("Containers should start and be readied");
    assert_eq!(isolate_and_uds_vec.len(), 2);
    let fake_container_ids: Vec<u64> = isolate_and_uds_vec.iter().map(|(id, _)| *id).collect();

    // Get the BinaryServicesIndex for the binary that has a dependency.
    let summation_binary_index = get_binary_service_index(
        &mut harness,
        PLAYGROUND_EXAMPLE_DOMAIN.to_string(),
        SUMMATION_SERVICE.to_string(),
    )
    .await
    .expect("Should get valid binary index for summation service");

    // Get the BinaryServicesIndex for the dependency binary.
    let dependency_binary_index = get_binary_service_index(
        &mut harness,
        PLAYGROUND_EXAMPLE_DOMAIN.to_string(),
        PRECOMPUTED_BACKEND_SERVICE.to_string(),
    )
    .await
    .expect("Should get valid binary index for backend service");

    // Get the IsolateServiceIndex for the dependency service.
    let backend_service_index = harness
        .isolate_service_mapper
        .get_service_index(&IsolateServiceInfo {
            operator_domain: PLAYGROUND_EXAMPLE_DOMAIN.to_string(),
            service_name: PRECOMPUTED_BACKEND_SERVICE.to_string(),
            ..Default::default()
        })
        .await
        .expect("Should get isolate index for backend service");
    assert_eq!(
        backend_service_index
            .get_binary_services_index()
            .expect("Should have a valid binary services index for backend service"),
        dependency_binary_index
    );

    // Validate that the dependency is allowed.
    harness
        .manifest_validator
        .validate_backend_dependency(ValidateBackendDependencyRequest {
            binary_services_index: summation_binary_index,
            destination_isolate_service: backend_service_index,
        })
        .await
        .expect("Valid backend dependency should be allowed");

    // Validate that a non-existent dependency is not allowed.
    let unknown_service_index = IsolateServiceIndex::new(None, "domain.unknown", false)
        .expect("Valid isolate service index");

    let result = harness
        .manifest_validator
        .validate_backend_dependency(ValidateBackendDependencyRequest {
            binary_services_index: summation_binary_index,
            destination_isolate_service: unknown_service_index,
        })
        .await;
    assert!(matches!(result, Err(DataScopeError::BackendDependencyNotAllowed)));

    harness.stop().await;
    for fake_container_id in fake_container_ids {
        ensure_isolate_stopped(fake_container_id).await.expect("Isolate should stop");
    }
}

#[tokio::test]
async fn test_interceptor() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_INTERCEPTOR,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec = start_and_ready_containers_in_dependency_order(vec![
        SUMMATION_BINARY,
        PRECOMPUTED_BACKEND_BINARY,
    ])
    .await
    .expect("Containers should start and be readied");
    assert_eq!(isolate_and_uds_vec.len(), 2);

    let mut call_request = create_call_request_for_interceptor();
    harness.interceptor.replace_with_interceptor(&mut call_request, RequestType::Unary).await;
    assert_eq!(call_request.operator_domain, RATIFIED_ISOLATE_DOMAIN);
    assert_eq!(call_request.service_name, "PrecomputedBackend");
    assert_eq!(call_request.method_name, "Fetch");

    let mut call_request = create_call_request_for_interceptor();
    harness.interceptor.replace_with_interceptor(&mut call_request, RequestType::Streaming).await;
    assert_eq!(call_request.operator_domain, RATIFIED_ISOLATE_DOMAIN);
    assert_eq!(call_request.service_name, "PrecomputedBackend");
    assert_eq!(call_request.method_name, "StreamingFetch");

    harness.stop().await;
}

#[tokio::test]
async fn test_otel_endpoint_http() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_OTEL,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ Some(LOCALHOST_OTLP_ENDPOINT.to_string()),
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");

    let fake_container_id = isolate_and_uds_vec[0].0;
    let (container_boot_mounts, isolate_ez_bridge_enforcer_side_uds_path) = {
        let tracker = FakeContainer::get_tracker();
        let container_data = tracker.get(&fake_container_id).unwrap();
        (
            container_data.boot_mounts.clone(),
            container_data.isolate_ez_bridge_enforcer_side_uds_path.clone().unwrap(),
        )
    };

    let _ = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path).await;
    assert!(!container_boot_mounts
        .iter()
        .any(|m| m.destination.to_string_lossy() == "/otlp_safe_metrics.sock"));

    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_otel_endpoint_unix() {
    test_otel_endpoint_unix_variant("unix:").await;
}

#[tokio::test]
async fn test_otel_endpoint_unix_slash_slash() {
    test_otel_endpoint_unix_variant("unix://").await;
}

async fn test_otel_endpoint_unix_variant(endpoint_val: &str) {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_OTEL,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ Some(endpoint_val.to_string()),
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");

    let fake_container_id = isolate_and_uds_vec[0].0;
    let (container_boot_mounts, isolate_ez_bridge_enforcer_side_uds_path) = {
        let tracker = FakeContainer::get_tracker();
        let container_data = tracker.get(&fake_container_id).unwrap();
        (
            container_data.boot_mounts.clone(),
            container_data.isolate_ez_bridge_enforcer_side_uds_path.clone().unwrap(),
        )
    };

    let _ = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path).await;

    // Now it always sets it if Some

    assert!(!container_boot_mounts
        .iter()
        .any(|m| m.destination.to_string_lossy() == "/otlp_safe_metrics.sock"));

    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_otel_metrics_enrichment_isolate_name() {
    let (endpoint_url, mut rx, server_handle) = start_mock_otel_server().await;

    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_OTEL,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ Some(endpoint_url),
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    let fake_container_id = isolate_and_uds_vec[0].0;
    let tracker = FakeContainer::get_tracker();
    let container_data = tracker.get(&fake_container_id).unwrap();

    let mut client = setup_isolate_metrics_client(&container_data).await;
    let request = create_test_export_metrics_request("test_metric");

    let response = client.export(request).await;
    assert!(response.is_ok(), "Metrics export failed: {:?}", response.err());

    let received = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("Timeout waiting for metric")
        .expect("Channel closed");

    let resource_attrs = &received.resource_metrics[0]
        .resource
        .as_ref()
        .expect("Resource should be present")
        .attributes;
    let find_resource_attr = |key: &str| {
        resource_attrs
            .iter()
            .find(|attr| attr.key == key)
            .and_then(|attr| attr.value.as_ref())
            .and_then(|v| match &v.value {
                Some(Value::StringValue(s)) => Some(s.as_str()),
                _ => None,
            })
    };

    let scope_attrs = &received.resource_metrics[0].scope_metrics[0]
        .scope
        .as_ref()
        .expect("Scope should be present")
        .attributes;

    assert_eq!(find_resource_attr("ez_isolate_name"), Some("ezpkg://helloworld.com"));
    assert_eq!(find_resource_attr("ez_publisher_id"), Some("helloworld_domain"));
    assert_eq!(find_resource_attr("ez_component_name"), Some("isolate"));
    assert_eq!(find_resource_attr("ez_isolate_type"), Some("opaque"));
    assert!(scope_attrs.is_empty());

    server_handle.abort();
    drop(container_data);
    drop(tracker);
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_backend_dependencies_env_var() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ TEST_OPERATOR_ROLE.to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    let tracker = FakeContainer::get_tracker();
    let tracked_container = tracker.get(&fake_container_id).unwrap();

    // Verify that the EZ_BACKEND_DEPENDENCIES environment variable is set and matches the textproto
    let expected_env = "EZ_BACKEND_DEPENDENCIES=ez_backend_dependencies:[{operator_domain:\"helloworld_domain\",service_name:\"Greeter\",method_name:\"SayHello\"}]";
    assert!(
        tracked_container.env.iter().any(|e| e == expected_env),
        "EZ_BACKEND_DEPENDENCIES env var not found or incorrect. Actual env: {:?}",
        tracked_container.env
    );
    assert!(
        tracked_container.env.iter().any(|e| e == TEST_OPERATOR_ROLE_ENV),
        "EZ_OPERATOR_ROLE env var not found or incorrect. Actual env: {:?}",
        tracked_container.env
    );
    assert!(
        !tracked_container.env.iter().any(|e| e.starts_with("EZ_USE_MANIFEST_V2=")),
        "v1 container should not set EZ_USE_MANIFEST_V2. Actual env: {:?}",
        tracked_container.env
    );

    drop(tracked_container);
    drop(tracker);
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_multiple_isolates_backend_dependencies_env_vars() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_MULTIPLE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec = start_and_ready_containers_in_dependency_order(vec![
        SUMMATION_BINARY,
        PRECOMPUTED_BACKEND_BINARY,
    ])
    .await
    .expect("Containers should start and be readied");
    assert_eq!(isolate_and_uds_vec.len(), 2);

    let tracker = FakeContainer::get_tracker();

    // Find the summation container env vars (clone and drop lock)
    let summation_env = {
        let summation_container = tracker
            .iter()
            .find(|c| c.value().binary_filename.as_deref() == Some(SUMMATION_BINARY))
            .expect("Summation container not found");
        summation_container.value().env.clone()
    };

    // Verify summation has the 2 dependencies
    let expected_summation_env = "EZ_BACKEND_DEPENDENCIES=ez_backend_dependencies:[{operator_domain:\"playground_example\",service_name:\"PrecomputedBackend\",method_name:\"FetchTable\"},{operator_domain:\"playground_example\",service_name:\"PrecomputedBackend\",method_name:\"StreamingFetchTable\"}]";
    assert!(
        summation_env.iter().any(|e| e == expected_summation_env),
        "EZ_BACKEND_DEPENDENCIES env var not found or incorrect for summation. Actual env: {:?}",
        summation_env
    );

    // Find the precomputed backend container env vars (clone and drop lock)
    let backend_env = {
        let backend_container = tracker
            .iter()
            .find(|c| c.value().binary_filename.as_deref() == Some(PRECOMPUTED_BACKEND_BINARY))
            .expect("Backend container not found");
        backend_container.value().env.clone()
    };

    // Verify backend does NOT have EZ_BACKEND_DEPENDENCIES
    assert!(
        !backend_env.iter().any(|e| e.starts_with("EZ_BACKEND_DEPENDENCIES")),
        "Precomputed backend container should not have EZ_BACKEND_DEPENDENCIES env var. Actual env: {:?}",
        backend_env
    );

    drop(tracker);

    harness.stop().await;
    for (fake_container_id, _) in isolate_and_uds_vec {
        ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
    }
}

#[tokio::test]
async fn test_process_binary_manifest_matches_isolate_name() {
    let configs = IsolateRuntimeConfigs {
        configs: vec![
            manifest_proto::enforcer::v1::IsolateRuntimeConfig {
                publisher_id: HELLOWORLD_DOMAIN.to_string(),
                binary_filename: HELLOWORLD_BINARY.to_string(),
                isolate_name: "ezpkg://helloworld.com/internal".to_string(),
                command_line_arguments: vec!["--wrong_arg".to_string()],
                environment_variables: vec![],
                etc_hosts: "".to_string(),
            },
            manifest_proto::enforcer::v1::IsolateRuntimeConfig {
                publisher_id: HELLOWORLD_DOMAIN.to_string(),
                binary_filename: HELLOWORLD_BINARY.to_string(),
                isolate_name: "ezpkg://helloworld.com".to_string(),
                command_line_arguments: vec!["--correct_arg".to_string()],
                environment_variables: vec![],
                etc_hosts: "".to_string(),
            },
        ],
    };

    // In JSON_MANIFEST_PATH_ONE_ISOLATE, the isolate_name is "ezpkg://helloworld"
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &configs,
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    {
        let tracker = FakeContainer::get_tracker();
        let tracked_container = tracker.iter().next().unwrap();
        // It should match the second config because the isolate_name matches
        assert_eq!(
            tracked_container.value().command_line_arguments,
            vec!["--correct_arg".to_string()]
        );
    }

    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_ratified_isolate_operator_role_env_var() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_RATIFIED_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ TEST_OPERATOR_ROLE.to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    let tracker = FakeContainer::get_tracker();
    let tracked_container = tracker.get(&fake_container_id).unwrap();

    // Verify that the EZ_OPERATOR_ROLE environment variable is set
    assert!(
        tracked_container.env.iter().any(|e| e == TEST_OPERATOR_ROLE_ENV),
        "EZ_OPERATOR_ROLE env var not found or incorrect. Actual env: {:?}",
        tracked_container.env
    );

    drop(tracked_container);
    drop(tracker);
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_ratified_isolate_missing_operator_role() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_RATIFIED_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    let tracker = FakeContainer::get_tracker();
    let tracked_container = tracker.get(&fake_container_id).unwrap();

    assert!(
        tracked_container.env.iter().any(|e| e == EMPTY_OPERATOR_ROLE_ENV),
        "EZ_OPERATOR_ROLE env var not found or incorrect. Actual env: {:?}",
        tracked_container.env
    );

    drop(tracked_container);
    drop(tracker);
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_non_ratified_isolate_missing_operator_role() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    let tracker = FakeContainer::get_tracker();
    let tracked_container = tracker.get(&fake_container_id).unwrap();

    assert!(
        tracked_container.env.iter().any(|e| e == EMPTY_OPERATOR_ROLE_ENV),
        "EZ_OPERATOR_ROLE env var not found or incorrect. Actual env: {:?}",
        tracked_container.env
    );

    drop(tracked_container);
    drop(tracker);
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[test]
fn test_sanitize_path_component() {
    assert_eq!(sanitize_path_component("normal_name"), "normal_name");
    assert_eq!(sanitize_path_component("path/with/slashes"), "path_with_slashes");
    assert_eq!(sanitize_path_component("path\\with\\backslashes"), "path_with_backslashes");
    assert_eq!(sanitize_path_component("traversal/../../etc"), "traversal_.._.._etc");
    assert_eq!(sanitize_path_component("name:with:colons"), "name_with_colons");
    assert_eq!(sanitize_path_component("wildcard*and?query"), "wildcard_and_query");
    assert_eq!(sanitize_path_component("null\0byte"), "null_byte");
}

#[tokio::test]
async fn test_non_existent_otel_traces_uds() {
    let non_existent_socket = "unix:///non/existent/path/otel.socket";
    let mut harness = TestHarness::new_with_otel_traces(
        JSON_MANIFEST_PATH_RATIFIED_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* otel_traces_endpoint= */ Some(non_existent_socket.to_string()),
        /* operator_role= */ "operator".to_string(),
    )
    .await
    .expect("Should succeed even if otel traces UDS socket does not exist");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    let tracker = FakeContainer::get_tracker();
    let tracked_container = tracker.get(&fake_container_id).unwrap();

    let traces_mount = tracked_container.value().boot_mounts.iter().find(|m| {
        m.destination == std::path::Path::new("/enforcer-isolate-shared/traces-otlp.sock")
    });

    assert!(traces_mount.is_some(), "Traces socket mount option should be present");
    assert!(traces_mount.unwrap().optional, "Traces socket mount should be optional");

    drop(tracked_container);
    drop(tracker);
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_v1_get_setup_isolate_client() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_SETUP_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let setup_containers =
        check_container_started(vec![SETUP_BINARY]).await.expect("Setup container should start");
    assert_eq!(setup_containers.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) = setup_containers[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Setup isolate should be ready");

    let expected_binary_index = get_binary_service_index(
        &mut harness,
        SETUP_ISOLATE_DOMAIN.to_string(),
        SETUP_SERVICE.to_string(),
    )
    .await
    .expect("SetupService should have a valid binary index");

    let client = harness
        .container_manager_requester
        .get_setup_isolate_client()
        .await
        .expect("get_setup_isolate_client should succeed")
        .expect("SetupIsolateClient should be present for setup_isolate under EZ_Trusted");
    assert_eq!(client.binary_services_index(), Some(expected_binary_index));
    let _ = client.fetch_mtls_certificate(Default::default()).await;
    let request = harness.isolate_junction.invoked_isolate_requests.lock().unwrap().pop();
    let metadata = request
        .and_then(|request| request.control_plane_metadata)
        .expect("Setup Isolate client should send a request");
    assert_eq!(metadata.destination_service_name, SETUP_SERVICE);
    assert_eq!(metadata.destination_operator_domain, SETUP_ISOLATE_DOMAIN);

    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_v1_get_setup_isolate_client_none_without_setup_isolate() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_RATIFIED_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    let client = harness
        .container_manager_requester
        .get_setup_isolate_client()
        .await
        .expect("get_setup_isolate_client should succeed");
    assert!(
        client.is_none(),
        "SetupIsolateClient should be None when isolate_name is not setup_isolate"
    );

    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_otel_traces_uds_not_mounted_for_opaque_isolate() {
    // Opaque (untrusted) Isolates must not be given the traces collector socket: traffic on it
    // bypasses the Enforcer, so it would be an unfiltered egress channel out of the TEE.
    let non_existent_socket = "unix:///non/existent/path/otel.socket";
    let mut harness = TestHarness::new_with_otel_traces(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* otel_traces_endpoint= */ Some(non_existent_socket.to_string()),
        /* operator_role= */ "operator".to_string(),
    )
    .await
    .expect("TestHarness::new_with_otel_traces should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    let tracker = FakeContainer::get_tracker();
    let tracked_container = tracker.get(&fake_container_id).unwrap();

    let traces_mount = tracked_container.value().boot_mounts.iter().find(|m| {
        m.destination == std::path::Path::new("/enforcer-isolate-shared/traces-otlp.sock")
    });

    assert!(
        traces_mount.is_none(),
        "Traces socket must NOT be mounted for an opaque isolate. Mounts: {:?}",
        tracked_container.value().boot_mounts
    );

    drop(tracked_container);
    drop(tracker);
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}

#[tokio::test]
async fn test_add_new_isolate_rolls_back_on_container_start_failure() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (initial_container_id, initial_uds_path) = isolate_and_uds_vec[0].clone();
    let initial_isolate_id =
        *harness.isolate_junction.connected_isolates.iter().next().unwrap().key();
    ensure_isolate_ready(&mut harness, initial_uds_path, initial_isolate_id)
        .await
        .expect("Initial isolate should be ready");

    FakeContainer::set_fail_next_start(true);
    let reset_res = harness
        .container_manager_requester
        .reset_container(ResetIsolateRequest {
            isolate_id: initial_isolate_id,
            reset_type: ResetType::Full,
        })
        .await;
    assert!(reset_res.is_err(), "reset_container should fail when FakeContainer::start fails");

    let failed_uds_path = FakeContainer::get_tracker()
        .iter()
        .find(|entry| *entry.key() != initial_container_id)
        .and_then(|entry| entry.value().isolate_ez_bridge_enforcer_side_uds_path.clone())
        .expect("Failed container attempt should record probe UDS path");

    let probe_connect = tokio::net::UnixStream::connect(&failed_uds_path).await;
    let _ = std::fs::remove_file(&failed_uds_path);
    assert!(
        probe_connect.is_err(),
        "IsolateEzBridge UDS server was leaked running after container.start failed"
    );

    harness.stop().await;
    ensure_isolate_stopped(initial_container_id).await.expect("Initial container should stop");
}

#[tokio::test]
async fn test_add_new_isolate_rolls_back_on_junction_connect_failure() {
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ "".to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (initial_container_id, initial_uds_path) = isolate_and_uds_vec[0].clone();
    let initial_isolate_id =
        *harness.isolate_junction.connected_isolates.iter().next().unwrap().key();
    ensure_isolate_ready(&mut harness, initial_uds_path, initial_isolate_id)
        .await
        .expect("Initial isolate should be ready");

    harness.isolate_junction.set_fail_connect_isolate(true);
    let reset_res = harness
        .container_manager_requester
        .reset_container(ResetIsolateRequest {
            isolate_id: initial_isolate_id,
            reset_type: ResetType::Full,
        })
        .await;
    assert!(
        reset_res.is_err(),
        "reset_container should fail when FakeJunction::connect_isolate fails"
    );

    let failed_isolate_id = harness
        .isolate_junction
        .last_connect_isolate_id()
        .expect("connect_isolate should have been called for the replacement isolate");
    let failed_container = FakeContainer::get_tracker()
        .iter()
        .find(|entry| *entry.key() != initial_container_id)
        .map(|entry| entry.value().clone())
        .expect("Replacement FakeContainer should exist in tracker");
    let failed_uds_path = failed_container
        .isolate_ez_bridge_enforcer_side_uds_path
        .clone()
        .expect("Replacement FakeContainer should have UDS path");

    assert_eq!(
        failed_container.status,
        Status::Stopped,
        "Container was not stopped when add_isolate_to_junction failed"
    );
    assert!(
        harness
            .container_manager_requester
            .get_run_status(GetRunStatusRequest { isolate_id: failed_isolate_id })
            .await
            .is_err(),
        "Failed isolate was not removed from isolate_container_map"
    );
    assert_eq!(
        harness.isolate_state_manager.get_isolate_state(failed_isolate_id),
        None,
        "Failed isolate was not removed from IsolateStateManager"
    );
    assert!(
        harness.shared_memory_manager.write_to_isolate(failed_isolate_id, b"probe").await.is_err(),
        "Failed isolate bridge buffers were not removed from SharedMemManager"
    );
    assert!(
        tokio::net::UnixStream::connect(&failed_uds_path).await.is_err(),
        "IsolateEzBridge UDS server was not stopped when add_isolate_to_junction failed"
    );

    harness.stop().await;
    ensure_isolate_stopped(initial_container_id).await.expect("Initial container should stop");
}

// Verifies that ContainerManager injects isolate identity environment variables
// (EZ_ISOLATE_NAME and EZ_PUBLISHER_ID) into launched V1 isolate containers.
#[tokio::test]
async fn test_v1_isolate_identity_env_vars() {
    // Launch a single opaque isolate from the V1 test manifest.
    let mut harness = TestHarness::new(
        JSON_MANIFEST_PATH_ONE_ISOLATE,
        &IsolateRuntimeConfigs::default(),
        /* otel_endpoint= */ None,
        /* operator_role= */ TEST_OPERATOR_ROLE.to_string(),
    )
    .await
    .expect("TestHarness::new should succeed");

    // Wait for the container to start and transition the isolate to Ready.
    let isolate_and_uds_vec =
        check_container_started(vec![HELLOWORLD_BINARY]).await.expect("Container should start");
    assert_eq!(isolate_and_uds_vec.len(), 1);
    let (fake_container_id, isolate_ez_bridge_enforcer_side_uds_path) =
        isolate_and_uds_vec[0].clone();
    let _client = notify_isolate_ready(isolate_ez_bridge_enforcer_side_uds_path)
        .await
        .expect("Isolate should be ready");

    // Inspect the environment variables passed to the launched container and verify that
    // EZ_ISOLATE_NAME and EZ_PUBLISHER_ID match the manifest identity.
    {
        let tracker = FakeContainer::get_tracker();
        let tracked_container = tracker.get(&fake_container_id).expect("Should have isolate");
        assert!(
            tracked_container.env.iter().any(|e| e == EXPECTED_HELLOWORLD_ISOLATE_NAME_ENV),
            "EZ_ISOLATE_NAME env var not found or incorrect. Actual env: {:?}",
            tracked_container.env
        );
        assert!(
            tracked_container.env.iter().any(|e| e == EXPECTED_HELLOWORLD_PUBLISHER_ID_ENV),
            "EZ_PUBLISHER_ID env var not found or incorrect. Actual env: {:?}",
            tracked_container.env
        );
    }

    // Stop the harness and verify the container stopped cleanly.
    harness.stop().await;
    ensure_isolate_stopped(fake_container_id).await.expect("Container should stop");
}
