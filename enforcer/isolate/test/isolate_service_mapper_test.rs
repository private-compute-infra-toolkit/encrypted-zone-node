// Copyright 2025 Google LLC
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

use isolate_info::{BinaryServicesIndex, IsolateServiceInfo, Route};
use isolate_service_mapper::IsolateServiceMapper;
use manifest_proto::enforcer::v1::ez_backend_dependency::RouteType;

const TEST_OPERATOR_DOMAIN: &str = "test_operator_domain";
const TEST_SERVICE_NAME: &str = "test_service_name";
const NODE_OPERATOR_DOMAIN: &str = "node.example";
const PUBLISHER_ID: &str = "pub.example";

#[tokio::test]
async fn test_new_binary_index_and_get_service_index_successful() {
    let isolate_service_mapper = IsolateServiceMapper::default();
    let test_isolate_service_info = IsolateServiceInfo {
        operator_domain: TEST_OPERATOR_DOMAIN.to_string(),
        service_name: TEST_SERVICE_NAME.to_string(),
        ..Default::default()
    };
    let binary_index = isolate_service_mapper
        .new_binary_index(
            vec![test_isolate_service_info.clone()],
            false,
            test_isolate_service_info.publisher_id.clone(),
            test_isolate_service_info.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed");
    let mapped_isolate_service_index = isolate_service_mapper
        .get_service_index(&test_isolate_service_info)
        .await
        .expect("get_service_index should succeed");
    assert_eq!(
        isolate_service_mapper
            .get_service_index(&test_isolate_service_info)
            .await
            .expect("get_service_index should succeed"),
        mapped_isolate_service_index,
        "get_service_index should return the same index for the same service info"
    );
    assert_eq!(
        mapped_isolate_service_index
            .get_binary_services_index()
            .expect("Should be a valid binary index"),
        binary_index
    );
    assert_eq!(mapped_isolate_service_index.get_request_route(), Route::Internal);
}

#[tokio::test]
async fn test_new_binary_index_fails_on_duplicate_service() {
    let isolate_service_mapper = IsolateServiceMapper::default();
    let test_isolate_service_info = IsolateServiceInfo {
        operator_domain: TEST_OPERATOR_DOMAIN.to_string(),
        service_name: TEST_SERVICE_NAME.to_string(),
        ..Default::default()
    };
    let _binary_index = isolate_service_mapper
        .new_binary_index(
            vec![test_isolate_service_info.clone()],
            false,
            test_isolate_service_info.publisher_id.clone(),
            test_isolate_service_info.isolate_name.clone(),
        )
        .await
        .expect("first new_binary_index should succeed");
    assert!(isolate_service_mapper
        .new_binary_index(
            vec![test_isolate_service_info.clone()],
            false,
            test_isolate_service_info.publisher_id.clone(),
            test_isolate_service_info.isolate_name.clone(),
        )
        .await
        .is_err());
    // Marking it ratified also fail
    assert!(isolate_service_mapper
        .new_binary_index(
            vec![test_isolate_service_info.clone()],
            true,
            test_isolate_service_info.publisher_id.clone(),
            test_isolate_service_info.isolate_name.clone(),
        )
        .await
        .is_err());
}

#[tokio::test]
async fn test_unregistered_service_returns_none() {
    let isolate_service_mapper = IsolateServiceMapper::default();
    let test_isolate_service_info = IsolateServiceInfo {
        operator_domain: TEST_OPERATOR_DOMAIN.to_string(),
        service_name: TEST_SERVICE_NAME.to_string(),
        ..Default::default()
    };
    assert!(isolate_service_mapper.get_service_index(&test_isolate_service_info).await.is_none())
}

#[tokio::test]
async fn test_multiple_services_binary_mapping_successful() {
    let isolate_service_mapper = IsolateServiceMapper::default();
    let test_info = IsolateServiceInfo {
        operator_domain: "domain1".to_string(),
        service_name: "service1".to_string(),
        ..Default::default()
    };
    let secondary_test_info = IsolateServiceInfo {
        operator_domain: "domain2".to_string(),
        service_name: "service2".to_string(),
        ..Default::default()
    };
    let services_vec = vec![test_info.clone(), secondary_test_info.clone()];
    let binary_index = isolate_service_mapper
        .new_binary_index(
            services_vec,
            false,
            test_info.publisher_id.clone(),
            test_info.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed");
    assert!(!binary_index.is_ratified_binary());
    assert_eq!(
        isolate_service_mapper
            .get_binary_index(&test_info)
            .await
            .expect("get_binary_index should succeed"),
        binary_index
    );
    assert_eq!(
        isolate_service_mapper
            .get_binary_index(&secondary_test_info)
            .await
            .expect("get_binary_index should succeed"),
        binary_index
    );
}

#[tokio::test]
async fn test_multiple_binary_mapping_successful() {
    let isolate_service_mapper = IsolateServiceMapper::default();
    let test_info = IsolateServiceInfo {
        operator_domain: "domain1".to_string(),
        service_name: "service1".to_string(),
        ..Default::default()
    };
    let services_vec = vec![test_info.clone()];
    let secondary_test_info = IsolateServiceInfo {
        operator_domain: "domain2".to_string(),
        service_name: "service2".to_string(),
        ..Default::default()
    };
    let secondary_services_vec = vec![secondary_test_info.clone()];
    let binary_index = isolate_service_mapper
        .new_binary_index(
            services_vec,
            false,
            test_info.publisher_id.clone(),
            test_info.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed");
    assert!(!binary_index.is_ratified_binary());
    let secondary_binary_index = isolate_service_mapper
        .new_binary_index(
            secondary_services_vec,
            true,
            secondary_test_info.publisher_id.clone(),
            secondary_test_info.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed for secondary");
    assert!(secondary_binary_index.is_ratified_binary());
    assert_eq!(
        isolate_service_mapper
            .get_binary_index(&test_info)
            .await
            .expect("get_binary_index should succeed"),
        binary_index
    );
    assert_eq!(
        isolate_service_mapper
            .get_binary_index(&secondary_test_info)
            .await
            .expect("get_binary_index for secondary should succeed"),
        secondary_binary_index
    );
}

#[tokio::test]
async fn test_unregistered_service_returns_none_for_binary_index() {
    let isolate_service_mapper = IsolateServiceMapper::default();
    let test_info = IsolateServiceInfo::default();
    assert!(isolate_service_mapper.get_binary_index(&test_info).await.is_none());
}

#[tokio::test]
async fn test_add_backend_dependency_service_passes_on_duplicate() {
    let mapper = IsolateServiceMapper::default();
    let service_info = IsolateServiceInfo {
        operator_domain: "some.service".to_string(),
        service_name: "TestService".to_string(),
        ..Default::default()
    };
    mapper
        .add_backend_dependency_service(&service_info, RouteType::Remote)
        .await
        .expect("first add_backend_dependency_service should succeed");
    let backend_dependency_index =
        mapper.get_service_index(&service_info).await.expect("get_service_index should succeed");
    assert_eq!(
        mapper
            .add_backend_dependency_service(&service_info, RouteType::Remote)
            .await
            .expect("Should be a valid isolate service index"),
        backend_dependency_index
    );
    assert!(backend_dependency_index.get_binary_services_index().is_none())
}

#[tokio::test]
async fn test_add_backend_dependency_service_passes_if_service_in_binary_index() {
    let mapper = IsolateServiceMapper::default();
    let service_info = IsolateServiceInfo {
        operator_domain: "some.service".to_string(),
        service_name: "TestService".to_string(),
        ..Default::default()
    };
    mapper
        .new_binary_index(
            vec![service_info.clone()],
            false,
            service_info.publisher_id.clone(),
            service_info.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed");
    let backend_dependency_index =
        mapper.get_service_index(&service_info).await.expect("get_service_index should succeed");
    assert_eq!(
        mapper
            .add_backend_dependency_service(&service_info, RouteType::Remote)
            .await
            .expect("Should be a valid isolate service index"),
        backend_dependency_index
    );
    assert!(backend_dependency_index.get_binary_services_index().is_some())
}

#[tokio::test]
async fn test_new_binary_index_fails_if_service_is_backend_dependency() {
    let mapper = IsolateServiceMapper::default();
    let service_info = IsolateServiceInfo {
        operator_domain: "some.service".to_string(),
        service_name: "TestService".to_string(),
        ..Default::default()
    };
    mapper
        .add_backend_dependency_service(&service_info, RouteType::Remote)
        .await
        .expect("add_backend_dependency_service should succeed");
    assert!(
        mapper
            .new_binary_index(vec![service_info], false, "".to_string(), "".to_string(),)
            .await
            .is_err(),
        "new_binary_index should fail for existing backend dependency"
    );
}

#[tokio::test]
async fn test_get_isolate_service_infos_successful() {
    let isolate_service_mapper = IsolateServiceMapper::default();
    let info1 = IsolateServiceInfo {
        operator_domain: "domain1".to_string(),
        service_name: "service1".to_string(),
        ..Default::default()
    };
    let info2 = IsolateServiceInfo {
        operator_domain: "domain2".to_string(),
        service_name: "service2".to_string(),
        ..Default::default()
    };
    let services_vec = vec![info1.clone(), info2.clone()];
    let binary_index = isolate_service_mapper
        .new_binary_index(
            services_vec.clone(),
            false,
            info1.publisher_id.clone(),
            info1.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed");
    let retrieved_services = isolate_service_mapper
        .get_isolate_service_infos(&binary_index)
        .await
        .expect("get_isolate_service_infos should return Some");
    assert_eq!(retrieved_services.len(), 2);
    assert!(retrieved_services.contains(&info1));
    assert!(retrieved_services.contains(&info2));
}

#[tokio::test]
async fn test_get_service_index_with_new_qualifiers_and_fallback() {
    let isolate_service_mapper = IsolateServiceMapper::default();
    let full_info = IsolateServiceInfo {
        operator_domain: TEST_OPERATOR_DOMAIN.to_string(),
        service_name: TEST_SERVICE_NAME.to_string(),
        isolate_name: "iso1".to_string(),
        publisher_id: "pub1".to_string(),
    };
    let _binary_index = isolate_service_mapper
        .new_binary_index(
            vec![full_info.clone()],
            false,
            full_info.publisher_id.clone(),
            full_info.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed");

    // Exact match should succeed
    assert!(isolate_service_mapper.get_service_index(&full_info).await.is_some());

    // Query with a different isolate_name should return None (no fallback when query fields are non-empty but mismatch)
    let mismatch_info = IsolateServiceInfo {
        operator_domain: TEST_OPERATOR_DOMAIN.to_string(),
        service_name: TEST_SERVICE_NAME.to_string(),
        isolate_name: "iso2".to_string(),
        publisher_id: "pub1".to_string(),
    };
    assert!(isolate_service_mapper.get_service_index(&mismatch_info).await.is_none());

    // TODO(b/439073817): Remove this behavior once SDK is fully updated.
    // Query with empty isolate_name and publisher_id should trigger fallback and succeed
    let fallback_query = IsolateServiceInfo {
        operator_domain: TEST_OPERATOR_DOMAIN.to_string(),
        service_name: TEST_SERVICE_NAME.to_string(),
        ..Default::default()
    };
    assert!(isolate_service_mapper.get_service_index(&fallback_query).await.is_some());
}

#[tokio::test]
async fn test_new_binary_index_and_get_service_index_successful_with_qualifiers() {
    let isolate_service_mapper = IsolateServiceMapper::default();
    let test_isolate_service_info = IsolateServiceInfo {
        operator_domain: TEST_OPERATOR_DOMAIN.to_string(),
        service_name: TEST_SERVICE_NAME.to_string(),
        isolate_name: "test_iso".to_string(),
        publisher_id: "test_pub".to_string(),
    };
    let binary_index = isolate_service_mapper
        .new_binary_index(
            vec![test_isolate_service_info.clone()],
            false,
            test_isolate_service_info.publisher_id.clone(),
            test_isolate_service_info.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed");
    let mapped_isolate_service_index = isolate_service_mapper
        .get_service_index(&test_isolate_service_info)
        .await
        .expect("get_service_index should succeed");
    assert_eq!(
        isolate_service_mapper
            .get_service_index(&test_isolate_service_info)
            .await
            .expect("get_service_index should succeed"),
        mapped_isolate_service_index,
        "get_service_index should return the same index for the same service info"
    );
    assert_eq!(
        mapped_isolate_service_index
            .get_binary_services_index()
            .expect("Should be a valid binary index"),
        binary_index
    );
    assert_eq!(mapped_isolate_service_index.get_request_route(), Route::Internal);
}

#[tokio::test]
async fn test_add_backend_dependency_service_passes_on_duplicate_with_qualifiers() {
    let mapper = IsolateServiceMapper::default();
    let service_info = IsolateServiceInfo {
        operator_domain: "some.service".to_string(),
        service_name: "TestService".to_string(),
        isolate_name: "test_iso".to_string(),
        publisher_id: "test_pub".to_string(),
    };
    mapper
        .add_backend_dependency_service(&service_info, RouteType::Remote)
        .await
        .expect("first add_backend_dependency_service should succeed");
    let backend_dependency_index =
        mapper.get_service_index(&service_info).await.expect("get_service_index should succeed");
    assert_eq!(
        mapper
            .add_backend_dependency_service(&service_info, RouteType::Remote)
            .await
            .expect("Should be a valid isolate service index"),
        backend_dependency_index
    );
    assert!(backend_dependency_index.get_binary_services_index().is_none())
}

#[tokio::test]
async fn test_add_backend_dependency_service_passes_if_service_in_binary_index_with_qualifiers() {
    let mapper = IsolateServiceMapper::default();
    let service_info = IsolateServiceInfo {
        operator_domain: "some.service".to_string(),
        service_name: "TestService".to_string(),
        isolate_name: "test_iso".to_string(),
        publisher_id: "test_pub".to_string(),
    };
    mapper
        .new_binary_index(
            vec![service_info.clone()],
            false,
            service_info.publisher_id.clone(),
            service_info.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed");
    let backend_dependency_index =
        mapper.get_service_index(&service_info).await.expect("get_service_index should succeed");
    assert_eq!(
        mapper
            .add_backend_dependency_service(&service_info, RouteType::Remote)
            .await
            .expect("Should be a valid isolate service index"),
        backend_dependency_index
    );
    assert!(backend_dependency_index.get_binary_services_index().is_some())
}

#[tokio::test]
async fn test_get_binary_index_with_empty_operator_domain_fallback() {
    let mapper = IsolateServiceMapper::default();
    let local_service_info = IsolateServiceInfo {
        operator_domain: TEST_OPERATOR_DOMAIN.to_string(),
        service_name: TEST_SERVICE_NAME.to_string(),
        isolate_name: "local_iso".to_string(),
        publisher_id: "local_pub".to_string(),
    };
    let remote_dependency_info = IsolateServiceInfo {
        operator_domain: "remote.domain".to_string(),
        service_name: TEST_SERVICE_NAME.to_string(),
        isolate_name: "remote_iso".to_string(),
        publisher_id: "remote_pub".to_string(),
    };

    let binary_index = mapper
        .new_binary_index(
            vec![local_service_info.clone()],
            false,
            local_service_info.publisher_id.clone(),
            local_service_info.isolate_name.clone(),
        )
        .await
        .expect("new_binary_index should succeed");
    mapper
        .add_backend_dependency_service(&remote_dependency_info, RouteType::Remote)
        .await
        .expect("add_backend_dependency_service should succeed");

    let service_only_query =
        IsolateServiceInfo { service_name: TEST_SERVICE_NAME.to_string(), ..Default::default() };
    assert_eq!(
        mapper
            .get_binary_index(&service_only_query)
            .await
            .expect("get_binary_index should resolve local binary by service_name"),
        binary_index
    );
}

#[test]
fn test_set_node_operator_domain() {
    let mapper = IsolateServiceMapper::default();
    assert_eq!(mapper.node_operator_domain(), None);
    assert_eq!(mapper.effective_operator_domain(""), "");

    mapper
        .set_node_operator_domain(NODE_OPERATOR_DOMAIN.to_string())
        .expect("set_node_operator_domain should succeed");
    assert_eq!(mapper.node_operator_domain(), Some(NODE_OPERATOR_DOMAIN));
    assert_eq!(mapper.effective_operator_domain(""), NODE_OPERATOR_DOMAIN);
    assert_eq!(mapper.effective_operator_domain("LABEL"), "LABEL");

    let clone = mapper.clone();
    assert_eq!(clone.node_operator_domain(), Some(NODE_OPERATOR_DOMAIN));
    let err = clone
        .set_node_operator_domain("other.example".to_string())
        .expect_err("Node operator domain should be set only once");
    assert!(format!("{err:#}").contains("already set"), "{err:#}");
}

#[tokio::test]
async fn test_v2_get_service_index_requires_exact_address() {
    let mapper = v2_mapper();
    let frontend = register_v2_isolate(&mapper, "frontend", &["FrontendService", "SharedService"])
        .await
        .expect("Isolate should be registered");
    let backend = register_v2_isolate(&mapper, "backend", &["BackendService", "SharedService"])
        .await
        .expect("Isolate should be registered");

    let find = |isolate_service_info: IsolateServiceInfo| {
        let mapper = mapper.clone();
        async move { mapper.get_binary_index(&isolate_service_info).await }
    };
    assert_eq!(
        find(address("", "FrontendService", "frontend", PUBLISHER_ID)).await,
        Some(frontend)
    );
    assert_eq!(
        find(address(NODE_OPERATOR_DOMAIN, "BackendService", "backend", PUBLISHER_ID)).await,
        Some(backend)
    );
    // SharedService is served by both Isolates.
    assert_eq!(find(address("", "SharedService", "frontend", PUBLISHER_ID)).await, Some(frontend));
    assert_eq!(find(address("", "SharedService", "backend", PUBLISHER_ID)).await, Some(backend));

    for isolate_service_info in [
        address(NODE_OPERATOR_DOMAIN, "BackendService", "", ""),
        address("", "BackendService", "backend", ""),
        address("", "BackendService", "", PUBLISHER_ID),
        address("", "BackendService", "frontend", PUBLISHER_ID),
        address("", "BackendService", "backend", "another.example"),
        address("EZ_Trusted", "BackendService", "backend", PUBLISHER_ID),
        address(PUBLISHER_ID, "BackendService", "backend", PUBLISHER_ID),
    ] {
        assert_eq!(find(isolate_service_info.clone()).await, None, "{isolate_service_info}");
    }
}

#[tokio::test]
async fn test_v2_add_backend_dependency_service_resolves_by_route_type() {
    let mapper = v2_mapper();
    register_v2_isolate(&mapper, "frontend", &["FrontendService"])
        .await
        .expect("Isolate should be registered");
    let backend = register_v2_isolate(&mapper, "backend", &["BackendService"])
        .await
        .expect("Isolate should be registered");
    let local_address = address("", "BackendService", "backend", PUBLISHER_ID);

    let local_index = mapper
        .add_backend_dependency_service(&local_address, RouteType::Internal)
        .await
        .expect("Dependency on a local Isolate should be added");
    assert_eq!(local_index.get_binary_services_index(), Some(backend));
    // A dependency is declared per method, so the same address can appear several times.
    for (dependency, route_type) in [
        (
            address(NODE_OPERATOR_DOMAIN, "BackendService", "backend", PUBLISHER_ID),
            RouteType::Internal,
        ),
        // backend calls its replicas on other EZ nodes.
        (local_address, RouteType::Remote),
    ] {
        assert_eq!(
            mapper
                .add_backend_dependency_service(&dependency, route_type)
                .await
                .expect("Dependency on a local Isolate should be added"),
            local_index
        );
    }

    let remote_address = address("", "BackendService", "remote_backend", PUBLISHER_ID);
    let remote_index = mapper
        .add_backend_dependency_service(&remote_address, RouteType::Remote)
        .await
        .expect("Dependency on a remote Isolate should be added");
    assert_eq!(remote_index.get_request_route(), Route::Remote);
    let other_domain_index = mapper
        .add_backend_dependency_service(
            &address("other.example", "BackendService", "backend", PUBLISHER_ID),
            RouteType::Remote,
        )
        .await
        .expect("Dependency on an Isolate of another operator domain should be added");
    assert_eq!(other_domain_index.get_request_route(), Route::Remote);
    assert_ne!(other_domain_index, remote_index);

    // Same service_name as local backend, under an external operator_domain.
    let external_address = address("EXTERNAL_SERVICE", "BackendService", "", "");
    let external_index = mapper
        .add_backend_dependency_service(&external_address, RouteType::External)
        .await
        .expect("Dependency on an external endpoint should be added");
    assert_eq!(external_index.get_request_route(), Route::External);

    for (dependency, route_type, expected_index) in [
        (remote_address, RouteType::Remote, remote_index),
        (external_address, RouteType::External, external_index),
    ] {
        assert_eq!(
            mapper
                .add_backend_dependency_service(&dependency, route_type)
                .await
                .expect("Dependency should be added again"),
            expected_index
        );
        assert_eq!(mapper.get_service_index(&dependency).await, Some(expected_index));
    }
}

#[tokio::test]
async fn test_v2_add_backend_dependency_service_rejects_invalid_dependencies() {
    let mapper = v2_mapper();
    register_v2_isolate(&mapper, "backend", &["BackendService"])
        .await
        .expect("Isolate should be registered");

    for (dependency, route_type, expected_error) in [
        (
            address("", "BackendService", "", PUBLISHER_ID),
            RouteType::Internal,
            "isolate_name and publisher_id cannot be empty",
        ),
        (
            address("", "BackendService", "remote_backend", ""),
            RouteType::Remote,
            "isolate_name and publisher_id cannot be empty",
        ),
        (
            address("", "BackendService", "", ""),
            RouteType::External,
            "operator_domain cannot be empty",
        ),
        (
            address("EXTERNAL_SERVICE", "BackendService", "backend", PUBLISHER_ID),
            RouteType::External,
            "isolate_name and publisher_id must be empty",
        ),
    ] {
        let err = mapper
            .add_backend_dependency_service(&dependency, route_type)
            .await
            .expect_err("Invalid dependency should be rejected");
        assert!(format!("{err:#}").contains(expected_error), "{err:#}");
        assert_eq!(mapper.get_service_index(&dependency).await, None, "{dependency}");
    }

    // backend serves this dependency, but its route type is missing.
    let err = mapper
        .add_backend_dependency_service(
            &address("", "BackendService", "backend", PUBLISHER_ID),
            RouteType::Unspecified,
        )
        .await
        .expect_err("Dependency without a route type should be rejected");
    assert!(format!("{err:#}").contains("route_type must be specified"), "{err:#}");
}

fn address(
    operator_domain: &str,
    service_name: &str,
    isolate_name: &str,
    publisher_id: &str,
) -> IsolateServiceInfo {
    IsolateServiceInfo {
        operator_domain: operator_domain.to_string(),
        service_name: service_name.to_string(),
        isolate_name: isolate_name.to_string(),
        publisher_id: publisher_id.to_string(),
    }
}

fn v2_mapper() -> IsolateServiceMapper {
    let mapper = IsolateServiceMapper::default();
    assert!(mapper.set_node_operator_domain(NODE_OPERATOR_DOMAIN.to_string()).is_ok());
    mapper
}

async fn register_v2_isolate(
    mapper: &IsolateServiceMapper,
    isolate_name: &str,
    service_names: &[&str],
) -> Option<BinaryServicesIndex> {
    let isolate_service_infos = service_names
        .iter()
        .map(|service_name| address(NODE_OPERATOR_DOMAIN, service_name, isolate_name, PUBLISHER_ID))
        .collect();
    mapper
        .new_binary_index(
            isolate_service_infos,
            false,
            PUBLISHER_ID.to_string(),
            isolate_name.to_string(),
        )
        .await
        .ok()
}
