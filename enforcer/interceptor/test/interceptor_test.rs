// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use anyhow::Result;
use enforcer_proto::enforcer::v1::{ControlPlaneMetadata, InvokeEzRequest};
use ez_service_proto::enforcer::v1::CallRequest;
use interceptor::{Interceptor, RequestType, TargetableRequest};
use isolate_info::IsolateServiceInfo;
use isolate_service_mapper::IsolateServiceMapper;
use manifest_proto::enforcer::v1::InterceptingServices;

const OPAQUE_DOMAIN: &str = "opaque.domain";
const OPAQUE_SERVICE: &str = "OpaqueService";
const RATIFIED_INTERCEPTOR_DOMAIN: &str = "ratified.interceptor.domain";
const RATIFIED_INTERCEPTOR_SERVICE: &str = "RatifiedInterceptorService";
const ANOTHER_RATIFIED_DOMAIN: &str = "another.ratified.domain";
const ANOTHER_RATIFIED_SERVICE: &str = "AnotherRatifiedService";
const UNARY: &str = "unary";
const STREAMING: &str = "streaming";
const QUALIFIED_OPAQUE_DOMAIN: &str = "qualified.opaque.domain";
const QUALIFIED_OPAQUE_SERVICE: &str = "QualifiedOpaqueService";
const QUALIFIED_OPAQUE_ISOLATE: &str = "opaque_iso";
const QUALIFIED_OPAQUE_PUBLISHER: &str = "opaque_pub";
const QUALIFIED_RATIFIED_DOMAIN: &str = "qualified.ratified.domain";
const QUALIFIED_RATIFIED_SERVICE: &str = "QualifiedRatifiedService";
const QUALIFIED_RATIFIED_ISOLATE: &str = "ratified_iso";
const QUALIFIED_RATIFIED_PUBLISHER: &str = "ratified_pub";
const NODE_OPERATOR_DOMAIN: &str = "node.example";
const OTHER_OPAQUE_ISOLATE: &str = "other_opaque_iso";

#[tokio::test]
async fn test_add_interceptor_success() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    let intercepting_services = InterceptingServices {
        intercepting_operator_domain: OPAQUE_DOMAIN.to_string(),
        intercepting_service_name: OPAQUE_SERVICE.to_string(),
        interceptor_operator_domain: RATIFIED_INTERCEPTOR_DOMAIN.to_string(),
        interceptor_service_name: RATIFIED_INTERCEPTOR_SERVICE.to_string(),
        interceptor_method_for_unary: UNARY.to_string(),
        interceptor_method_for_streaming: STREAMING.to_string(),
        ..Default::default()
    };

    let result = interceptor.add_interceptor(intercepting_services).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_intercepting_ratified_service_not_allowed() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    let intercepting_services = InterceptingServices {
        intercepting_operator_domain: RATIFIED_INTERCEPTOR_DOMAIN.to_string(),
        intercepting_service_name: RATIFIED_INTERCEPTOR_SERVICE.to_string(),
        interceptor_operator_domain: ANOTHER_RATIFIED_DOMAIN.to_string(),
        interceptor_service_name: ANOTHER_RATIFIED_SERVICE.to_string(),
        ..Default::default()
    };

    let result = interceptor
        .add_interceptor(intercepting_services)
        .await
        .expect_err("Expected error while adding interceptor for Ratified Isolate");
    assert_eq!(result.to_string(), "Intercepting Ratified Isolate services is not allowed");
}

#[tokio::test]
async fn test_unrecognized_ratified_service() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    let intercepting_services = InterceptingServices {
        intercepting_operator_domain: OPAQUE_DOMAIN.to_string(),
        intercepting_service_name: OPAQUE_SERVICE.to_string(),
        interceptor_operator_domain: "unrecognized.ratified.domain".to_string(),
        interceptor_service_name: "UnrecognizedRatifiedService".to_string(),
        ..Default::default()
    };

    let result = interceptor
        .add_interceptor(intercepting_services)
        .await
        .expect_err("Expected error as Unrecognized Ratified Isolate provided");
    assert_eq!(
        result.to_string(),
        "Unrecognized Ratified Service provided in InterceptingServices"
    );
}

#[tokio::test]
async fn test_interceptor_is_not_ratified() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    let intercepting_services = InterceptingServices {
        intercepting_operator_domain: OPAQUE_DOMAIN.to_string(),
        intercepting_service_name: OPAQUE_SERVICE.to_string(),
        interceptor_operator_domain: OPAQUE_DOMAIN.to_string(),
        interceptor_service_name: OPAQUE_SERVICE.to_string(),
        ..Default::default()
    };

    let result = interceptor
        .add_interceptor(intercepting_services)
        .await
        .expect_err("Expected error when Opaque Service provided as Interceptor");
    assert_eq!(result.to_string(), "Only Ratified Isolates Services can be set as interceptors");
}

#[tokio::test]
async fn test_replace_with_interceptor_unary() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    let intercepting_services = InterceptingServices {
        intercepting_operator_domain: OPAQUE_DOMAIN.to_string(),
        intercepting_service_name: OPAQUE_SERVICE.to_string(),
        interceptor_operator_domain: RATIFIED_INTERCEPTOR_DOMAIN.to_string(),
        interceptor_service_name: RATIFIED_INTERCEPTOR_SERVICE.to_string(),
        interceptor_method_for_unary: UNARY.to_string(),
        interceptor_method_for_streaming: STREAMING.to_string(),
        ..Default::default()
    };
    interceptor.add_interceptor(intercepting_services).await.unwrap();
    let mut call_request = CallRequest {
        operator_domain: OPAQUE_DOMAIN.to_string(),
        service_name: OPAQUE_SERVICE.to_string(),
        method_name: "OriginalUnaryMethod".to_string(),
        ..Default::default()
    };

    interceptor.replace_with_interceptor(&mut call_request, RequestType::Unary).await;
    assert_eq!(call_request.operator_domain, RATIFIED_INTERCEPTOR_DOMAIN);
    assert_eq!(call_request.service_name, RATIFIED_INTERCEPTOR_SERVICE);
    assert_eq!(call_request.method_name, UNARY);
}

#[tokio::test]
async fn test_replace_with_interceptor_streaming() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    let intercepting_services = InterceptingServices {
        intercepting_operator_domain: OPAQUE_DOMAIN.to_string(),
        intercepting_service_name: OPAQUE_SERVICE.to_string(),
        interceptor_operator_domain: RATIFIED_INTERCEPTOR_DOMAIN.to_string(),
        interceptor_service_name: RATIFIED_INTERCEPTOR_SERVICE.to_string(),
        interceptor_method_for_unary: UNARY.to_string(),
        interceptor_method_for_streaming: STREAMING.to_string(),
        ..Default::default()
    };
    interceptor.add_interceptor(intercepting_services).await.unwrap();
    let mut call_request = CallRequest {
        operator_domain: OPAQUE_DOMAIN.to_string(),
        service_name: OPAQUE_SERVICE.to_string(),
        method_name: "OriginalStreamingMethod".to_string(),
        ..Default::default()
    };

    interceptor.replace_with_interceptor(&mut call_request, RequestType::Streaming).await;
    assert_eq!(call_request.operator_domain, RATIFIED_INTERCEPTOR_DOMAIN);
    assert_eq!(call_request.service_name, RATIFIED_INTERCEPTOR_SERVICE);
    assert_eq!(call_request.method_name, STREAMING);
}

#[tokio::test]
async fn test_replace_with_interceptor_no_interceptor_configured() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");

    let mut call_request = CallRequest {
        operator_domain: OPAQUE_DOMAIN.to_string(),
        service_name: OPAQUE_SERVICE.to_string(),
        method_name: "OriginalMethod".to_string(),
        ..Default::default()
    };
    let original_request = call_request.clone();

    interceptor.replace_with_interceptor(&mut call_request, RequestType::Unary).await;
    assert_eq!(call_request.operator_domain, original_request.operator_domain);
    assert_eq!(call_request.service_name, original_request.service_name);
    assert_eq!(call_request.method_name, original_request.method_name);
}

#[tokio::test]
async fn test_add_interceptor_already_configured() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    let intercepting_services = InterceptingServices {
        intercepting_operator_domain: OPAQUE_DOMAIN.to_string(),
        intercepting_service_name: OPAQUE_SERVICE.to_string(),
        interceptor_operator_domain: RATIFIED_INTERCEPTOR_DOMAIN.to_string(),
        interceptor_service_name: RATIFIED_INTERCEPTOR_SERVICE.to_string(),
        interceptor_method_for_unary: UNARY.to_string(),
        interceptor_method_for_streaming: STREAMING.to_string(),
        ..Default::default()
    };
    interceptor.add_interceptor(intercepting_services).await.unwrap();

    let duplicate_intercepting_services = InterceptingServices {
        intercepting_operator_domain: OPAQUE_DOMAIN.to_string(),
        intercepting_service_name: OPAQUE_SERVICE.to_string(),
        interceptor_operator_domain: ANOTHER_RATIFIED_DOMAIN.to_string(),
        interceptor_service_name: ANOTHER_RATIFIED_SERVICE.to_string(),
        interceptor_method_for_unary: "AnotherUnaryMethod".to_string(),
        interceptor_method_for_streaming: "AnotherStreamingMethod".to_string(),
        ..Default::default()
    };
    let result = interceptor
        .add_interceptor(duplicate_intercepting_services)
        .await
        .expect_err("Expecting error as an Interceptor was already configured");
    assert_eq!(result.to_string(), "Interceptor already configured for this Opaque Service");
}

#[tokio::test]
async fn test_add_interceptor_external_service_success() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    let intercepting_services = InterceptingServices {
        intercepting_operator_domain: "external.domain".to_string(),
        intercepting_service_name: "ExternalService".to_string(),
        interceptor_operator_domain: RATIFIED_INTERCEPTOR_DOMAIN.to_string(),
        interceptor_service_name: RATIFIED_INTERCEPTOR_SERVICE.to_string(),
        interceptor_method_for_unary: UNARY.to_string(),
        interceptor_method_for_streaming: STREAMING.to_string(),
        ..Default::default()
    };

    let result = interceptor.add_interceptor(intercepting_services).await;
    assert!(result.is_ok());

    let mut call_request = CallRequest {
        operator_domain: "external.domain".to_string(),
        service_name: "ExternalService".to_string(),
        method_name: "OriginalMethod".to_string(),
        ..Default::default()
    };

    interceptor.replace_with_interceptor(&mut call_request, RequestType::Unary).await;
    assert_eq!(call_request.operator_domain, RATIFIED_INTERCEPTOR_DOMAIN);
    assert_eq!(call_request.service_name, RATIFIED_INTERCEPTOR_SERVICE);
    assert_eq!(call_request.method_name, UNARY);
}

#[tokio::test]
async fn test_replace_with_interceptor_with_qualifiers() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    let intercepting_services = InterceptingServices {
        intercepting_operator_domain: "qualified.opaque.domain".to_string(),
        intercepting_service_name: "QualifiedOpaqueService".to_string(),
        intercepting_isolate_name: "opaque_iso".to_string(),
        intercepting_publisher_id: "opaque_pub".to_string(),
        interceptor_operator_domain: "qualified.ratified.domain".to_string(),
        interceptor_service_name: "QualifiedRatifiedService".to_string(),
        interceptor_isolate_name: "ratified_iso".to_string(),
        interceptor_publisher_id: "ratified_pub".to_string(),
        interceptor_method_for_unary: UNARY.to_string(),
        interceptor_method_for_streaming: STREAMING.to_string(),
    };
    interceptor.add_interceptor(intercepting_services).await.unwrap();
    let mut call_request = CallRequest {
        operator_domain: "qualified.opaque.domain".to_string(),
        service_name: "QualifiedOpaqueService".to_string(),
        isolate_name: "opaque_iso".to_string(),
        publisher_id: "opaque_pub".to_string(),
        method_name: "OriginalUnaryMethod".to_string(),
        ..Default::default()
    };

    interceptor.replace_with_interceptor(&mut call_request, RequestType::Unary).await;
    assert_eq!(call_request.operator_domain, "qualified.ratified.domain");
    assert_eq!(call_request.service_name, "QualifiedRatifiedService");
    assert_eq!(call_request.isolate_name, "ratified_iso");
    assert_eq!(call_request.publisher_id, "ratified_pub");
    assert_eq!(call_request.method_name, UNARY);
}

#[tokio::test]
async fn test_replace_invoke_ez_request_unary_and_streaming() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    interceptor
        .add_interceptor(InterceptingServices {
            intercepting_operator_domain: QUALIFIED_OPAQUE_DOMAIN.to_string(),
            intercepting_service_name: QUALIFIED_OPAQUE_SERVICE.to_string(),
            intercepting_isolate_name: QUALIFIED_OPAQUE_ISOLATE.to_string(),
            intercepting_publisher_id: QUALIFIED_OPAQUE_PUBLISHER.to_string(),
            interceptor_operator_domain: QUALIFIED_RATIFIED_DOMAIN.to_string(),
            interceptor_service_name: QUALIFIED_RATIFIED_SERVICE.to_string(),
            interceptor_isolate_name: QUALIFIED_RATIFIED_ISOLATE.to_string(),
            interceptor_publisher_id: QUALIFIED_RATIFIED_PUBLISHER.to_string(),
            interceptor_method_for_unary: UNARY.to_string(),
            interceptor_method_for_streaming: STREAMING.to_string(),
        })
        .await
        .unwrap();
    let mut unary_req = InvokeEzRequest {
        control_plane_metadata: Some(ControlPlaneMetadata {
            destination_operator_domain: QUALIFIED_OPAQUE_DOMAIN.to_string(),
            destination_service_name: QUALIFIED_OPAQUE_SERVICE.to_string(),
            destination_isolate_name: QUALIFIED_OPAQUE_ISOLATE.to_string(),
            destination_publisher_id: QUALIFIED_OPAQUE_PUBLISHER.to_string(),
            destination_method_name: "OriginalUnary".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    interceptor.replace_with_interceptor(&mut unary_req, RequestType::Unary).await;
    let unary_meta = unary_req.control_plane_metadata.unwrap();
    assert_eq!(unary_meta.destination_operator_domain, QUALIFIED_RATIFIED_DOMAIN);
    assert_eq!(unary_meta.destination_service_name, QUALIFIED_RATIFIED_SERVICE);
    assert_eq!(unary_meta.destination_isolate_name, QUALIFIED_RATIFIED_ISOLATE);
    assert_eq!(unary_meta.destination_publisher_id, QUALIFIED_RATIFIED_PUBLISHER);
    assert_eq!(unary_meta.destination_method_name, UNARY);

    let mut stream_req = InvokeEzRequest {
        control_plane_metadata: Some(ControlPlaneMetadata {
            destination_operator_domain: QUALIFIED_OPAQUE_DOMAIN.to_string(),
            destination_service_name: QUALIFIED_OPAQUE_SERVICE.to_string(),
            destination_isolate_name: QUALIFIED_OPAQUE_ISOLATE.to_string(),
            destination_publisher_id: QUALIFIED_OPAQUE_PUBLISHER.to_string(),
            destination_method_name: "OriginalStreaming".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    interceptor.replace_with_interceptor(&mut stream_req, RequestType::Streaming).await;
    let stream_meta = stream_req.control_plane_metadata.unwrap();
    assert_eq!(stream_meta.destination_operator_domain, QUALIFIED_RATIFIED_DOMAIN);
    assert_eq!(stream_meta.destination_service_name, QUALIFIED_RATIFIED_SERVICE);
    assert_eq!(stream_meta.destination_isolate_name, QUALIFIED_RATIFIED_ISOLATE);
    assert_eq!(stream_meta.destination_publisher_id, QUALIFIED_RATIFIED_PUBLISHER);
    assert_eq!(stream_meta.destination_method_name, STREAMING);
}

#[tokio::test]
async fn test_replace_invoke_ez_request_qualifier_matching() {
    let interceptor =
        setup_interceptor_with_populated_mapper().await.expect("Failed to setup Interceptor");
    interceptor
        .add_interceptor(InterceptingServices {
            intercepting_operator_domain: OPAQUE_DOMAIN.to_string(),
            intercepting_service_name: OPAQUE_SERVICE.to_string(),
            interceptor_operator_domain: RATIFIED_INTERCEPTOR_DOMAIN.to_string(),
            interceptor_service_name: RATIFIED_INTERCEPTOR_SERVICE.to_string(),
            interceptor_method_for_unary: UNARY.to_string(),
            interceptor_method_for_streaming: STREAMING.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    interceptor
        .add_interceptor(InterceptingServices {
            intercepting_operator_domain: QUALIFIED_OPAQUE_DOMAIN.to_string(),
            intercepting_service_name: QUALIFIED_OPAQUE_SERVICE.to_string(),
            intercepting_isolate_name: QUALIFIED_OPAQUE_ISOLATE.to_string(),
            intercepting_publisher_id: QUALIFIED_OPAQUE_PUBLISHER.to_string(),
            interceptor_operator_domain: QUALIFIED_RATIFIED_DOMAIN.to_string(),
            interceptor_service_name: QUALIFIED_RATIFIED_SERVICE.to_string(),
            interceptor_isolate_name: QUALIFIED_RATIFIED_ISOLATE.to_string(),
            interceptor_publisher_id: QUALIFIED_RATIFIED_PUBLISHER.to_string(),
            interceptor_method_for_unary: UNARY.to_string(),
            interceptor_method_for_streaming: STREAMING.to_string(),
        })
        .await
        .unwrap();
    let mut fallback_req_a = InvokeEzRequest {
        control_plane_metadata: Some(ControlPlaneMetadata {
            destination_operator_domain: QUALIFIED_OPAQUE_DOMAIN.to_string(),
            destination_service_name: QUALIFIED_OPAQUE_SERVICE.to_string(),
            destination_method_name: "OrigA".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    interceptor.replace_with_interceptor(&mut fallback_req_a, RequestType::Unary).await;
    assert_eq!(
        fallback_req_a.control_plane_metadata.unwrap().destination_service_name,
        QUALIFIED_RATIFIED_SERVICE
    );

    let mut fallback_req_b = InvokeEzRequest {
        control_plane_metadata: Some(ControlPlaneMetadata {
            destination_operator_domain: OPAQUE_DOMAIN.to_string(),
            destination_service_name: OPAQUE_SERVICE.to_string(),
            destination_method_name: "OrigB".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    interceptor.replace_with_interceptor(&mut fallback_req_b, RequestType::Unary).await;
    assert_eq!(
        fallback_req_b.control_plane_metadata.unwrap().destination_service_name,
        RATIFIED_INTERCEPTOR_SERVICE
    );

    let mut mismatched_req = InvokeEzRequest {
        control_plane_metadata: Some(ControlPlaneMetadata {
            destination_operator_domain: QUALIFIED_OPAQUE_DOMAIN.to_string(),
            destination_service_name: QUALIFIED_OPAQUE_SERVICE.to_string(),
            destination_isolate_name: "different_isolate".to_string(),
            destination_method_name: "UnchangedMethod".to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    interceptor.replace_with_interceptor(&mut mismatched_req, RequestType::Unary).await;
    let meta = mismatched_req.control_plane_metadata.unwrap();
    assert_eq!(meta.destination_service_name, QUALIFIED_OPAQUE_SERVICE);
    assert_eq!(meta.destination_isolate_name, "different_isolate");
    assert_eq!(meta.destination_method_name, "UnchangedMethod");
}

#[test]
fn test_invoke_ez_request_targetable_without_metadata() {
    let empty_req = InvokeEzRequest::default();
    assert!(empty_req.operator_domain().is_empty());
    assert!(empty_req.service_name().is_empty());
    assert!(empty_req.isolate_name().is_empty());
    assert!(empty_req.publisher_id().is_empty());

    let mut req_domain = InvokeEzRequest::default();
    req_domain.set_operator_domain("dom.test".to_string());
    assert_eq!(req_domain.operator_domain(), "dom.test");
    let mut req_svc = InvokeEzRequest::default();
    req_svc.set_service_name("SvcTest".to_string());
    assert_eq!(req_svc.service_name(), "SvcTest");
    let mut req_method = InvokeEzRequest::default();
    req_method.set_method_name("MethodTest".to_string());
    assert_eq!(req_method.control_plane_metadata.unwrap().destination_method_name, "MethodTest");
    let mut req_iso = InvokeEzRequest::default();
    req_iso.set_isolate_name("IsoTest".to_string());
    assert_eq!(req_iso.isolate_name(), "IsoTest");
    let mut req_pub = InvokeEzRequest::default();
    req_pub.set_publisher_id("PubTest".to_string());
    assert_eq!(req_pub.publisher_id(), "PubTest");
}

#[tokio::test]
async fn test_v2_intercepts_by_full_address() {
    let interceptor = setup_v2_interceptor().await.expect("Interceptor should be set up");
    interceptor
        .add_interceptor(v2_intercepting_services())
        .await
        .expect("Rule with empty operator domains should be added");

    // EzPublicApi requests carry no isolate_name or publisher_id.
    for operator_domain in ["", NODE_OPERATOR_DOMAIN] {
        let mut call_request = CallRequest {
            operator_domain: operator_domain.to_string(),
            service_name: OPAQUE_SERVICE.to_string(),
            ..Default::default()
        };
        interceptor.replace_with_interceptor(&mut call_request, RequestType::Unary).await;
        assert_eq!(call_request.operator_domain, NODE_OPERATOR_DOMAIN);
        assert_eq!(call_request.service_name, RATIFIED_INTERCEPTOR_SERVICE);
        assert_eq!(call_request.isolate_name, QUALIFIED_RATIFIED_ISOLATE);
        assert_eq!(call_request.method_name, UNARY);
    }

    let invoke_ez_request = |isolate_name: &str| InvokeEzRequest {
        control_plane_metadata: Some(ControlPlaneMetadata {
            destination_service_name: OPAQUE_SERVICE.to_string(),
            destination_isolate_name: isolate_name.to_string(),
            destination_publisher_id: QUALIFIED_OPAQUE_PUBLISHER.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut request = invoke_ez_request(QUALIFIED_OPAQUE_ISOLATE);
    interceptor.replace_with_interceptor(&mut request, RequestType::Streaming).await;
    assert_eq!(request.operator_domain(), NODE_OPERATOR_DOMAIN);
    assert_eq!(request.service_name(), RATIFIED_INTERCEPTOR_SERVICE);
    assert_eq!(request.isolate_name(), QUALIFIED_RATIFIED_ISOLATE);
    assert_eq!(request.publisher_id(), QUALIFIED_RATIFIED_PUBLISHER);
    assert_eq!(request.control_plane_metadata.unwrap().destination_method_name, STREAMING);

    // The same service of another Isolate is not intercepted.
    let mut request = invoke_ez_request(OTHER_OPAQUE_ISOLATE);
    interceptor.replace_with_interceptor(&mut request, RequestType::Streaming).await;
    assert_eq!(request.service_name(), OPAQUE_SERVICE);
    assert_eq!(request.isolate_name(), OTHER_OPAQUE_ISOLATE);
}

#[tokio::test]
async fn test_v2_add_interceptor_requires_registered_addresses() {
    let interceptor = setup_v2_interceptor().await.expect("Interceptor should be set up");

    for (interceptor_info, expected_error) in [
        (
            InterceptingServices {
                interceptor_isolate_name: String::new(),
                interceptor_publisher_id: String::new(),
                ..v2_intercepting_services()
            },
            "Unrecognized Ratified Service provided in InterceptingServices",
        ),
        (
            InterceptingServices {
                intercepting_isolate_name: String::new(),
                intercepting_publisher_id: String::new(),
                ..v2_intercepting_services()
            },
            "Unrecognized service",
        ),
        (
            InterceptingServices {
                intercepting_operator_domain: "EXTERNAL_SERVICE".to_string(),
                intercepting_isolate_name: String::new(),
                intercepting_publisher_id: String::new(),
                ..v2_intercepting_services()
            },
            "Unrecognized service",
        ),
    ] {
        let err = interceptor
            .add_interceptor(interceptor_info)
            .await
            .expect_err("Rule with an unregistered address should be rejected");
        assert!(format!("{err:#}").contains(expected_error), "{err:#}");
    }
}

async fn setup_interceptor_with_populated_mapper() -> Result<Interceptor> {
    let mapper = IsolateServiceMapper::default();
    mapper
        .new_binary_index(
            vec![IsolateServiceInfo {
                operator_domain: OPAQUE_DOMAIN.to_string(),
                service_name: OPAQUE_SERVICE.to_string(),
                ..Default::default()
            }],
            false, // is_ratified
            "publisher_id".to_string(),
            "isolate_name".to_string(),
        )
        .await?;
    mapper
        .new_binary_index(
            vec![IsolateServiceInfo {
                operator_domain: RATIFIED_INTERCEPTOR_DOMAIN.to_string(),
                service_name: RATIFIED_INTERCEPTOR_SERVICE.to_string(),
                ..Default::default()
            }],
            true, // is_ratified
            "ratified_publisher_id".to_string(),
            "ratified_isolate_name".to_string(),
        )
        .await?;
    mapper
        .new_binary_index(
            vec![IsolateServiceInfo {
                operator_domain: ANOTHER_RATIFIED_DOMAIN.to_string(),
                service_name: ANOTHER_RATIFIED_SERVICE.to_string(),
                ..Default::default()
            }],
            true, // is_ratified
            "another_publisher_id".to_string(),
            "another_isolate_name".to_string(),
        )
        .await?;
    mapper
        .new_binary_index(
            vec![IsolateServiceInfo {
                operator_domain: "qualified.opaque.domain".to_string(),
                service_name: "QualifiedOpaqueService".to_string(),
                isolate_name: "opaque_iso".to_string(),
                publisher_id: "opaque_pub".to_string(),
            }],
            false, // is_ratified
            "opaque_pub".to_string(),
            "opaque_iso".to_string(),
        )
        .await?;
    mapper
        .new_binary_index(
            vec![IsolateServiceInfo {
                operator_domain: "qualified.ratified.domain".to_string(),
                service_name: "QualifiedRatifiedService".to_string(),
                isolate_name: "ratified_iso".to_string(),
                publisher_id: "ratified_pub".to_string(),
            }],
            true, // is_ratified
            "ratified_pub".to_string(),
            "ratified_iso".to_string(),
        )
        .await?;

    Ok(Interceptor::new(mapper))
}

/// Manifest v2 mapper with two Opaque Isolates serving `OPAQUE_SERVICE` and a Ratified Isolate.
async fn setup_v2_interceptor() -> Result<Interceptor> {
    let isolate_service_mapper = IsolateServiceMapper::default();
    isolate_service_mapper.set_node_operator_domain(NODE_OPERATOR_DOMAIN.to_string())?;
    for (service_name, isolate_name, publisher_id, is_ratified) in [
        (OPAQUE_SERVICE, QUALIFIED_OPAQUE_ISOLATE, QUALIFIED_OPAQUE_PUBLISHER, false),
        (OPAQUE_SERVICE, OTHER_OPAQUE_ISOLATE, QUALIFIED_OPAQUE_PUBLISHER, false),
        (
            RATIFIED_INTERCEPTOR_SERVICE,
            QUALIFIED_RATIFIED_ISOLATE,
            QUALIFIED_RATIFIED_PUBLISHER,
            true,
        ),
    ] {
        isolate_service_mapper
            .new_binary_index(
                vec![IsolateServiceInfo {
                    operator_domain: NODE_OPERATOR_DOMAIN.to_string(),
                    service_name: service_name.to_string(),
                    isolate_name: isolate_name.to_string(),
                    publisher_id: publisher_id.to_string(),
                }],
                is_ratified,
                publisher_id.to_string(),
                isolate_name.to_string(),
            )
            .await?;
    }
    Ok(Interceptor::new(isolate_service_mapper))
}

fn v2_intercepting_services() -> InterceptingServices {
    InterceptingServices {
        intercepting_service_name: OPAQUE_SERVICE.to_string(),
        intercepting_isolate_name: QUALIFIED_OPAQUE_ISOLATE.to_string(),
        intercepting_publisher_id: QUALIFIED_OPAQUE_PUBLISHER.to_string(),
        interceptor_service_name: RATIFIED_INTERCEPTOR_SERVICE.to_string(),
        interceptor_isolate_name: QUALIFIED_RATIFIED_ISOLATE.to_string(),
        interceptor_publisher_id: QUALIFIED_RATIFIED_PUBLISHER.to_string(),
        interceptor_method_for_unary: UNARY.to_string(),
        interceptor_method_for_streaming: STREAMING.to_string(),
        ..Default::default()
    }
}
