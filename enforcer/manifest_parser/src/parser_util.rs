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

use anyhow::{ensure, Context, Result};
use binary_manifest_proto::enforcer::v2::{binary_manifest, BinaryManifest, IsolateDigest};
use common_proto::enforcer::v2::IsolateType;
use ez_backend_dependencies_proto::enforcer::v2::ez_backend_dependency::RouteType as RouteTypeV2;
use ez_backend_dependencies_proto::enforcer::v2::EzBackendDependency as EzBackendDependencyV2;
use ez_service_spec_proto::enforcer::v2::EzServiceSpec as EzServiceSpecV2;
use intercepting_services_proto::enforcer::v2::InterceptingServices as InterceptingServicesV2;
use isolate_metrics_policy_proto::enforcer::v2::IsolateMetricsPolicy as IsolateMetricsPolicyV2;
use manifest_proto::enforcer::v1::{
    AllowedMetric, EzBackendDependency, EzMethodSpec, EzServiceSpec, InterceptingServices,
    IsolateMetricsPolicy,
};
use prost_reflect::prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage};
use serde_json::de::Deserializer;

use super::{IsolateKind, ParsedIsolate};

/// Generic helper to deserialize a JSON string into a protobuf message.
pub(crate) fn parse_proto_message<T: Message + Default>(
    pool: &DescriptorPool,
    message_name: &str,
    json_string: &str,
) -> Result<T> {
    let message_descriptor = pool
        .get_message_by_name(message_name)
        .with_context(|| format!("Couldn't find message descriptor for {message_name}"))?;
    let mut deserializer = Deserializer::from_str(json_string);
    let dynamic_message = DynamicMessage::deserialize(message_descriptor, &mut deserializer)
        .with_context(|| format!("couldn't parse {message_name}"))?;
    dynamic_message.transcode_to().with_context(|| format!("couldn't transcode {message_name}"))
}

/// Converts a BinaryManifest of any kind into a normalized [`ParsedIsolate`].
impl TryFrom<BinaryManifest> for ParsedIsolate {
    type Error = anyhow::Error;

    fn try_from(manifest: BinaryManifest) -> Result<Self> {
        let (isolate_name, publisher_id) = extract_isolate_identity(manifest.isolate_type)?;
        ensure!(
            !manifest.binary_filename.is_empty(),
            "binary_filename cannot be empty in BinaryManifest"
        );
        // EZ_ prefix variables are reserved as they are set by the Enforcer.
        ensure!(
            !manifest.environment_variables.iter().any(|e| e.starts_with("EZ_")),
            "environment_variables in BinaryManifest cannot start with the reserved EZ_ prefix"
        );
        let isolate_kind = manifest.isolate_kind.context("isolate_kind must be specified")?;
        let (package_filename, metrics_policy, kind) = match isolate_kind {
            // The Setup Isolate runs as a Ratified Isolate.
            binary_manifest::IsolateKind::SetupControls(setup) => {
                ensure!(
                    !setup.package_filename.is_empty(),
                    "package_filename cannot be empty in SetupControls"
                );
                let kind = IsolateKind::Ratified { services_to_intercept: vec![] };
                (setup.package_filename, None, kind)
            }
            binary_manifest::IsolateKind::RatifiedControls(ratified) => {
                validate_isolate_digest(manifest.isolate_digest.as_ref())?;
                let kind = IsolateKind::Ratified {
                    services_to_intercept: convert_intercepting_services_v2_to_v1(
                        ratified.services_to_intercept,
                    )?,
                };
                (String::new(), ratified.metrics_policy, kind)
            }
            binary_manifest::IsolateKind::OpaqueControls(opaque) => {
                validate_isolate_digest(manifest.isolate_digest.as_ref())?;
                let kind = IsolateKind::Opaque { allowed_overrides: opaque.allowed_overrides };
                (String::new(), opaque.metrics_policy, kind)
            }
        };

        Ok(ParsedIsolate {
            isolate_name,
            publisher_id,
            // Empty for workload Isolates, whose packages arrive later through LoadIsolates.
            package_filename,
            // Set from IsolateStartupParameters.
            number_of_isolates: 0,
            binary_filename: manifest.binary_filename,
            command_line_arguments: manifest.command_line_arguments,
            environment_variables: manifest.environment_variables,
            service_specs: convert_service_specs_v2_to_v1(manifest.service_specs)?,
            ez_backend_dependencies: convert_backend_dependencies_v2_to_v1(
                manifest.ez_backend_dependencies,
            )?,
            metrics_policy: metrics_policy.map(convert_metrics_policy_v2_to_v1),
            kind,
        })
    }
}

/// Requires an `isolate_digest` whose `package_sha256` is a lowercase hex SHA-256 digest.
pub fn validate_isolate_digest(isolate_digest: Option<&IsolateDigest>) -> Result<()> {
    let digest = &isolate_digest
        .context("isolate_digest is required for Ratified and Opaque Isolates")?
        .package_sha256;
    ensure!(
        digest.len() == 64 && digest.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "isolate_digest.package_sha256 must be a lowercase hex-encoded SHA-256 digest, got \
         '{digest}'"
    );
    Ok(())
}

fn convert_service_specs_v2_to_v1(specs: Vec<EzServiceSpecV2>) -> Result<Vec<EzServiceSpec>> {
    let mut out = Vec::with_capacity(specs.len());
    for s in specs {
        ensure!(!s.service_name.is_empty(), "service_name cannot be empty in EzServiceSpec");
        let mut method_specs = Vec::with_capacity(s.method_specs.len());
        for m in s.method_specs {
            ensure!(!m.method_name.is_empty(), "method_name cannot be empty in EzMethodSpec");
            method_specs.push(EzMethodSpec {
                method_name: m.method_name,
                input_scope_types: m.input_scope_types,
                output_scope_types: m.output_scope_types,
            });
        }
        out.push(EzServiceSpec { service_name: s.service_name, method_specs });
    }
    Ok(out)
}

fn convert_backend_dependencies_v2_to_v1(
    deps: Vec<EzBackendDependencyV2>,
) -> Result<Vec<EzBackendDependency>> {
    let mut out = Vec::with_capacity(deps.len());
    for d in deps {
        ensure!(!d.service_name.is_empty(), "service_name cannot be empty in EzBackendDependency");
        ensure!(!d.method_name.is_empty(), "method_name cannot be empty in EzBackendDependency");
        ensure!(
            d.route_type() != RouteTypeV2::Unspecified,
            "route_type must be specified in EzBackendDependency"
        );
        if d.route_type() == RouteTypeV2::External {
            ensure!(
                !d.operator_domain.is_empty(),
                "operator_domain cannot be empty in ROUTE_TYPE_EXTERNAL EzBackendDependency"
            );
        }
        out.push(EzBackendDependency {
            operator_domain: d.operator_domain,
            publisher_id: d.publisher_id,
            isolate_name: d.isolate_name,
            service_name: d.service_name,
            method_name: d.method_name,
            route_type: d.route_type,
            target_label: d.target_label,
        });
    }
    Ok(out)
}

fn convert_intercepting_services_v2_to_v1(
    intercepts: Vec<InterceptingServicesV2>,
) -> Result<Vec<InterceptingServices>> {
    let mut out = Vec::with_capacity(intercepts.len());
    for i in intercepts {
        ensure!(
            !i.intercepting_service_name.is_empty(),
            "intercepting_service_name cannot be empty in InterceptingServices"
        );
        ensure!(
            !i.interceptor_service_name.is_empty(),
            "interceptor_service_name cannot be empty in InterceptingServices"
        );
        out.push(InterceptingServices {
            intercepting_operator_domain: i.intercepting_operator_domain,
            intercepting_publisher_id: i.intercepting_publisher_id,
            intercepting_isolate_name: i.intercepting_isolate_name,
            intercepting_service_name: i.intercepting_service_name,
            interceptor_operator_domain: i.interceptor_operator_domain,
            interceptor_publisher_id: i.interceptor_publisher_id,
            interceptor_isolate_name: i.interceptor_isolate_name,
            interceptor_service_name: i.interceptor_service_name,
            interceptor_method_for_unary: i.interceptor_method_for_unary,
            interceptor_method_for_streaming: i.interceptor_method_for_streaming,
        });
    }
    Ok(out)
}

fn convert_metrics_policy_v2_to_v1(policy: IsolateMetricsPolicyV2) -> IsolateMetricsPolicy {
    IsolateMetricsPolicy {
        allowed_metrics: policy
            .allowed_metrics
            .into_iter()
            .map(|m| AllowedMetric {
                name: m.name,
                r#type: m.r#type,
                allowed_attributes: m.allowed_attributes,
            })
            .collect(),
    }
}

fn extract_isolate_identity(isolate_type: Option<IsolateType>) -> Result<(String, String)> {
    let it = isolate_type.context("isolate_type must be specified")?;
    ensure!(!it.isolate_name.is_empty(), "isolate_name cannot be empty in isolate_type");
    ensure!(!it.publisher_id.is_empty(), "publisher_id cannot be empty in isolate_type");
    Ok((it.isolate_name, it.publisher_id))
}
