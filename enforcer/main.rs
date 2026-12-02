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

use anyhow::Context;
use clap::Parser;
use container_custom::ContainerCustom;
use container_manager::{ContainerManager, ContainerManagerArgs, ManifestSource};
use container_manager_requester::ContainerManagerRequester;
use data_scope::manifest_validator::ManifestValidator;
use data_scope::requester::DataScopeRequester;
#[cfg(feature = "debug")]
use diagnostics::{EnforcerDiagnosticService, EnforcerPprofService, TokioDiagnosticService};
#[cfg(feature = "debug")]
use diagnostics_proto::enforcer::diagnostics::v1::diagnostic_service_server::DiagnosticServiceServer;
use external_proxy_connector::{ExternalProxyChannel, ExternalProxyConnector};
use ez_service_proto::enforcer::v1::ez_public_api_server::EzPublicApiServer;
use fileshare_manager::FileshareManager;
use health_manager::HealthManager;
use inbound_ez_to_ez_handler::InboundEzToEzHandler;
use interceptor::Interceptor;
use isolate_ez_service_manager::{IsolateEzServiceManager, IsolateEzServiceManagerDependencies};
use isolate_service_mapper::IsolateServiceMapper;
use junction::{IsolateJunction, IsolateJunctionArgs};
use logging::logger;
use manifest_parser::v1::parse_isolate_runtime_configs;
use metrics::setup_otel_metrics;
use node_bootstrap::{
    NodeBootstrapV1, NodeBootstrapV1Config, NodeBootstrapV2, NodeBootstrapV2Config,
};
use outbound_ez_to_ez_client::OutboundEzToEzClient;
use outbound_ez_to_ez_handler::OutboundEzToEzHandler;
use public_api::EzPublicApiService;
use shared_memory_manager::SharedMemManager;
use state_manager::IsolateStateManager;
use std::collections::HashMap;
use std::env;
use std::ffi::CStr;
use std::fs::OpenOptions;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
#[cfg(feature = "debug")]
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;

const PUBLIC_API_PORT_ENV_VAR: &str = "EZ_PUBLIC_API_PORT";
const ISOLATE_MNGR_REQUEST_CHANNEL_SIZE: usize = 1024;

#[derive(Parser, Debug)]
#[command(version = version::VERSION, about)]
struct EnforcerInputs {
    /// Path to EZ Manifest Json file representing EzManifest proto
    #[arg(short = 'm', long, required_unless_present = "use_manifest_v2")]
    manifest_path: Option<String>,
    /// Network host to listen on
    #[arg(short = 'a', long, default_value = "[::1]")]
    host: String,
    /// Port to listen on (overridden by EZ_PUBLIC_API_PORT env variable if set)
    #[arg(short = 'p', long, default_value_t = 53459)]
    port: u64,
    /// OTel Safe collector endpoint
    #[arg(long)]
    otel_safe_endpoint: Option<String>,
    /// OTel Unsafe collector endpoint
    #[arg(long)]
    otel_unsafe_endpoint: Option<String>,
    /// OTel traces endpoint
    #[arg(long)]
    otel_traces_endpoint: Option<String>,
    /// Disable metrics filtering for debugging
    #[arg(long, default_value_t = false)]
    disable_metrics_filtering: bool,
    /// Port for tokio-console to listen on.
    #[arg(long)]
    console_subscriber_port: Option<u16>,
    /// Bind mount for all Isolates
    #[arg(
        short = 'b',
        long,
        help = "Bind mount for all isolates with format 'host_path:isolate_path'. This may be replaced in the future."
    )]
    common_bind_mount: Vec<String>,
    #[arg(
        long,
        default_value_t = 0,
        help = "Threshold for retiring an isolate after sensitive sessions. A value of 0 means the isolate will never be retired. To be deprecated in the future. "
    )]
    sensitive_session_threshold: u64,
    #[arg(
        long,
        required = false,
        help = "Proxy address for outbound requests from EZ. Supports both UDS and network addresses. This should be a fully qualified gRPC URI."
    )]
    ez_to_external_address: Option<String>,
    #[arg(
        long,
        required = false,
        help = "UDS address for inbound requests from external (non-EZ) services. Must start with 'unix:'. If set, the 'port' flag is ignored."
    )]
    external_to_ez_address: Option<String>,
    #[arg(
        long,
        required = false,
        help = "UDS address for the inbound EZ-to-EZ service to listen on. Must start with 'unix:'."
    )]
    ez_to_ez_inbound_address: Option<String>,
    #[arg(
        long,
        required = false,
        help = "UDS address for the outbound handler to communicate with proxy for EZ-to-EZ service. Must start with 'unix:'."
    )]
    ez_to_ez_outbound_address: Option<String>,
    // Note: all services running in an EZ instance will use the same PublicApi
    // and IsolateEzBridge channels, set this value according to the largest
    // expected message size for all services in your EZ instance
    #[arg(
        short = 'd',
        long,
        default_value_t = 4 * 1024 * 1024, // 4MiB
        help = "Maximum expected message size in bytes for all services running in this EZ instance"
    )]
    max_decoding_message_size: usize,
    #[arg(
        long,
        help = "Sets the container arguments of selected isolates. Expect JSON format. See enforcer/ez_manifest.proto:IsolateRuntimeConfigs for details",
        default_value = ""
    )]
    isolate_runtime_configs: String,
    #[arg(
        long,
        default_value_t = 10,
        help = "Interval in seconds for the HealthManager to check isolates. A value of 0 means the health manager is disabled."
    )]
    health_manager_interval_secs: u64,
    #[arg(
        long,
        default_value_t = false,
        help = "Enables mTLS for EZ-to-EZ communication. If true, the enforcer will attempt to establish a connection to the EzMtlsService. mTLS is required for EZ-to-EZ communication. This flag will be eventually deprecated as mTLS would be the default EZ-to-EZ communication method."
    )]
    enable_mtls: bool,

    #[arg(long, help = "Proxy UDS from where Enforcer can get its certs.")]
    mtls_control_plane_uds_path: Option<String>,

    #[arg(
        long,
        help = "To be removed after CA integration is finished: Path to the mTLS leaf private key."
    )]
    mtls_key_path: Option<String>,

    #[arg(
        long,
        help = "To be removed after CA integration is finished: Path to the mTLS leaf CSR."
    )]
    mtls_leaf_csr_path: Option<String>,

    #[arg(
        long,
        default_value_t = false,
        help = "Obtain the EZ-to-EZ mTLS certificate from a remote service through the Setup Isolate instead of \
                reading the pre-provisioned key and CSR from disk. The key pair and CSR are \
                generated in Enforcer memory, and --mtls_key_path/--mtls_leaf_csr_path are \
                ignored. Requires --enable_mtls, a non-empty --operator_role, and a Setup Isolate."
    )]
    enable_tls_cert_remote_fetch: bool,

    #[arg(
        long,
        default_value_t = 5,
        help = "Timeout in seconds for the inbound EZ-to-EZ TLS handshake."
    )]
    ez_to_ez_handshake_timeout_secs: u64,

    #[arg(
        long,
        default_value_t = 10,
        help = "Maximum concurrent TLS handshakes for the inbound EZ-to-EZ server."
    )]
    ez_to_ez_max_concurrent_handshakes: usize,

    #[arg(
        long,
        default_value_t = true,
        default_missing_value = "true",
        num_args = 0..=1,
        require_equals = true,
        action = clap::ArgAction::Set,
        help = "Creates a new outbound TLS channel for each unary and streaming EZ-to-EZ call \
                so that unary requests and stream connects/reconnects perform a fresh TLS \
                handshake and load-balance across peers."
    )]
    ez_to_ez_per_unary_tls: bool,

    #[arg(
        long,
        help = "Initial maximum number of locally initiated HTTP/2 send streams allowed on \
                outbound EZ-to-EZ TLS channels before receiving the server's initial HTTP/2 \
                SETTINGS frame. Setting this to 0 holds outbound request HEADERS/DATA frames \
                until server SETTINGS arrives. Uses hyper's default when unset."
    )]
    ez_http2_initial_max_send_streams: Option<usize>,

    // SPIFFE ID follows the SPIFFE SPEC https://spiffe.io/docs/latest/spiffe-specs/spiffe-id/#2-spiffe-identity
    // Example: spiffe://prod.google.com.tca.staging.aws.pcit.goog/operator/prod.google.com/prober-staging/publisher/google.com/pcit-release-bot/workload/attestation-verification-service-prober-staging
    #[arg(
        long,
        value_delimiter = ',',
        help = "Allowlist of peer node SPIFFE IDs permitted for EZ-to-EZ mTLS communication."
    )]
    allowlisted_peer_node_spiffe_id: Vec<String>,

    #[arg(
        long,
        default_value_t = false,
        help = "If true, the container will run as an unprivileged user (UID 1000)."
    )]
    run_isolate_as_unprivileged: bool,

    #[arg(
        long,
        default_value_t = false,
        help = "Enable syscall filtering for Isolates. Note: This argument will be deprecated in the future as syscall filtering will be enabled by default for all workloads."
    )]
    enable_syscall_filtering: bool,

    #[arg(
        long,
        default_value_t = 1.0 / ((1_u32 << 17) as f64),
        help = "Sampler probability for traces."
    )]
    pub sampler_probability: f64,
    #[arg(long, default_value_t = 0, help = "Number of SHM slots for the slab pool.")]
    shm_num_slots: u64,
    #[arg(long, default_value_t = 0, help = "Size of each SHM slot in bytes.")]
    shm_slot_size: u64,
    #[arg(
        long,
        default_value_t = 100 * 1024 * 1024,
        help = "Payload threshold (bytes), below which messages will be sent via standard gRPC instead of SHM"
    )]
    shm_payload_threshold: u64,
    // TODO(b/473069123): Remove this argument once it's completely deprecated.
    #[arg(
        long,
        default_value = "",
        help = "Manifest v1 only: operator role to be provided to all isolates as EZ_OPERATOR_ROLE. With --use-manifest-v2 it is fetched from EzManagementService instead."
    )]
    operator_role: String,
    #[arg(
        long,
        default_value_t = false,
        help = "Enable parsing EZ Manifest v2 schemas. Note: This argument will be deprecated in the future when v2 manifests become the default."
    )]
    pub use_manifest_v2: bool,
    #[arg(long, help = "Path to the Setup Isolate's BinaryManifest JSON file (v2)")]
    pub setup_isolate_manifest_path: Option<String>,
    #[arg(
        long,
        required = false,
        help = "Address of the EzManagementService used to dynamically load Isolate manifests and packages. Supports both UDS ('unix:' prefixed) and network addresses. Required when use_manifest_v2 is true."
    )]
    pub ez_management_address: Option<String>,
    #[arg(
        long,
        default_value_t = false,
        help = "Manifest v2 only, for manual testing and SUTs: load Opaque and Ratified \
                BinaryManifests (but not the Setup Isolate) without endorsement validation, even \
                if they have endorsements, and their packages without the package digest check. \
                Ignored in all builds except enforcer_debug."
    )]
    pub skip_endorsement_check: bool,
}

enum Endpoint {
    Tcp(SocketAddr),
    Unix(PathBuf),
}

fn main() -> anyhow::Result<()> {
    setup_namespace()?;
    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(async {
        let enforcer_inputs = EnforcerInputs::parse();
        logger::setup_logging()?;

        // TODO(b/542198933): This flag affects both Opaque and Ratified Isolates today.
        // In the future, it may be applied to just Opaque Isolates.
        if enforcer_inputs.enable_syscall_filtering {
            container_custom::seccomp::pre_initialize_default_profile();
        }

        let _otel_providers = setup_otel_metrics(
            enforcer_inputs.otel_safe_endpoint.clone(),
            enforcer_inputs.otel_unsafe_endpoint.clone(),
        )
        .await
        .map_err(|e| {
            log::error!("FATAL: Failed to initialize OTel metrics: {:?}", e);
            e
        })?;

        #[cfg(not(feature = "debug"))]
        let console_subscriber_port: Option<u16> = None;
        #[cfg(feature = "debug")]
        let console_subscriber_port = enforcer_inputs.console_subscriber_port;

        // Distributed traces are not mediated by the enforcer the way metrics
        // are: isolates export OTLP spans straight to a launcher-owned
        // collector that lives outside the attested boundary, and several span
        // attributes can carry request-scoped data. Until an enforcer-side
        // trace receiver with a per-isolate trace policy exists, production
        // optimized builds ignore the endpoint entirely, so no span can leave
        // the node regardless of how the launcher is configured. Debug builds
        // keep tracing available for development.
        #[cfg(not(feature = "debug"))]
        let otel_traces_endpoint: Option<String> = {
            if enforcer_inputs.otel_traces_endpoint.is_some() {
                log::warn!(
                    "--otel-traces-endpoint is ignored in production optimized builds. Tracing \
                     remains disabled and no traces socket is mounted into isolates."
                );
            }
            None
        };

        #[cfg(feature = "debug")]
        let otel_traces_endpoint = enforcer_inputs.otel_traces_endpoint.clone();

        let _otel_traces = traces::setup_telemetry(
            traces::ENFORCER_SERVICE_NAME,
            &otel_traces_endpoint,
            &console_subscriber_port,
            enforcer_inputs.sampler_probability,
        )
        .await?;

        #[cfg(not(feature = "debug"))]
        if enforcer_inputs.console_subscriber_port.is_some() {
            tracing::warn!("--console_subscriber_port is ignored in production optimized builds. DiagnosticService and tokio-console remain strictly disabled.");
        }

        let data_scope_requester =
            DataScopeRequester::new(enforcer_inputs.sensitive_session_threshold);
        let isolate_service_mapper = IsolateServiceMapper::default();
        let interceptor: Interceptor = Interceptor::new(isolate_service_mapper.clone());
        let manifest_validator = ManifestValidator::default();

        let (container_manager_request_tx, container_manager_request_rx) =
            tokio::sync::mpsc::channel(ISOLATE_MNGR_REQUEST_CHANNEL_SIZE);
        let container_manager_requester =
            ContainerManagerRequester::new(container_manager_request_tx);

        let isolate_state_manager = IsolateStateManager::new(
            data_scope_requester.clone(),
            container_manager_requester.clone(),
        );
        let shared_memory_manager = SharedMemManager::new(
            container_manager_requester.clone(),
            enforcer_inputs.shm_num_slots,
            enforcer_inputs.shm_slot_size,
        );
        let fileshare_manager = FileshareManager::new(container_manager_requester.clone());
        let isolate_junction = IsolateJunction::new(IsolateJunctionArgs {
            data_scope_requester: data_scope_requester.clone(),
            isolate_service_mapper: isolate_service_mapper.clone(),
            shared_mem_manager: shared_memory_manager.clone(),
            fileshare_manager: fileshare_manager.clone(),
            state_manager: isolate_state_manager.clone(),
            manifest_validator: manifest_validator.clone(),
            shm_payload_threshold: enforcer_inputs.shm_payload_threshold,
            max_decoding_message_size: enforcer_inputs.max_decoding_message_size,
        });

        let health_manager = HealthManager::new(
            isolate_state_manager.clone(),
            container_manager_requester.clone(),
            isolate_service_mapper.clone(),
            data_scope_requester.clone(),
        );

        let max_decoding_message_size = enforcer_inputs.max_decoding_message_size;

        // Start Public API server in background
        let ez_public_api = EzPublicApiService::new(
            Box::new(isolate_junction.clone()),
            interceptor.clone(),
            health_manager.clone(),
        )
        .await;

        #[cfg(feature = "debug")]
        let diagnostics_service = if let Some(port) = console_subscriber_port {
            let console_helper_endpoint = format!(
                "http://[{}]:{}",
                std::net::Ipv6Addr::LOCALHOST,
                port
            );
            let console_helper =
                Arc::new(console_helper::ConsoleHelperService::new(console_helper_endpoint));
            Some(EnforcerDiagnosticService::new(
                EnforcerPprofService::new(),
                TokioDiagnosticService::new(console_helper),
            ))
        } else {
            None
        };

        let socket_addr_str = enforcer_inputs.external_to_ez_address.unwrap_or_else(|| {
            let host = enforcer_inputs.host;
            let port =
                env::var(PUBLIC_API_PORT_ENV_VAR).unwrap_or(enforcer_inputs.port.to_string());
            format!("{host}:{port}")
        });

        let public_api_handle = tokio::spawn(async move {
            launch_ez_public_api_server(
                ez_public_api,
                #[cfg(feature = "debug")]
                diagnostics_service,
                &socket_addr_str,
                max_decoding_message_size,
            )
            .await;
        });

        let external_proxy_connector: Option<Box<dyn ExternalProxyChannel>> =
            if let Some(proxy_address) = enforcer_inputs.ez_to_external_address {
                Some(Box::new(
                    ExternalProxyConnector::new(proxy_address, max_decoding_message_size).await?,
                ))
            } else {
                None
            };

        let ez_to_ez_outbound_handler: Option<Box<dyn OutboundEzToEzClient>> =
            if let Some(ez_to_ez_outbound_address) = enforcer_inputs.ez_to_ez_outbound_address {
                Some(Box::new(
                    OutboundEzToEzHandler::new(
                        ez_to_ez_outbound_address,
                        metrics::ez_to_ez_outbound::EzToEzOutboundMetrics::default(),
                        // TODO(535256367): remove this default once TLS cert loading is moved to
                        // setup_isolate.
                        /* tls_config= */ None,
                        /* expect_tls_config= */ enforcer_inputs.enable_mtls,
                        enforcer_inputs.ez_to_ez_per_unary_tls,
                        max_decoding_message_size,
                    )
                    .await?
                    .with_http2_initial_max_send_streams(
                        enforcer_inputs.ez_http2_initial_max_send_streams,
                    ),
                ))
            } else {
                None
            };

        #[cfg(not(feature = "debug"))]
        let disable_metrics_filtering = {
            if enforcer_inputs.disable_metrics_filtering {
                tracing::warn!("--disable_metrics_filtering=true is ignored in production optimized builds. Metrics filtering remains strictly enabled.");
            }
            false
        };

        #[cfg(feature = "debug")]
        let disable_metrics_filtering = enforcer_inputs.disable_metrics_filtering;

        let manager_deps = IsolateEzServiceManagerDependencies {
            isolate_junction: Box::new(isolate_junction.clone()),
            isolate_state_manager: isolate_state_manager.clone(),
            shared_memory_manager: shared_memory_manager.clone(),
            fileshare_manager: fileshare_manager.clone(),
            external_proxy_connector,
            isolate_service_mapper: isolate_service_mapper.clone(),
            manifest_validator: manifest_validator.clone(),
            data_scope_requester: data_scope_requester.clone(),
            ez_to_ez_outbound_handler: ez_to_ez_outbound_handler.clone(),
            max_decoding_message_size,
            interceptor: interceptor.clone(),
            otel_endpoint: enforcer_inputs.otel_safe_endpoint.clone(),
            disable_metrics_filtering,
            shm_payload_threshold: enforcer_inputs.shm_payload_threshold,
        };

        let isolate_ez_service_mngr = IsolateEzServiceManager::new(manager_deps);

        let manifest_source = if enforcer_inputs.use_manifest_v2 {
            let setup_path = enforcer_inputs.setup_isolate_manifest_path.context(
                "setup_isolate_manifest_path is required when use_manifest_v2 is true",
            )?;
            ManifestSource::V2 {
                setup_isolate_manifest_path: setup_path,
            }
        } else {
            let manifest_path = enforcer_inputs
                .manifest_path
                .context("manifest_path is required when use_manifest_v2 is false")?;
            ManifestSource::V1 { manifest_path }
        };

        let mut ez_to_ez_inbound = enforcer_inputs.ez_to_ez_inbound_address.map(|address| {
            (InboundEzToEzHandler::new(Box::new(isolate_junction.clone())), address)
        });

        // Only the debug flavor (enforcer_debug) enables the `test` feature; the `debug` feature
        // is also enabled in enforcer_perf.
        #[cfg(not(feature = "test"))]
        let skip_endorsement_check = {
            if enforcer_inputs.skip_endorsement_check {
                log::warn!(
                    "--skip-endorsement-check is ignored outside enforcer_debug. All \
                     BinaryManifests require valid endorsements."
                );
            }
            false
        };
        #[cfg(feature = "test")]
        let skip_endorsement_check = enforcer_inputs.skip_endorsement_check;

        let node_bootstrap = if enforcer_inputs.use_manifest_v2 {
            let ez_management_address = enforcer_inputs
                .ez_management_address
                .clone()
                .context("ez_management_address is required when use_manifest_v2 is true")?;
            anyhow::ensure!(
                enforcer_inputs.operator_role.is_empty(),
                "--operator-role must not be set with --use-manifest-v2; it is fetched via \
                 EzManagementService.FetchOperatorInfo"
            );
            Some(
                NodeBootstrapV2::new(
                    isolate_state_manager.clone(),
                    container_manager_requester.clone(),
                    ez_to_ez_outbound_handler.clone(),
                    ez_to_ez_inbound.take(),
                    NodeBootstrapV2Config {
                        ez_management_address,
                        max_decoding_message_size,
                        enable_mtls: enforcer_inputs.enable_mtls,
                        ez_to_ez_handshake_timeout: Duration::from_secs(
                            enforcer_inputs.ez_to_ez_handshake_timeout_secs,
                        ),
                        ez_to_ez_max_concurrent_handshakes: enforcer_inputs
                            .ez_to_ez_max_concurrent_handshakes,
                        allowed_peer_identities: enforcer_inputs
                            .allowlisted_peer_node_spiffe_id
                            .clone(),
                        skip_endorsement_check,
                    },
                )
                .await?,
            )
        } else {
            None
        };

        // operator_role is used by the Setup Isolate to request the EZ Node mTLS certificate.
        let (operator_role, operator_domain) = match &node_bootstrap {
            Some(node_bootstrap) => {
                let operator_info = node_bootstrap.fetch_operator_info().await?;
                (operator_info.operator_role, operator_info.operator_domain)
            }
            None => (enforcer_inputs.operator_role.clone(), String::new()),
        };
        let isolate_startup_parameters = match &node_bootstrap {
            Some(node_bootstrap) => node_bootstrap.fetch_isolate_startup_parameters().await?,
            None => HashMap::new(),
        };

        let container_manager_args = ContainerManagerArgs {
            isolate_junction: Box::new(isolate_junction.clone()),
            container_manager_request_rx,
            isolate_state_manager: isolate_state_manager.clone(),
            isolate_service_mapper,
            isolate_ez_service_mngr,
            manifest_validator,
            shared_mem_manager: shared_memory_manager,
            fileshare_manager,
            manifest_source,
            common_bind_mounts: enforcer_inputs.common_bind_mount.clone(),
            max_decoding_message_size,
            isolate_runtime_configs: parse_isolate_runtime_configs(
                &enforcer_inputs.isolate_runtime_configs,
            )
            .context("failed to parse isolate config configs")?,
            interceptor,
            otel_traces_endpoint: otel_traces_endpoint.clone(),
            run_isolate_as_unprivileged: enforcer_inputs.run_isolate_as_unprivileged,
            enable_syscall_filtering: enforcer_inputs.enable_syscall_filtering,
            shm_num_slots: enforcer_inputs.shm_num_slots,
            shm_slot_size: enforcer_inputs.shm_slot_size,
            shm_payload_threshold: enforcer_inputs.shm_payload_threshold,
            operator_role,
            operator_domain,
            isolate_startup_parameters,
        };

        let mut container_manager =
            ContainerManager::<ContainerCustom>::start(container_manager_args)
                .await
                .context("container manager failed")?;

        // With v2 manifests only the Setup Isolate is booted at startup, the rest of the Isolates are
        // loaded after the EZ Node has bootstrapped.
        if let Some(node_bootstrap) = node_bootstrap {
            tokio::spawn(async move {
                if let Err(e) = node_bootstrap.run().await {
                    log::error!("FATAL: EZ Node bootstrap failed: {:?}", e);
                }
            });
        } else {
            let node_bootstrap = NodeBootstrapV1::new(
                isolate_state_manager.clone(),
                container_manager_requester.clone(),
                ez_to_ez_outbound_handler.clone(),
                ez_to_ez_inbound,
                NodeBootstrapV1Config {
                    enable_mtls: enforcer_inputs.enable_mtls,
                    enable_tls_cert_remote_fetch: enforcer_inputs.enable_tls_cert_remote_fetch,
                    mtls_control_plane_uds_path: enforcer_inputs
                        .mtls_control_plane_uds_path
                        .clone(),
                    mtls_key_path: enforcer_inputs.mtls_key_path.clone(),
                    mtls_leaf_csr_path: enforcer_inputs.mtls_leaf_csr_path.clone(),
                    ez_to_ez_handshake_timeout: Duration::from_secs(
                        enforcer_inputs.ez_to_ez_handshake_timeout_secs,
                    ),
                    ez_to_ez_max_concurrent_handshakes: enforcer_inputs
                        .ez_to_ez_max_concurrent_handshakes,
                    max_decoding_message_size,
                    allowed_peer_identities: enforcer_inputs.allowlisted_peer_node_spiffe_id,
                },
            );
            node_bootstrap.run().await.context("EZ Node bootstrap failed")?;
        }

        if enforcer_inputs.health_manager_interval_secs > 0 {
            health_manager.run_in_background(tokio::time::Duration::from_secs(
                enforcer_inputs.health_manager_interval_secs,
            ));
        }

        // Clean-up when Enforcer receives SIGINT
        tokio::spawn(async move {
            if let Err(e) = tokio::signal::ctrl_c().await {
                log::error!("Could not add SIGINT handler: {e:?}");
                return;
            }
            log::info!("ctrl-c received! Cleaning-up...");
            container_manager.stop().await;
            std::process::exit(0); // Without this, Enforcer will never end.
        });

        let _ = public_api_handle.await;
        let _ = _otel_traces.shutdown();
        Ok::<_, anyhow::Error>(())
    })?;
    Ok(())
}

async fn launch_ez_public_api_server(
    ez_public_api: EzPublicApiService,
    #[cfg(feature = "debug")] diagnostics_service: Option<EnforcerDiagnosticService>,
    socket_addr_str: &str,
    max_decoding_message_size: usize,
) {
    let endpoint = if let Some(path_str) = socket_addr_str.strip_prefix("unix:") {
        Ok(Endpoint::Unix(PathBuf::from(path_str)))
    } else {
        socket_addr_str.parse().map(Endpoint::Tcp).map_err(|e| e.into())
    }
    .unwrap_or_else(|e: Box<dyn std::error::Error>| {
        panic!("Failed to parse PublicApi socket address '{socket_addr_str}': {e}")
    });

    let server_builder = Server::builder().add_service(
        EzPublicApiServer::new(ez_public_api).max_decoding_message_size(max_decoding_message_size),
    );

    #[cfg(feature = "debug")]
    let server_builder = if let Some(diag_service) = diagnostics_service {
        server_builder.add_service(DiagnosticServiceServer::new(diag_service))
    } else {
        server_builder
    };

    let result = match endpoint {
        Endpoint::Tcp(addr) => {
            log::info!("PublicApi Server listening on TCP: {}", addr);
            server_builder.serve(addr).await
        }
        Endpoint::Unix(path) => {
            // Remove the socket file if it already exists
            // This is crucial for UDS to avoid "address in use" errors on restart
            let _ = std::fs::remove_file(&path);

            log::info!("PublicApi Server listening on UDS: {}", path.display());

            let uds = UnixListener::bind(&path)
                .unwrap_or_else(|e| panic!("Failed to bind UDS at '{}': {}", path.display(), e));

            let uds_stream = UnixListenerStream::new(uds);
            server_builder.serve_with_incoming(uds_stream).await
        }
    };

    if result.is_err() {
        panic!("PublicApi Server launch failed {:?}", result.err());
    }
}

fn setup_namespace() -> anyhow::Result<()> {
    // Get the `uid` and `gid` of the process before creating a new user
    // namespace.
    let uid = users::get_current_uid();
    let gid = users::get_current_gid();

    // Create a new user, mount and cgroup namespaces.
    unsafe {
        let r = libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS | libc::CLONE_NEWCGROUP);
        if r != 0 {
            anyhow::bail!(
                "unshare failed: {:#?}",
                CStr::from_ptr(libc::strerror(*libc::__errno_location()))
            );
        }
    };

    // Disable `setgroups` is required to set {uid|gid} mappings.
    let mut file = OpenOptions::new().write(true).open("/proc/self/setgroups")?;
    file.write_all(b"deny")?;

    // Map uid 0 - root - to the uid running the program.
    let mut file = OpenOptions::new().write(true).open("/proc/self/uid_map")?;
    file.write_all(format!("0 {uid} 1").as_bytes())?;

    // Map gid 0 to the gid running the program.
    let mut file = OpenOptions::new().write(true).open("/proc/self/gid_map")?;
    file.write_all(format!("0 {gid} 1").as_bytes())?;

    Ok(())
}
