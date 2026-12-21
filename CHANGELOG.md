# Changelog

All notable changes to this project will be documented in this file. See [commit-and-tag-version](https://github.com/absolute-version/commit-and-tag-version) for commit guidelines.

## 0.41.0 (2026-12-21)

## 0.40.0 (2026-12-17)


### mTLS

* **mtls:** fail closed when peer SPIFFE allowlist is empty

## 0.39.0 (2026-12-09)


### EZ Policy Enforcer

* **enforcer:** end forked container children with _exit
* **enforcer:** remove logging from forked container children


### mTLS

* **mtls:** enforce fallback URI SAN for fallback-anchored peers
* **mtls:** omit unattested fallback anchors from inbound TLS acceptor

## 0.38.0 (2026-12-02)


### mTLS

* **mtls:** patch tonic 0.14.6 for ez_http2_initial_max_send_streams ([7b86565]( )), closes [grpc/grpc-rust#3079]( ) [grpc/grpc#44039]( )

## 0.37.0 (2026-12-01)


### EZ Policy Enforcer

* **enforcer:** export EZ_USE_MANIFEST_V2=true in Manifest v2
* **enforcer:** Route Manifest v2 calls by node operator domain

## 0.36.0 (2026-11-20)


### EZ Policy Enforcer

* **enforcer:** add target_label to routing protos
* **enforcer:** attach and forward target_label
* **enforcer:** Idempotent isolate state updates
* **enforcer:** include detailed cause in NotifyIsolateState error
* **enforcer:** Preserve read-only flag on bind remounts
* **enforcer:** register isolate before starting container
* **enforcer:** return UNAVAILABLE when isolate is not registered


### Documentation

* add gitlinks check to commit_creation skill
* clarify commit tag and footer formatting
* clarify role-account attribution in AGENTS.md
* point unary RPC TODOs in IsolateEzBridge to b/587103635
* use .versionrc.json for commit types/scopes
* use single branch for stacked Gerrit CLs

## 0.35.0 (2026-11-18)


### EZ Policy Enforcer

* **enforcer:** Add --skip-endorsement-check
* **enforcer:** Rename v2 startup override and isolate_kind fields

## 0.34.0 (2026-11-17)


### EZ Policy Enforcer

* **enforcer:** Apply BinaryManifest args, env, and overrides
* **enforcer:** inject isolate identity env vars
* **enforcer:** remove unwrap and expect in container and isolate
* **enforcer:** remove unwrap and expect in startup and health modules
* **enforcer:** remove unwrap in public_api, junction, and connectors


### mTLS

* **mtls:** support per-stream outbound TLS channel

## 0.33.0 (2026-11-11)


### EZ Policy Enforcer

* **enforcer:** Load workload Isolates from BundleManifest


### Documentation

* standardize agent instruction files on AGENTS.md

## 0.32.0 (2026-11-06)


### EZ Policy Enforcer

* **enforcer:** await setup pipes asynchronously in ContainerCustom
* **enforcer:** check status pipe before propagating PID pipe EOF
* **enforcer:** Improve pipe handling
* **enforcer:** log report.are_isolates_ready in HealthManager


### mTLS

* **mtls:** remove verify_depth restriction

## 0.31.0 (2026-11-05)


### EZ Policy Enforcer

* **enforcer:** Add version_label to v2 BinaryManifest
* **enforcer:** bind Isolate UDS listeners before spawning servers
* **enforcer:** unblock pending ready FIFO writer on server stop


### Gemini

* **gemini:** clarify blank-line and test rules


### mTLS

* **mtls:** implement spiffe id check

## 0.30.0 (2026-11-03)


### EZ Policy Enforcer

* **enforcer:** Add args and env vars to v2 BinaryManifest
* **enforcer:** add connect_tls_from_env helper
* **enforcer:** Add EzManifest and IsolateDigest protos
* **enforcer:** add per-unary TLS channel CLI flag


### Gemini

* **gemini:** Add atomic knowledge base rules for review agent
* **gemini:** document pre-commit argument flags and rustfmt aspects


### mTLS

* **mtls:** support per-unary outbound TLS channel


### Bug Fixes

* **ez_to_ez:** record outbound metrics for unary remote_invoke calls

## 0.29.0 (2026-10-28)


### EZ Policy Enforcer

* **enforcer:** Add BinaryManifest protos for Manifest v2
* **enforcer:** Fetch isolate startup parameters in Manifest v2
* **enforcer:** Fix ExponentialBackoff arguments in connect_tls
* **enforcer:** Ignore --otel-traces-endpoint in production builds
* **enforcer:** Mount the traces UDS only for Ratified Isolates
* **enforcer:** Parse BinaryManifest and boot Setup Isolate from it
* **enforcer:** sanitize publisher_id prefix for /dev/shm tempdir


### Gemini

* **gemini:** add coding and review rules to GEMINI.md
* **gemini:** Add review skills for microbenchmarks, perfgate, and kokoro
* **gemini:** Migrate idiomatic Rust guidance and review skill


### mTLS

* **mtls:** Add 10s timeout around tokio_boring::connect in UDS TLS
* **mtls:** add allowlisted_peer_node_spiffe_id CLI flag
* **mtls:** Fall back to default origin URI for BNS SNI in UDS TLS


### Bug Fixes

* **grpc_connector:** set HTTP/2 origin authority to SNI on UDS TLS
* **metrics:** use metric_name macro in EzToEzOutboundMetrics

## 0.28.0 (2026-10-15)


### EZ Policy Enforcer

* **enforcer:** Add ResetType to ResetIsolateRequest
* **enforcer:** Isolate unretiring in IsolateStateManager
* **enforcer:** resolve local service when operator_domain is empty
* **enforcer:** Run container checkpoint in blocking thread


### mTLS

* **mtls:** set ALPN h2 on TLS connector/acceptor


### Bug Fixes

* **grpc_connector:** set HTTP/2 origin authority to SNI on UDS TLS


### Documentation

* **enforcer:** Fix OperatorInfo comments

## 0.27.0 (2026-10-06)


### EZ Policy Enforcer

* **enforcer:** Add data scope to share creation requests
* **enforcer:** Add FetchIsolateStartupParameters RPC
* **enforcer:** Add FetchOperatorInfo RPC
* **enforcer:** Allow cross-replica calls with destination_ez_instance_id
* **enforcer:** Fetch OperatorInfo at startup
* **enforcer:** remove Arc SetupIsolateClient wrap
* **enforcer:** restrictive mount flags on operator & telemetry mounts
* **enforcer:** Use declared data scope when mounting shares
* **enforcer:** Validate receiver data scope before mounting shares
* **enforcer:** Validate wire-supplied ShmSlotReference in ShmSlabPool


### mTLS

* **mtls:** add in-memory EC P-256 key and CSR generation
* **mtls:** add mTLS remote cert integration
* **mtls:** await setup isolate on remote cert
* **mtls:** refactor EZ2EZ handler
* **mtls:** Refactor mTLS identity fetch process
* **mtls:** set v1 setup_isolate_target
* **mtls:** setup v2 manifest mtls

## 0.26.0 (2026-09-23)


### EZ Policy Enforcer

* **enforcer:** Bound Setup Isolate readiness wait with a timeout
* **enforcer:** enforce mid-stream route invariance in stream_invoke_ez
* **enforcer:** gate DiagnosticService and console_subscriber with debug
* **enforcer:** Key Isolate packages by IsolateType in EzManagement
* **enforcer:** Load Isolate packages dynamically at Node bootstrap
* **enforcer:** Pass max_decoding_message_size to EzToEz outbound client
* **enforcer:** Pass max_decoding_message_size to junction
* **enforcer:** Populate routing metadata in SetupIsolateClient
* **enforcer:** Send package_filename in endorsement claims
* **enforcer:** Send Public input scope on setup isolate RPCs
* **enforcer:** Skip publisher_id domain check for v2 manifests
* **enforcer:** validate manifest deps for destination_ez_instance_id


### mTLS

* **mtls:** Add cert fetch to setup isolate client
* **mtls:** add enable_tls_cert_remote_fetch flag
* **mtls:** add expect TLS bool to outbound
* **mtls:** remove dynamic cert fetch
* **mtls:** remove sni dynamic reporting

## 0.25.0 (2026-09-17)


### EZ Policy Enforcer

* **enforcer:** Introduce package_utils for isolate package handling
* **enforcer:** propagate request metadata to external proxy request
* **enforcer:** Validate isolate package endorsements with setup_isolate

## 0.24.0 (2026-09-11)


### EZ Policy Enforcer

* **enforcer:** Add are_isolates_ready field
* **enforcer:** Add endorsements to ez_management_service
* **enforcer:** Add safety timeout to notify_ready response stream
* **enforcer:** Add setup_isolate_client library
* **enforcer:** Allow empty responses in ez-to-ez calls
* **enforcer:** Copy setup_isolate proto
* **enforcer:** Implement EzManagementService client
* **enforcer:** Include unspecified route types in dependency graph
* **enforcer:** Integrate setup_isolate_client with ContainerManager
* **enforcer:** Isolate unretiring in DSM
* **enforcer:** move isolate runtime attributes to resource attributes
* **enforcer:** Retry container readiness check in polling loop
* **enforcer:** StateResetEngine and Container reset support
* **enforcer:** Support parsing v2 workload manifests lazily
* **enforcer:** Sync retire state update, async reset
* **enforcer:** typed isolate attributes with collision validation
* **enforcer:** use custom types for isolate attributes
* **enforcer:** Validate chunk sequence in EzManagementClient


### Gemini

* **gemini:** codify testing of public interfaces and contracts


### Bug Fixes

* **mTLS:** http2 disable window_update

## 0.23.0 (2026-08-28)


### EZ Policy Enforcer

* **enforcer:** Clamp max scope to current scope on freeze
* **enforcer:** Decouple isolate scope reg & extend Junction retry
* **enforcer:** define manifest v2 IsolateStartupParameters protos
* **enforcer:** dynamic ez_isolate_instance_id generator per isolate
* **enforcer:** move isolate identity attributes to resource attributes
* **enforcer:** move runtime parameters out of v2 manifest
* **enforcer:** plumb isolate_instance_id into isolate server args
* **enforcer:** Support isolate retiring in DSM
* **enforcer:** Sync isolate readiness in DSM with Junction channel


### Features

* propagate timeout deadlines in streams


### Documentation

* **enforcer:** clarify InstanceId doc comment

## 0.22.0 (2026-08-24)


### EZ Policy Enforcer

* **enforcer:** Add get_isolate_name helper func
* **enforcer:** Dependency ordering for Isolates
* **enforcer:** Health report changes ignore mem
* **enforcer:** Improve health manager logging
* **enforcer:** Log cycles in Isolate dependencies
* **enforcer:** manifest v2 support in container manager
* **enforcer:** manifest v2 support in enforcer and mtls
* **enforcer:** parameterize metrics receiver with isolate_instance_id
* **enforcer:** Sensitive session in health report
* **enforcer:** Set ez_isolate_name attribute from manifest isolate_name
* **enforcer:** Track ready isolate services

## 0.21.0 (2026-08-20)


### EZ Policy Enforcer

* **enforcer:** introduce InstanceIdGenerator interface
* **enforcer:** move instance_id imports below license header
* **enforcer:** Rm disable_netns feat from debug
* **enforcer:** Start Isolates concurrently


### Bug Fixes

* account for internal gRPC processing time
* Pin versions of rustc 1.97.1 toolchains

## 0.20.0 (2026-08-18)


### Dependencies

* **deps:** Remove rules_proto in favor of protobuf module
* **deps:** Upgrade Oak repository dependency to 1d4466b
* **deps:** Upgrade Rust toolchain to 1.97.1


### EZ Policy Enforcer

* **enforcer:** add manifest parser for v2 schema
* **enforcer:** Consolidate test flavor into debug
* **enforcer:** Introduce EzManagementService with LoadIsolates RPC


### Bug Fixes

* Switch to proto_descriptor_set in protobuf from rules_proto
* Switch to proto_library in protobuf from rules_proto

## 0.19.0 (2026-08-17)


### Dependencies

* **deps:** Bump rules_oci and rules_pkg versions
* **deps:** Bump rules_rust* modules to 0.69.0
* **deps:** Remove rules_proto_grpc bazel deps
* **deps:** Upgrade Protobuf to 33.4 and remove legacy toolchains
* **deps:** Upgrade Protobuf to 35.1
* **deps:** Upgrade to bazel 8.7.0
* **deps:** Use prebuilt protoc


### EZ Policy Enforcer

* **enforcer:** enrich isolate telemetry with ez_isolate_instance_id
* **enforcer:** export v2 manifest descriptor sets


### Features

* Enforce rejection of non-hermetic C++ compilers


### Bug Fixes

* Remove incorrect checks on SPIFFE ID
* Remove unused C++ protobuf and grpc targets
* Remove unused C++ protobuf and grpc targets

## 0.18.0 (2026-08-10)


### Dependencies

* **deps:** Update DevKit to release-3.11.0


### EZ Policy Enforcer

* **enforcer:** defer isolate boot loop to fix startup race condition
* **enforcer:** drop junction_to_isolate_tx to avoid half-close deadlock ([d443d28]( )), closes [/depot/google3/security/oak/tools/pricli/commands/session.cc#11]( ) [/depot/google3/security/oak/tools/pricli/commands/session.cc#11]( )
* **enforcer:** return retryable error for unready ratified isolates
* **enforcer:** Support syscall filtering


### Features

* split up manifest proto by isolate type (manifest v2)

## 0.17.0 (2026-07-15)


### Gemini

* **gemini:** add fix-license-scan skill


### Features

* add benchmark for ShmSlabPool

## 0.16.0 (2026-07-10)


### Dependencies

* **deps:** Update DevKit to release-3.10.0


### EZ Policy Enforcer

* **enforcer:** Add opaque extension fields to enforcer proto
* **enforcer:** check UDS socket existence before mounting
* **enforcer:** Enforce data scopes for response extensions
* **enforcer:** Propagate arbitrary RPC extensions across boundaries
* **enforcer:** propagate trace context and remove trace_fn
* **enforcer:** Remove default uds for traces
* **enforcer:** Strictly validate missing data scopes in enforcer


### Features

* add allocation error logs to ShmSlabPool
* add const(s) for allocation retry strategy values
* **traces:** Create extract_parent_context to avoid code repetition
* **traces:** Instrument first message block
* **traces:** Instrument next received streaming messages
* **traces:** Make spans names consistent
* **traces:** Remove incorrect span
* **traces:** Set context and instrumentation invoke_ez
* **traces:** Set context from first received streaming message
* **traces:** Set context from next received streaming messages
* **traces:** When forwarding requests update trace context

## 0.15.0 (2026-06-26)


### EZ Policy Enforcer

* **enforcer:** add container_restart_count to EzIsolateHealth
* **enforcer:** Disable egress of Domain scoped data from PublicApi
* **enforcer:** Disable tracing when UDS connection fail
* **enforcer:** Handle context propagation in streams
* **enforcer:** Inject traceparent from current span in public API
* **enforcer:** report restart count in HealthManager
* **enforcer:** Sanitize etc/hosts path components
* **enforcer:** Shutdown enforcer when metrics UDS connection fail


### Features

* add isolate_name to IsolateRuntimeConfig
* **container:** track and report restart count in ContainerManager
* match IsolateRuntimeConfig by isolate_name
* **setup_isolate:** Add operator role and hint
* **setup_isolate:** Add operator_role as argument
* **traces:** Enable traces in enforcer

## 0.14.0 (2026-06-25)


### Dependencies

* **deps:** Update DevKit to release-3.9.0


### EZ Policy Enforcer

* **enforcer:** record pre-ready exit metric on container crash


### Bug Fixes

* missing ELF due to extractor absolute symlink changes


### Documentation

* **gemini:** Add rebasing and conflict resolution to Gerrit skill

## 0.13.0 (2026-06-11)


### EZ Policy Enforcer

* **enforcer:** Add detailed enforcer memory metrics
* **enforcer:** Add enforcer integration test case for histograms
* **enforcer:** Add more test cases for histogram integration test
* **enforcer:** Add per-isolate container memory to health metrics
* **enforcer:** bake version from version.txt into binary and metrics
* **enforcer:** define pre-ready exit health metric
* **enforcer:** Emit detailed memory metrics for isolates
* **enforcer:** fallback search in compatible data scopes
* **enforcer:** Remove not allowed attributes when filtering
* **enforcer:** simplify telemetry schema - remove ez_isolate_name
* **enforcer:** simplify telemetry schema - remove ez_isolate_type
* **enforcer:** simplify telemetry schema - remove ez_publisher_id
* **enforcer:** standardize telemetry attributes as scope attributes



### Bug Fixes

* **node:** Use tokio fs, spawn blocking as needed




## 0.12.0 (2026-06-02)


### Dependencies

* **deps:** Update DevKit to release-3.8.0


### EZ Policy Enforcer

* **enforcer:** Create offline metrics simulator skeleton
* **enforcer:** Enable metric filtering by default
* **enforcer:** Enable traces in all environments
* **enforcer:** restrict disable_metrics_filtering to debug mode
* **enforcer:** tag self-telemetry with component


### Features

* EzIsolateBridge support for shared mem payloads (streaming)
* IsolateEzBridge support for shared mem payloads (streaming)
* **metrics:** Enrich enforcer metrics
* **metrics:** Support BundleManifest in metrics_simulator


### Bug Fixes

* Apply MS_NOEXEC, MS_NOSUID, MS_NODEV to IPC shared memory mount
* **container:** Prevent arbitrary file creation via intermediate symlink
* **container:** Prevent arbitrary file truncation via malicious symlinks

## 0.11.0 (2026-05-27)


### Dependencies

* **deps:** Lock boring and boring-sys versions
* **deps:** Update DevKit to release-3.6.0
* **deps:** Update DevKit to release-3.7.0


### EZ Policy Enforcer

* **enforcer:** add allowed_attributes to proto
* **enforcer:** filter metric attributes
* **enforcer:** Implement file-based ShmSlabPool
* **enforcer:** Utilize /enforcer-writes for InvokeEzResponse
* **enforcer:** Utilize /isolate-writes for InvokeIsolateResponse


### mTLS

* **mtls:** Add extra unit tests for routing
* **mtls:** add EzBackendDependencies wrapper
* **mtls:** add fields to IsolateServiceInfo
* **mtls:** pass backend deps to Isolate
* **mtls:** qualify mTLS interceptor routing
* **mtls:** update service mapping logic


### Features

* Add support for ShmSlabPool env vars
* Enable wildcards in metrics allowlist
* **metrics:** Enrich isolate metrics
* optimize enforcer binary used in perf-mpm
* Process payloads received via shared memory in InvokeEzRequest
* Setup enforcer isolate shm slab buffers
* utilize ShmSlabPool for InvokeIsolateRequest payloads


### Bug Fixes

* Update OTel namespace from enforcer to encrypted_zone.enforcer

## 0.10.0 (2026-05-13)


### EZ Policy Enforcer

* **enforcer:** Adjust sampling rate


### Bug Fixes

* streaming deadlock in Isolate Junction proxy

## 0.9.0 (2026-05-11)


### Dependencies

* **deps:** Update DevKit to release-3.1.1
* **deps:** Update DevKit to release-3.2.0
* **deps:** Update DevKit to release-3.3.0
* **deps:** Update DevKit to release-3.4.0
* **deps:** Update DevKit to release-3.5.0


### EZ Policy Enforcer

* **enforcer:** Add parameter to avoid duplicate service name
* **enforcer:** Fix race condition in metrics startup + OTel endpoint bug
* **enforcer:** Make console_subscriber_port optional
* **enforcer:** Mount traces uds socket inside isolate
* **enforcer:** remove allowed_attributes field from AllowedMetric
* **enforcer:** Rename source metric attribute to ez_component_name
* **enforcer:** start UDS reception server to route Isolate metrics
* **enforcer:** Switch to EzHybridPayload as a no-op


### mTLS

* **mtls:** add TLS networking utilities to grpc_connector
* **mtls:** integrate mTLS into inbound gRPC handler
* **mtls:** integrate mTLS into outbound gRPC handler


### Features

* Add cc_proto/cpp_grpc_libs for diagnostics
* add flag to run isolates as unprivileged user
* Add HybridPayload definition to ez_payload.proto
* Add ShmSlotReference and ShmSlotData to ez_shm_payload.proto
* Add use_devkit Rule for Jeskit
* **container:** mount OTel metrics UDS into Isolate containers
* Enable devkit/gitlinks check during pre-commit
* ignore .agents/ dir used for Jetski Rules/Skills
* implement *secure* tmpfs mount at /tmp
* improve msg when rejecting isolate attempted comms
* **metrics:** add receiver for filtering and identity injection
* **node:** Improve health manager logging
* Remove options.proto


### Bug Fixes

* Allow different Isolates with binary & pub id
* forcefully disable otlp traces
* Reinstate otel_safe_endpoint flag
* Use unsafe endpoint for isolate metrics


### Documentation

* Fix links in README files

## 0.8.0 (2026-04-06)


### ⚠ BREAKING CHANGES

* Version ez_manifest.proto

### Dependencies

* **deps:** Update DevKit to release-2.11.0
* **deps:** Update DevKit to release-2.12.0
* **deps:** Update DevKit to release-2.13.0
* **deps:** Update DevKit to release-2.14.0
* **deps:** Update DevKit to release-2.15.0
* **deps:** Update DevKit to release-3.0.0


### Diagnostics

* **diagnostics:** add pprof cpu profiling
* **diagnostics:** gzip compress pprof CPU profile data
* **diagnostics:** implement Tokio profile aggregation
* **diagnostics:** implement TokioDiagnosticService
* **diagnostics:** integrate ConsoleHelper and DiagnosticService
* **diagnostics:** simplify exports_files for buf.yaml
* **diagnostics:** validate top_n in TokioDiagnosticService


### EZ Policy Enforcer

* **enforcer:** add diagnostic gRPC service
* **enforcer:** add diagnostics service proto definitions
* **enforcer:** add initialization metric to OTel pipeline
* **enforcer:** add logging and improve error reporting in diagnostics
* **enforcer:** add PprofService for CPU profiling
* **enforcer:** add PprofService to diagnostics API
* **enforcer:** Add tests for console_helper
* **enforcer:** Add tests for console-subscriber
* **enforcer:** Add traces directory in debug mode
* **enforcer:** Allow external call interception
* **enforcer:** Correct error reporting for ez_to_external streaming
* **enforcer:** Fileshare implementation
* **enforcer:** Fix ExponentialBackoff arguments ([5b30c57]( )), closes [/docs.rs/tokio-retry/latest/src/tokio_retry/strategy/exponential_backoff.rs.html#77]( )
* **enforcer:** Handle console subscriber bind failures gracefully
* **enforcer:** Implement console helper for tokio monitoring
* **enforcer:** implement on-demand CPU profiling with duration support
* **enforcer:** implement pprof CPU profiling in DiagnosticService
* **enforcer:** Integrate console-subscriber to the telemetry setup
* **enforcer:** Override default histogram bucket boundaries
* **enforcer:** Prevent intercept recursion
* **enforcer:** Propagate error context more
* **enforcer:** remove outdated external prefix and fix build issue
* **enforcer:** Remove scope validation from Ratified Isolate Manager
* **enforcer:** require positive duration for diagnostic profiles
* **enforcer:** update unary error message
* **enforcer:** use IPv6 and non-privileged port for tokio-console
* **enforcer:** Use oneof for diagnostics profile specification
* **enforcer:** use typed results for diagnostics profile response


### mTLS

* **mtls:** add boring ssl dependency
* **mtls:** Add ez mtls services for EZ to invoke
* **mtls:** add EzMtls client
* **mtls:** Add EzMtlsManager for mtls resources
* **mtls:** Add leaf key / csr loading from disk
* **mtls:** Add SPIFFE ID parsing logic
* **mtls:** Add SpiffePolicy
* **mtls:** Add test keys for mTLS
* **mtls:** Implement BoringTlsStream
* **mtls:** implement ssl acceptor and connector
* **mtls:** modify cert_chain to be repeated bytes
* **mtls:** Parse Manifest to get SNI info


### Features

* add 'reserved' annotations to protos
* add `cc_proto_library` for `manifest_proto`
* add `cc_proto_library` for `options_proto`
* Add `cc_proto_library` rule for `ez_service`
* Add cc targets to the ez_mtls proto
* Add cc_proto_library and cpp_grpc_libary targets
* add container run status metric
* Add DataScopeMetrics struct
* Add error test cases to IsolateEzService tests for internal paths
* Add ez_service_grpc_proto
* Add ez_to_ez test for missing payload case
* Add hash function for SNI name
* Add Isolate state metrics
* add IsolateMetricsPolicy manifest
* Add mTLS section to .versionrc.json
* Add observed proxy channels
* add perf commit type
* Add py_proto_library to SoT
* Add request/response_metadata fields
* add system resource metrics
* Add trace context benchmark
* correctly propogate error codes to client for unary ez-to-ez
* error unit test for remote bidi path in IsolateEzService
* error unit test for remote unary path in IsolateEzService
* expose Gauge metric points in test utils
* ez external metrics definitions
* EZ External proxy metrics instrumentation
* EZ External proxy metrics instrumentation
* fix internal streaming error propagation
* **fix:** Remove IsolateId check from RatifiedManager's validate_scope
* Improve tracing instrumentation
* Instrument trace spans in public_api and junction
* link script for g3 pre-submits in google_internal
* Metrics for the ez-to-ez inbound handler
* Minor optimization for health manager metrics
* Move trace function into trace_context lib
* **node:** Support debug level logs
* Observed proxy channels for ez2ez outbound
* propagate RPC errors from IsolateEzService for unary internal
* propogate original error message for ez-to-external bidi
* propogate original error message for ez-to-external unary
* proto update to propagate request_metadata to the isolate
* Remove go_package from ez_mtls.proto
* Remove go_package from Public API
* remove IsolateStatus from node
* remove IsolateStatus usage from isolate_ez_service
* remove SimpleStreamingWrapper from Junction
* Return correct error if first request in stream fails
* send correct error back to isolate for outbound stream
* Split off external_proxy_proto into own target
* Trace context propagation (receiving)
* Track container reset triggers via metrics
* use grpc_connector library in junction
* Version ez_manifest.proto


### Bug Fixes

* Disable flaky console_subscriber feature
* **node:** Package enforcer test tar file appropriately
* prefer expect_err over inspect_err in tests
* Propagate the current trace span to the isolate
* Reduce protobuf fields emitted in instrumented traces
* Simplify EZ MCP server installation
* update ez manifest proto descriptor path
* use next in line proto field for fileshare_handles
* Use path join() to construct paths


### Performance EZ Policy Enforcer

* **enforcer:** add GrpcChannelPool to grpc_connector library


### Documentation

* Add docs for tokio-console
* Correct instructions for compiling/running microbenchmarks
* Correct references to microbenchmark README.md
* **enforcer:** add profiling guide for enforcer
* **enforcer:** enable buf comment linting for diagnostics service
* **enforcer:** include debug artifacts in distribution
* Update Tokio Console guide to use devkit/build

## 0.7.0 (2026-02-18)


### Dependencies

* **deps:** Update DevKit to release-2.10.0


### Features

* Add metadata_headers to control_plane_metadata structure
* Add observed streams to IsolateEzService
* Deferred attribute setup for ObservedStream
* Interceptor works for reqs leaving Isolate
* Propagate deadline through remaining routes
* Propagate timeout/deadline for unary calls
* Propagate trace context via isolate RPCs


### Bug Fixes

* Increase sleep duration in container tests to reduce flake


### Documentation

* fix node readme formatting

## 0.6.0 (2026-02-09)


### Features

* Initial release
