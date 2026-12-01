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

use data_scope::data_scope_validator::{
    get_strictest_scope, replace_and_validate_invoke_ez_request_scopes,
};
use data_scope::manifest_validator::ManifestValidator;
use data_scope::request::{
    FreezeIsolateScopeRequest, GetIsolateScopeRequest, ValidateBackendDependencyRequest,
    ValidateIsolateRequest, ValidateManifestOutputScopeRequest,
};
use data_scope::requester::DataScopeRequester;
use data_scope_proto::enforcer::v1::DataScopeType;
use enforcer_proto::enforcer::v1 as enforcer_v1;
use enforcer_proto::enforcer::v1::isolate_ez_bridge_server::IsolateEzBridge;
use enforcer_v1::{
    publish_event_for_request::Payload, CreateFileshareRequest, CreateFileshareResponse,
    CreateMemshareRequest, CreateMemshareResponse, InvokeEzRequest, InvokeEzResponse,
    InvokeIsolateRequest, InvokeIsolateResponse, IsolateState, NotifyIsolateStateRequest,
    NotifyIsolateStateResponse, PollIsolateStateRequest, PollIsolateStateResponse,
    PublishEventForRequest, PublishEventForResponse, StreamSubscribeToRequest,
    StreamSubscribeToResponse,
};
use external_proxy_connector::ExternalProxyChannel;
use external_proxy_connector::ExternalProxyConnectorError;
use ez_error_trait::ToEzError;
use fileshare_manager::FileshareManager;
use futures::stream::{Stream, StreamExt};
use grpc_connector::get_grpc_timeout_or_log;
use interceptor::{Interceptor, RequestType};
use isolate_info::{IsolateId, IsolateServiceInfo, Route};
use isolate_service_mapper::IsolateServiceMapper;
use junction_trait::Junction;
use metrics::common::{MetricAttributes, ServiceMetrics};
use metrics::isolate_ez_service::IsolateEzServiceMetrics;
use metrics::observed_stream;
use outbound_ez_to_ez_client::OutboundEzToEzClient;
use payload_proto::enforcer::v1::{ez_hybrid_payload::DeliveryMethod, EzPayloadData, ShmSlotData};
use shared_memory_manager::SharedMemManager;
use simple_tonic_stream::SimpleStreamingWrapper;
use state_manager::{IsolateStateManager, IsolateStateManagerError};
use std::time::Instant;
use tokio::sync::mpsc::{channel, Sender};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use traces::context::inject_trace_context;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

type InvokeEzResult = Result<Response<InvokeEzResponse>, Status>;

// Buffer size for each connection b/w Streaming API and each Isolate
const CHANNEL_SIZE: usize = 256;

pub struct IsolateEzBridgeDependencies {
    pub isolate_id: IsolateId,
    pub isolate_junction: Box<dyn Junction>,
    pub isolate_state_manager: IsolateStateManager,
    pub shared_memory_manager: SharedMemManager,
    pub fileshare_manager: FileshareManager,
    pub external_proxy_connector: Option<Box<dyn ExternalProxyChannel>>,
    pub isolate_service_mapper: IsolateServiceMapper,
    pub manifest_validator: ManifestValidator,
    pub data_scope_requester: DataScopeRequester,
    pub ez_to_ez_outbound_handler: Option<Box<dyn OutboundEzToEzClient>>,
    pub interceptor: Interceptor,
    pub shm_payload_threshold: u64,
}
/// Service Impl for IsolateEzBridge.
#[derive(Debug)]
pub struct IsolateEzBridgeService {
    isolate_id: IsolateId,
    isolate_junction: Box<dyn Junction>,
    isolate_state_manager: IsolateStateManager,
    shared_memory_manager: SharedMemManager,
    fileshare_manager: FileshareManager,
    external_proxy_connector: Option<Box<dyn ExternalProxyChannel>>,
    isolate_service_mapper: IsolateServiceMapper,
    manifest_validator: ManifestValidator,
    data_scope_requester: DataScopeRequester,
    ez_to_ez_outbound_handler: Option<Box<dyn OutboundEzToEzClient>>,
    interceptor: Interceptor,
    metrics: IsolateEzServiceMetrics,
    shm_payload_threshold: u64,
}

impl IsolateEzBridgeService {
    pub fn new(deps: IsolateEzBridgeDependencies) -> Self {
        let metrics = IsolateEzServiceMetrics::default();
        Self {
            isolate_id: deps.isolate_id,
            isolate_junction: deps.isolate_junction,
            isolate_state_manager: deps.isolate_state_manager,
            shared_memory_manager: deps.shared_memory_manager,
            fileshare_manager: deps.fileshare_manager,
            external_proxy_connector: deps.external_proxy_connector,
            isolate_service_mapper: deps.isolate_service_mapper,
            manifest_validator: deps.manifest_validator,
            data_scope_requester: deps.data_scope_requester,
            ez_to_ez_outbound_handler: deps.ez_to_ez_outbound_handler,
            interceptor: deps.interceptor,
            metrics,
            shm_payload_threshold: deps.shm_payload_threshold,
        }
    }
}

#[tonic::async_trait]
impl IsolateEzBridge for IsolateEzBridgeService {
    type StreamInvokeEzStream = observed_stream::ObservedResponseStream<
        ReceiverStream<Result<InvokeEzResponse, Status>>,
        IsolateEzServiceMetrics,
    >;
    async fn stream_invoke_ez(
        &self,
        request: Request<Streaming<InvokeEzRequest>>,
    ) -> Result<Response<Self::StreamInvokeEzStream>, Status> {
        let timeout = get_grpc_timeout_or_log(request.metadata());

        let (invoke_ez_response_tx, invoke_ez_response_rx) = channel(CHANNEL_SIZE);
        let invoke_ez_response_stream = ReceiverStream::new(invoke_ez_response_rx);

        let (invoke_ez_request_stream, invoke_ez_response_stream) = observed_stream::pair_deferred(
            request.into_inner(),
            invoke_ez_response_stream,
            self.metrics.clone(),
        );

        let stream_handler = StreamHandler::new(self, invoke_ez_response_tx, timeout);
        tokio::spawn(async move {
            stream_handler.process_invoke_ez_requests(invoke_ez_request_stream).await;
        });
        Ok(Response::new(invoke_ez_response_stream))
    }

    async fn invoke_ez(&self, request: Request<InvokeEzRequest>) -> InvokeEzResult {
        let timeout = get_grpc_timeout_or_log(request.metadata());
        let deadline = timeout.and_then(|t| Instant::now().checked_add(t));
        let req = request.into_inner();

        let parent_context = traces::context::extract_parent_context(
            req.control_plane_metadata.as_ref().map(|m| &m.metadata_headers),
        );

        let span = tracing::info_span!("Enforcer.IsolateEzBridge/InvokeEz");
        if let Err(e) = span.set_parent(parent_context) {
            tracing::warn!("Failed to set parent span: {e:?}");
        }

        self.handle_unary_invoke(req, deadline).instrument(span).await
    }

    type CreateMemshareStream = ReceiverStream<Result<CreateMemshareResponse, Status>>;
    async fn create_memshare(
        &self,
        request: Request<Streaming<CreateMemshareRequest>>,
    ) -> Result<Response<Self::CreateMemshareStream>, Status> {
        let mut mem_share_request_simple_stream: SimpleStreamingWrapper<CreateMemshareRequest> =
            request.into_inner().into();
        let (mem_share_response_tx, mem_share_response_rx) = channel(CHANNEL_SIZE);
        let state_manager_clone = self.isolate_state_manager.clone();
        let mem_share_manager_clone = self.shared_memory_manager.clone();
        let manifest_validator_clone = self.manifest_validator.clone();
        let data_scope_requester_clone = self.data_scope_requester.clone();
        let isolate_id = self.isolate_id;

        tokio::spawn(async move {
            while let Some(mem_share_req) = mem_share_request_simple_stream.message().await {
                let mem_share_response = create_memshare(
                    &manifest_validator_clone,
                    &state_manager_clone,
                    &data_scope_requester_clone,
                    &mem_share_manager_clone,
                    isolate_id,
                    mem_share_req,
                )
                .await;

                let send_result = mem_share_response_tx.send(mem_share_response).await;
                if send_result.is_err() {
                    log::error!("Error while sending MemShareResponse to Isolate");
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(mem_share_response_rx)))
    }

    type NotifyIsolateStateStream = ReceiverStream<Result<NotifyIsolateStateResponse, Status>>;
    async fn notify_isolate_state(
        &self,
        request: Request<Streaming<NotifyIsolateStateRequest>>,
    ) -> Result<Response<Self::NotifyIsolateStateStream>, Status> {
        let mut notify_state_request_simple_stream: SimpleStreamingWrapper<
            NotifyIsolateStateRequest,
        > = request.into_inner().into();
        let (notify_state_response_tx, notify_state_response_rx) = channel(CHANNEL_SIZE);

        let state_manager_clone = self.isolate_state_manager.clone();
        let isolate_id = self.isolate_id;
        tokio::spawn(async move {
            while let Some(notify_state_req) = notify_state_request_simple_stream.message().await {
                let new_state = IsolateState::try_from(notify_state_req.new_isolate_state)
                    .unwrap_or(IsolateState::Unspecified);

                let state_update_result =
                    state_manager_clone.update_state(isolate_id, new_state).await;

                if let Err(err) = state_update_result {
                    log::warn!(
                        "Failed to update isolate state for isolate {:?} to {:?}: {err:#}",
                        isolate_id,
                        new_state
                    );
                    // If the isolate is not yet registered (e.g. during a startup race
                    // between container turnup and state manager registration), return
                    // UNAVAILABLE so client channels can retry with backoff. Invalid
                    // lifecycle transitions remain non-retryable ABORTED.
                    let status =
                        if err.downcast_ref::<IsolateStateManagerError>().is_some_and(|e| {
                            matches!(e, IsolateStateManagerError::UnrecognizedIsolateId(_))
                        }) {
                            Status::unavailable(format!("Failed to update isolate state: {err:#}"))
                        } else {
                            Status::aborted(format!("Failed to update isolate state: {err:#}"))
                        };
                    let _ = notify_state_response_tx.send(Err(status)).await;
                } else {
                    let _ = notify_state_response_tx.send(Ok(NotifyIsolateStateResponse {})).await;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(notify_state_response_rx)))
    }

    async fn poll_isolate_state(
        &self,
        _request: Request<PollIsolateStateRequest>,
    ) -> Result<Response<PollIsolateStateResponse>, Status> {
        let state = self
            .isolate_state_manager
            .get_isolate_state(self.isolate_id)
            .unwrap_or(IsolateState::Unspecified);
        Ok(Response::new(PollIsolateStateResponse { isolate_state: state.into() }))
    }

    async fn create_fileshare(
        &self,
        request: Request<CreateFileshareRequest>,
    ) -> Result<Response<CreateFileshareResponse>, Status> {
        let declared_scope = request.into_inner().data_scope.unwrap_or_default().scope_type();
        let data_scope = resolve_share_scope(
            &self.manifest_validator,
            &self.isolate_state_manager,
            &self.data_scope_requester,
            self.isolate_id,
            declared_scope,
        )
        .await?;
        let fileshare_handle = self
            .fileshare_manager
            .create_fileshare(self.isolate_id, data_scope)
            .await
            .map_err(|e| e.to_tonic_status())?;
        Ok(Response::new(CreateFileshareResponse { fileshare_handle }))
    }

    async fn publish_event_for(
        &self,
        request: Request<PublishEventForRequest>,
    ) -> Result<Response<PublishEventForResponse>, Status> {
        let req = request.into_inner();
        // For now, we only support fileshare even though the API is generic.
        if req.topic != enforcer_v1::EventTopic::Fileshare as i32 {
            return Err(Status::invalid_argument("Unsupported event topic"));
        }
        let fileshare_event = match req.payload {
            Some(Payload::FileshareEvent(e)) => e,
            None => return Err(Status::invalid_argument("Missing event payload")),
        };
        let event_type =
            enforcer_v1::fileshare_event::FileshareEventType::try_from(fileshare_event.event_type)
                .map_err(|_| Status::invalid_argument("Invalid event type"))?;
        self.fileshare_manager
            .notify_event(&req.handle, event_type, self.isolate_id)
            .await
            .map_err(|e| e.to_tonic_status())?;
        Ok(Response::new(PublishEventForResponse {}))
    }

    type StreamSubscribeToStream = ReceiverStream<Result<StreamSubscribeToResponse, Status>>;
    async fn stream_subscribe_to(
        &self,
        request: Request<StreamSubscribeToRequest>,
    ) -> Result<Response<Self::StreamSubscribeToStream>, Status> {
        let req = request.into_inner();
        if req.topic != enforcer_v1::EventTopic::Fileshare as i32 {
            return Err(Status::invalid_argument("Unsupported event topic"));
        }
        let (tx, rx) = channel(CHANNEL_SIZE);
        self.fileshare_manager.register_event_stream(self.isolate_id, tx);
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

impl IsolateEzBridgeService {
    // Helper for Route::External
    async fn handle_external_request(
        &self,
        req: InvokeEzRequest,
        metric_attr: &MetricAttributes,
        deadline: Option<Instant>,
    ) -> InvokeEzResult {
        log::debug!("Routing external call for isolate {}", self.isolate_id);

        // Check if the connector is existent
        let connector = match get_connector(&self.external_proxy_connector, self.isolate_id) {
            Ok(c) => c,
            Err(boxed_status) => {
                let status = *boxed_status;
                log::error!("{}", status.message());
                self.metrics.record_error(&metric_attr.base(), "connector_not_found");
                return Err(status);
            }
        };

        // Forward to the request to the ExternalProxyConnector and to the proxy.
        match connector.proxy_external(self.isolate_id, req, deadline).await {
            Ok(response) => Ok(Response::new(response)),
            Err(e) => {
                log::error!("External unary call failed: {e:?}");
                self.metrics.record_error(&metric_attr.base(), "proxy_external_failed");
                Err(match e {
                    ExternalProxyConnectorError::UnaryCallFailed(status) => status,
                    _ => Status::internal(format!("Error from proxy: {e:?}")),
                })
            }
        }
    }

    // Helper for Route::Internal
    async fn handle_internal_request(
        &self,
        req: InvokeEzRequest,
        metric_attr: &MetricAttributes,
        deadline: Option<Instant>,
    ) -> InvokeEzResult {
        log::debug!("Routing internal call for isolate {}", self.isolate_id);
        let invoke_isolate_result = self
            .isolate_junction
            .invoke_isolate(Some(self.isolate_id), convert_to_isolate_request(req), false, deadline)
            .await;

        match invoke_isolate_result {
            Ok(invoke_isolate_response) => {
                Ok(Response::new(convert_to_invoke_ez_response(invoke_isolate_response)))
            }
            Err(e) => {
                self.metrics.record_error(&metric_attr.base(), "junction_invoke_failed");
                let status = e.to_tonic_status();
                log::error!("Failed to reach Junction: {status:?}");
                Err(status)
            }
        }
    }

    // Helper for Route::Remote
    async fn handle_remote_request(
        &self,
        req: InvokeEzRequest,
        metric_attr: &MetricAttributes,
        deadline: Option<Instant>,
    ) -> InvokeEzResult {
        log::debug!("Routing remote call for isolate {}", self.isolate_id);
        let Some(handler) = &self.ez_to_ez_outbound_handler else {
            self.metrics.record_error(&metric_attr.base(), "remote_handler_not_configured");
            return Err(Status::failed_precondition(
                "Remote calls are not configured for this enforcer.",
            ));
        };

        handler.remote_invoke(req, deadline).await.map(Response::new).map_err(|e| {
            self.metrics.record_error(&metric_attr.base(), "remote_invoke_failed");
            let status = match e.downcast_ref::<Status>() {
                Some(status) => status,
                _ => &Status::internal(format!("Error from remote enforcer: {e:?}")),
            };
            status.clone()
        })
    }

    async fn handle_unary_invoke(
        &self,
        mut req: InvokeEzRequest,
        deadline: Option<Instant>,
    ) -> InvokeEzResult {
        if let Some(ref mut control_plane_metadata) = req.control_plane_metadata {
            inject_trace_context(&mut control_plane_metadata.metadata_headers);
        }

        read_request_shm_payload(&self.shared_memory_manager, self.isolate_id, &mut req)?;

        if !self.isolate_id.is_ratified_isolate() {
            self.interceptor.replace_with_interceptor(&mut req, RequestType::Unary).await;
        }

        let restrictions_enforcer = RestrictionsEnforcer {
            isolate_id: self.isolate_id,
            isolate_service_mapper: self.isolate_service_mapper.clone(),
            manifest_validator: self.manifest_validator.clone(),
            data_scope_requester: self.data_scope_requester.clone(),
            response_tx: None,
            shared_memory_manager: self.shared_memory_manager.clone(),
            shm_payload_threshold: self.shm_payload_threshold,
        };

        let route_result = restrictions_enforcer.validate_invoke_ez_req(&mut req).await;

        let metric_attr = MetricAttributes::from(req.control_plane_metadata.as_ref())
            .with_attribute(
                "route_type",
                route_result.as_ref().unwrap_or(&Route::Unknown).as_str_name(),
            );

        let _call_tracker = self.metrics.track_call(metric_attr.base());

        let mut result = match route_result {
            Ok(route) => {
                let mut result = self.execute_route(route, req, &metric_attr, deadline).await;
                if let Ok(response) = &result {
                    if let Err(e) =
                        restrictions_enforcer.validate_invoke_ez_resp(response.get_ref()).await
                    {
                        self.metrics
                            .record_error(&metric_attr.base(), "response_validation_failed");
                        result = Err(e);
                    }
                }
                result
            }
            Err(status) => {
                self.metrics.record_error(&metric_attr.base(), "validation_failed");
                Err(status)
            }
        };

        // If response payload is > threshold, convert to shared memory payload
        if let Ok(ref mut response) = result {
            maybe_convert_to_shm(
                &self.shared_memory_manager,
                self.isolate_id,
                self.shm_payload_threshold,
                response.get_mut(),
            )
            .await;
        }

        result
    }

    async fn execute_route(
        &self,
        route: Route,
        req: InvokeEzRequest,
        metric_attr: &MetricAttributes,
        deadline: Option<Instant>,
    ) -> InvokeEzResult {
        match route {
            Route::External => self.handle_external_request(req, metric_attr, deadline).await,
            Route::Internal => self.handle_internal_request(req, metric_attr, deadline).await,
            Route::Remote => self.handle_remote_request(req, metric_attr, deadline).await,
            Route::Unknown => {
                self.metrics.record_error(&metric_attr.base(), "unknown_route");
                Err(Status::not_found(
                    "The requested service is not registered or the request is malformed.",
                ))
            }
        }
    }
}

#[derive(Debug, Clone)]
struct StreamHandler {
    isolate_id: IsolateId,
    isolate_junction: Box<dyn Junction>,
    external_proxy_connector: Option<Box<dyn ExternalProxyChannel>>,
    restrictions_enforcer: RestrictionsEnforcer,
    ez_to_ez_outbound_handler: Option<Box<dyn OutboundEzToEzClient>>,
    response_tx: Sender<Result<InvokeEzResponse, Status>>,
    metrics: IsolateEzServiceMetrics,
    interceptor: Interceptor,
    shared_memory_manager: SharedMemManager,
    timeout: Option<std::time::Duration>,
}

impl StreamHandler {
    fn new(
        service: &IsolateEzBridgeService,
        response_tx: Sender<Result<InvokeEzResponse, Status>>,
        timeout: Option<std::time::Duration>,
    ) -> Self {
        let restrictions_enforcer = RestrictionsEnforcer {
            isolate_id: service.isolate_id,
            isolate_service_mapper: service.isolate_service_mapper.clone(),
            manifest_validator: service.manifest_validator.clone(),
            data_scope_requester: service.data_scope_requester.clone(),
            response_tx: Some(response_tx.clone()),
            shared_memory_manager: service.shared_memory_manager.clone(),
            shm_payload_threshold: service.shm_payload_threshold,
        };

        Self {
            isolate_id: service.isolate_id,
            isolate_junction: service.isolate_junction.clone(),
            external_proxy_connector: service.external_proxy_connector.clone(),
            restrictions_enforcer,
            ez_to_ez_outbound_handler: service.ez_to_ez_outbound_handler.clone(),
            response_tx,
            metrics: service.metrics.clone(),
            interceptor: service.interceptor.clone(),
            shared_memory_manager: service.shared_memory_manager.clone(),
            timeout,
        }
    }

    async fn process_invoke_ez_requests<S>(
        &self,
        mut invoke_req_stream: observed_stream::ObservedRequestStream<S, IsolateEzServiceMetrics>,
    ) where
        S: Stream<Item = Result<InvokeEzRequest, Status>> + Unpin + Send + 'static,
    {
        let Some(mut first_req) = invoke_req_stream.next().await else {
            log::error!(
                "Failed to receive first request in StreamInvokeEz for isolate {}",
                self.isolate_id
            );
            self.metrics.record_error(&[], "missing_initial_request");
            return;
        };

        if let Err(status) =
            read_request_shm_payload(&self.shared_memory_manager, self.isolate_id, &mut first_req)
        {
            let _ = self.response_tx.send(Err(status)).await.inspect_err(|_| {
                log::error!(
                    "Failed to send error to StreamInvokeEz for isolate {}",
                    self.isolate_id
                );
            });
            return;
        }

        if !self.isolate_id.is_ratified_isolate() {
            self.interceptor.replace_with_interceptor(&mut first_req, RequestType::Streaming).await;
        }

        let route_result =
            self.restrictions_enforcer.stream_validate_invoke_ez_req(&mut first_req, None).await;

        let is_validation_error = route_result.is_err();
        let route = match route_result {
            Ok(route) => route,
            Err(status) => {
                log::error!(
                    "Initial stream request validation failed for isolate {}: {:?}",
                    self.isolate_id,
                    status
                );
                Route::Unknown
            }
        };

        // Complete activation with determined route
        let attributes = MetricAttributes::from(first_req.control_plane_metadata.as_ref())
            .with_attribute("route_type", route.as_str_name());
        invoke_req_stream.finalize_attributes(attributes);

        if is_validation_error {
            self.metrics
                .record_error(invoke_req_stream.attributes().base().as_ref(), "validation_failed");
        }

        match route {
            Route::External => {
                self.handle_external_stream(first_req, invoke_req_stream).await;
            }
            Route::Internal => {
                self.handle_internal_stream(first_req, invoke_req_stream).await;
            }
            Route::Remote => {
                self.handle_remote_stream(first_req, invoke_req_stream).await;
            }
            Route::Unknown => {
                self.handle_unknown_stream().await;
            }
        }
    }

    async fn handle_remote_stream<S>(
        &self,
        first_req: InvokeEzRequest,
        mut invoke_req_stream: observed_stream::ObservedRequestStream<S, IsolateEzServiceMetrics>,
    ) where
        S: Stream<Item = Result<InvokeEzRequest, Status>> + Unpin + Send + 'static,
    {
        let metric_attr = invoke_req_stream.attributes().clone();

        let handler = match self.ez_to_ez_outbound_handler {
            Some(ref h) => h,
            None => {
                let _ = self
                    .response_tx
                    .send(Err(Status::failed_precondition(
                        "Remote calls are not configured for this enforcer.",
                    )))
                    .await;
                log::error!(
                    "Received a remote request for isolate {}, but no remote handler is configured.",
                    self.isolate_id
                );
                return;
            }
        };

        // Create the channel to send requests to the outbound handler.
        let (to_outbound_tx, from_local_rx) = channel(CHANNEL_SIZE);

        // Task to proxy requests from the local Isolate to the remote enforcer.
        let restrictions_enforcer = self.restrictions_enforcer.clone();
        let metrics = self.metrics.clone();
        let metric_attr_req = metric_attr.clone();

        let first_req_clone = first_req.clone();
        let stream_handler = self.clone();
        tokio::spawn(async move {
            {
                // Send the first request that we already consumed.
                let _timer = metrics.track_message_processing(metric_attr_req.request());
                if to_outbound_tx.send(first_req).await.is_err() {
                    log::error!("Remote enforcer request channel closed before first message.");
                    return;
                }
            }

            // Send the rest of the requests from the stream.
            while let Some(mut req) = invoke_req_stream.next().await {
                let _timer = metrics.track_message_processing(metric_attr_req.request());
                if let Err(status) = read_request_shm_payload(
                    &stream_handler.shared_memory_manager,
                    stream_handler.isolate_id,
                    &mut req,
                ) {
                    let _ = stream_handler.response_tx.send(Err(status)).await.inspect_err(|_| {
                        log::error!(
                            "Failed to send error to StreamInvokeEz for isolate {}",
                            stream_handler.isolate_id
                        );
                    });
                    return;
                }
                if let Err(status) = restrictions_enforcer
                    .stream_validate_invoke_ez_req(&mut req, Some(Route::Remote))
                    .await
                {
                    log::error!(
                        "Stream validation failed for remote request on isolate {}: {:?}",
                        stream_handler.isolate_id,
                        status
                    );
                    return;
                }
                if to_outbound_tx.send(req).await.is_err() {
                    log::error!("Remote enforcer request channel closed.");
                    break;
                }
            }
        });

        let connect_result = handler
            .remote_streaming_connect(
                first_req_clone.control_plane_metadata.as_ref(),
                from_local_rx,
                self.timeout,
            )
            .await;

        // If remote stream can't be connected, return error to the caller.
        let mut from_outbound_rx = match connect_result {
            Ok(rx) => rx,
            Err(connect_error) => {
                let connect_status = match connect_error.downcast_ref::<Status>() {
                    Some(status) => status.clone(),
                    _ => Status::internal(format!(
                        "Error setting up remote stream: {connect_error:#?}"
                    )),
                };
                let _ = self.response_tx.send(Err(connect_status)).await;
                return;
            }
        };

        // Task to proxy responses from the remote enforcer to the local Isolate.
        let restrictions_enforcer = self.restrictions_enforcer.clone();
        let metrics = self.metrics.clone();
        tokio::spawn(async move {
            while let Some(response_result) = from_outbound_rx.recv().await {
                let _timer = metrics.track_message_processing(metric_attr.response());
                if restrictions_enforcer
                    .stream_validate_invoke_ez_resp(response_result.map_err(|e| {
                        match e.downcast_ref::<Status>() {
                            Some(status) => status.clone(),
                            _ => Status::internal(format!("Error from remote stream: {e:#?}")),
                        }
                    }))
                    .await
                    .is_err()
                {
                    log::info!("Client response channel closed.");
                    break;
                }
            }
        });
    }

    async fn handle_external_stream<S>(
        &self,
        first_req: InvokeEzRequest,
        mut invoke_req_stream: observed_stream::ObservedRequestStream<S, IsolateEzServiceMetrics>,
    ) where
        S: Stream<Item = Result<InvokeEzRequest, Status>> + Unpin + Send + 'static,
    {
        let metric_attr = invoke_req_stream.attributes().clone();

        log::debug!("Routing external stream for isolate {}", self.isolate_id);

        let connector = match get_connector(&self.external_proxy_connector, self.isolate_id) {
            Ok(c) => c,
            Err(status) => {
                log::error!("{}", status.message());
                let _ = self.response_tx.send(Err(*status)).await;
                return;
            }
        };

        // Create a channel to pipe all requests to the connector.
        let (to_connector_tx, to_connector_rx) = channel(CHANNEL_SIZE);

        // Spawn a task to pipe ALL requests (including the first one) to the connector.
        let restrictions_enforcer = self.restrictions_enforcer.clone();
        let metrics = self.metrics.clone();
        let metric_attr_req = metric_attr.clone();

        let stream_handler = self.clone();
        tokio::spawn(async move {
            {
                // Send the first request that we already consumed.
                let _timer = metrics.track_message_processing(metric_attr_req.request());
                if let Err(e) = to_connector_tx.send(first_req).await {
                    log::error!(
                        "Failed to send the first request to the connector. Error: {:?} Isolate Id: {:?}",
                        e,
                        restrictions_enforcer.isolate_id
                    );
                    // The channel likely closed or encountered another issue, so further operations will fail.
                    return;
                }
            }

            // Send the rest of the requests from the stream.
            while let Some(mut req) = invoke_req_stream.next().await {
                let _timer = metrics.track_message_processing(metric_attr_req.request());
                if let Err(status) = read_request_shm_payload(
                    &stream_handler.shared_memory_manager,
                    stream_handler.isolate_id,
                    &mut req,
                ) {
                    let _ = stream_handler.response_tx.send(Err(status)).await.inspect_err(|_| {
                        log::error!(
                            "Failed to send error to StreamInvokeEz for isolate {}",
                            stream_handler.isolate_id
                        );
                    });
                    return;
                }
                if let Err(status) = restrictions_enforcer
                    .stream_validate_invoke_ez_req(&mut req, Some(Route::External))
                    .await
                {
                    log::error!(
                        "Stream validation failed for external request on isolate {}: {:?}",
                        stream_handler.isolate_id,
                        status
                    );
                    return;
                }
                if let Err(e) = to_connector_tx.send(req).await {
                    log::error!(
                        "Failed to send a subsequent request to the connector. Channel error: {:?} Isolate Id: {:?}",
                        e,
                        restrictions_enforcer.isolate_id
                    );
                    // The connector channel is closed or in an error state, so break the loop.
                    break;
                }
            }
            log::info!("Finished piping requests to the external connector stream.");
        });

        // Get the response stream from the connector.
        let mut from_connector_stream = match connector
            .stream_proxy_external(self.isolate_id, to_connector_rx, self.timeout)
            .await
        {
            Ok(stream) => stream,
            Err(e) => {
                let _ = self
                    .response_tx
                    .send(Err(match e {
                        ExternalProxyConnectorError::StreamFailed(status) => *status,
                        _ => Status::internal(format!("Proxy RPC failed: {e:?}")),
                    }))
                    .await;
                return;
            }
        };

        // Spawn a task to pipe all responses from the connector back to the client.
        let restrictions_enforcer = self.restrictions_enforcer.clone();
        let metrics = self.metrics.clone();

        tokio::spawn(async move {
            while let Some(response_res) = from_connector_stream.recv().await {
                let _timer = metrics.track_message_processing(metric_attr.response());
                if restrictions_enforcer.stream_validate_invoke_ez_resp(response_res).await.is_err()
                {
                    log::info!("Client response channel closed.");
                    break;
                }
            }
        });
    }

    async fn handle_internal_stream<S>(
        &self,
        first_req: InvokeEzRequest,
        mut invoke_req_stream: observed_stream::ObservedRequestStream<S, IsolateEzServiceMetrics>,
    ) where
        S: Stream<Item = Result<InvokeEzRequest, Status>> + Unpin + Send + 'static,
    {
        let metric_attr = invoke_req_stream.attributes().clone();

        let junction_channel = self
            .isolate_junction
            .stream_invoke_isolate(Some(self.isolate_id), false, self.timeout)
            .await;
        let to_junction = junction_channel.client_to_junction;
        let mut from_junction = junction_channel.junction_to_client;

        let restrictions_enforcer = self.restrictions_enforcer.clone();
        let metrics = self.metrics.clone();
        let metric_attr_req = metric_attr.clone();

        let stream_handler = self.clone();
        tokio::spawn(async move {
            // First handle the initial request.
            {
                let _timer = metrics.track_message_processing(metric_attr_req.request());
                if to_junction.send(convert_to_isolate_request(first_req)).await.is_err() {
                    log::error!("Error while sending first InvokeEzRequest to junction");
                    return; // Exit this spawned task if sending the first request fails.
                }
            }

            // Handle the rest of the streaming requests.
            while let Some(mut invoke_ez_req) = invoke_req_stream.next().await {
                let _timer = metrics.track_message_processing(metric_attr_req.request());
                if let Err(status) = read_request_shm_payload(
                    &stream_handler.shared_memory_manager,
                    stream_handler.isolate_id,
                    &mut invoke_ez_req,
                ) {
                    let _ = stream_handler.response_tx.send(Err(status)).await.inspect_err(|_| {
                        log::error!(
                            "Failed to send error to StreamInvokeEz for isolate {}",
                            stream_handler.isolate_id
                        );
                    });
                    return;
                }
                if let Err(status) = restrictions_enforcer
                    .stream_validate_invoke_ez_req(&mut invoke_ez_req, Some(Route::Internal))
                    .await
                {
                    log::error!(
                        "Stream validation failed for internal request on isolate {}: {:?}",
                        stream_handler.isolate_id,
                        status
                    );
                    return;
                }
                if to_junction.send(convert_to_isolate_request(invoke_ez_req)).await.is_err() {
                    log::error!("Error while sending InvokeEzRequest to junction");
                    break;
                }
            }
        });

        let restrictions_enforcer = self.restrictions_enforcer.clone();
        let metrics = self.metrics.clone();
        tokio::spawn(async move {
            while let Some(invoke_isolate_response) = from_junction.recv().await {
                let _timer = metrics.track_message_processing(metric_attr.response());
                let response = invoke_isolate_response
                    .map(convert_to_invoke_ez_response)
                    .map_err(|e| e.to_tonic_status());
                if restrictions_enforcer.stream_validate_invoke_ez_resp(response).await.is_err() {
                    log::warn!("Error while sending InvokeEzResponse to Isolate");
                    break;
                }
            }
        });
    }

    async fn handle_unknown_stream(&self) {
        let _ = self
            .response_tx
            .send(Err(Status::not_found(
                "The requested service is not registered or the request is malformed.",
            )))
            .await;
    }
}

#[derive(Debug, Clone)]
struct RestrictionsEnforcer {
    isolate_id: IsolateId,
    isolate_service_mapper: IsolateServiceMapper,
    data_scope_requester: DataScopeRequester,
    manifest_validator: ManifestValidator,
    response_tx: Option<Sender<Result<InvokeEzResponse, Status>>>,
    shared_memory_manager: SharedMemManager,
    shm_payload_threshold: u64,
}

impl RestrictionsEnforcer {
    async fn validate_invoke_ez_req(&self, req: &mut InvokeEzRequest) -> Result<Route, Status> {
        if !self.isolate_id.is_ratified_isolate() {
            let current_scope_result = self
                .data_scope_requester
                .get_isolate_scope(GetIsolateScopeRequest { isolate_id: self.isolate_id })
                .await;
            match current_scope_result {
                Ok(get_isolate_scope_response) => {
                    let status = replace_and_validate_invoke_ez_request_scopes(
                        req,
                        get_isolate_scope_response.current_scope,
                    );
                    if status.code() != tonic::Code::Ok {
                        return Err(status);
                    }
                }
                Err(err) => {
                    return Err(Status::internal(err.to_string()));
                }
            }
        }

        let metadata = match req.control_plane_metadata.as_mut() {
            Some(meta) => meta,
            None => {
                return Err(Status::failed_precondition(
                    "Failed to find control plane metadata in InvokeEZ Request",
                ));
            }
        };

        // Populate destination_operator_domain on the request in case it is forwarded to another
        // EZ node.
        if metadata.destination_operator_domain.is_empty() {
            if let Some(node_operator_domain) = self.isolate_service_mapper.node_operator_domain() {
                metadata.destination_operator_domain = node_operator_domain.to_string();
            }
        }

        // `destination_ez_instance_id` pins the request to one concrete peer (e.g. an
        // `ip:port` or DNS address that are not known when the manifest is authored.
        // It selects *where* the request is delivered, but it must never
        // decide *whether* the request is allowed.
        let pinned_to_ez_instance = !metadata.destination_ez_instance_id.is_empty();

        let destination_isolate_service = match self
            .isolate_service_mapper
            .get_service_index(&IsolateServiceInfo {
                operator_domain: metadata.destination_operator_domain.clone(),
                service_name: metadata.destination_service_name.clone(),
                isolate_name: metadata.destination_isolate_name.clone(),
                publisher_id: metadata.destination_publisher_id.clone(),
            })
            .await
        {
            Some(destination_isolate_service) => destination_isolate_service,
            None => {
                let detailed_err_msg = format!(
                    "Failed to find destination isolate service index for {}.{} (method: {}) in InvokeEZ Request from Isolate {}",
                    metadata.destination_operator_domain,
                    metadata.destination_service_name,
                    metadata.destination_method_name,
                    self.isolate_id
                );
                return Err(Status::failed_precondition(detailed_err_msg));
            }
        };

        let validation_response = match self
            .manifest_validator
            .validate_backend_dependency(ValidateBackendDependencyRequest {
                binary_services_index: self.isolate_id.get_binary_services_index(),
                destination_isolate_service,
            })
            .await
        {
            Ok(response) => response,
            Err(err) => {
                let detailed_err_msg = format!(
                    "Communication to the target backend dependency {}.{}.{} is not allowed as it is not defined in the EzManifest (Error: {}). Isolate attempting communication: {}",
                    metadata.destination_operator_domain,
                    metadata.destination_service_name,
                    metadata.destination_method_name,
                    err,
                    self.isolate_id
                );
                return Err(Status::failed_precondition(detailed_err_msg));
            }
        };
        metadata.target_label = validation_response.target_label.unwrap_or_default();

        let route = destination_isolate_service.get_request_route();

        if pinned_to_ez_instance {
            // A service defined in the isolate's own binary manifest (e.g.
            // peer-to-peer / cross-replica workers) is indexed as
            // Route::Internal locally, but can be called remotely via
            // destination_ez_instance_id when declared as a backend dependency.
            let is_peer_replica_service = destination_isolate_service
                .get_binary_services_index()
                .is_some_and(|idx| idx == self.isolate_id.get_binary_services_index());

            if route != Route::Remote && !is_peer_replica_service {
                let detailed_err_msg = format!(
                    "destination_ez_instance_id is only permitted for Route::Remote dependencies; target {}.{} has route {:?}",
                    metadata.destination_operator_domain,
                    metadata.destination_service_name,
                    route
                );
                return Err(Status::failed_precondition(detailed_err_msg));
            }
            return Ok(Route::Remote);
        }

        Ok(route)
    }

    async fn stream_validate_invoke_ez_req(
        &self,
        req: &mut InvokeEzRequest,
        expected_route: Option<Route>,
    ) -> Result<Route, Status> {
        // TODO: b/509551958 - add support for shared mem payloads in streaming path
        let Some(ref response_tx) = self.response_tx else {
            let status =
                Status::internal("Streaming enforcer invoked without response transmitter");
            log::error!("{}", status.message());
            return Err(status);
        };

        let route = match self.validate_invoke_ez_req(req).await {
            Ok(route) => route,
            Err(status) => {
                let _ = response_tx.send(Err(status.clone())).await;
                return Err(status);
            }
        };
        // TODO(b/582855288): Pin destination service and target_label per stream so subsequent
        // messages cannot switch to another declared dependency mid-stream.
        if let Some(expected) = expected_route {
            if route != expected {
                let detailed_err_msg = format!(
                    "Mid-stream route mismatch: established stream route is {:?}, but request resolved to {:?}",
                    expected, route
                );
                let status = Status::failed_precondition(detailed_err_msg);
                let _ = response_tx.send(Err(status.clone())).await;
                return Err(status);
            }
        }
        Ok(route)
    }

    async fn validate_invoke_ez_resp(&self, resp: &InvokeEzResponse) -> Result<(), Status> {
        let mut strictest_scope = DataScopeType::Unspecified;
        if let Some(ez_response_scope) = &resp.ez_response_iscope {
            strictest_scope = get_strictest_scope(ez_response_scope);
            if strictest_scope == DataScopeType::Unspecified {
                return Err(Status::failed_precondition("Unspecified scope in InvokeEZ Response"));
            }
        } else if resp.ez_response_payload.is_some() {
            return Err(Status::failed_precondition("No scopes mentioned for the payload"));
        } else if resp.ez_response_payload.is_none() {
            log::warn!(
                "Received empty payload+scope in InvokeEzResponse, allowing with no scope checks"
            );
            return Ok(());
        }

        self.data_scope_requester
            .validate_isolate_scope(ValidateIsolateRequest {
                isolate_id: self.isolate_id,
                requested_scope: strictest_scope,
            })
            .await
            .map_err(|e| {
                Status::permission_denied(format!(
                    "Failed to validate isolate scope for InvokeEZ Response {e:?}"
                ))
            })?;

        Ok(())
    }

    async fn stream_validate_invoke_ez_resp(
        &self,
        response: Result<InvokeEzResponse, Status>,
    ) -> Result<(), ()> {
        let Some(ref response_tx) = self.response_tx else {
            log::error!("Streaming enforcer invoked without response transmitter");
            return Err(());
        };

        let shared_memory_manager = self.shared_memory_manager.clone();
        let isolate_id = self.isolate_id;
        let shm_payload_threshold = self.shm_payload_threshold;
        let final_response = async move {
            let mut resp = response?;
            self.validate_invoke_ez_resp(&resp).await?;
            maybe_convert_to_shm(
                &shared_memory_manager,
                isolate_id,
                shm_payload_threshold,
                &mut resp,
            )
            .await;
            Ok(resp)
        }
        .await;
        response_tx.send(final_response).await.map_err(|_| ())
    }
}

/// Freezes the creator's scope and resolves the scope of the data it writes into a new share.
async fn resolve_share_scope(
    manifest_validator: &ManifestValidator,
    isolate_state_manager: &IsolateStateManager,
    data_scope_requester: &DataScopeRequester,
    isolate_id: IsolateId,
    declared_scope: DataScopeType,
) -> Result<DataScopeType, Status> {
    if isolate_id.is_ratified_isolate() {
        if declared_scope == DataScopeType::Unspecified {
            return Err(Status::invalid_argument(
                "Ratified Isolates must declare a share DataScope",
            ));
        }
        manifest_validator
            .validate_output_scope(ValidateManifestOutputScopeRequest {
                binary_services_index: isolate_id.get_binary_services_index(),
                emitted_scope: declared_scope,
            })
            .await
            .map_err(|e| Status::permission_denied(e.to_string()))?;
    }

    isolate_state_manager.freeze_scope(FreezeIsolateScopeRequest { isolate_id }).await.map_err(
        |e| Status::permission_denied(format!("Failed to freeze sender scope: {:?}", e)),
    )?;

    if isolate_id.is_ratified_isolate() {
        return Ok(declared_scope);
    }
    data_scope_requester
        .get_isolate_scope(GetIsolateScopeRequest { isolate_id })
        .await
        .map(|response| response.current_scope)
        .map_err(|e| Status::internal(format!("Failed to get sender scope: {:?}", e)))
}

/// Resolves the share scope and creates the shared memory region.
async fn create_memshare(
    manifest_validator: &ManifestValidator,
    isolate_state_manager: &IsolateStateManager,
    data_scope_requester: &DataScopeRequester,
    shared_memory_manager: &SharedMemManager,
    isolate_id: IsolateId,
    request: CreateMemshareRequest,
) -> Result<CreateMemshareResponse, Status> {
    let declared_scope = request.data_scope.as_ref().map(|s| s.scope_type()).unwrap_or_default();
    let data_scope = resolve_share_scope(
        manifest_validator,
        isolate_state_manager,
        data_scope_requester,
        isolate_id,
        declared_scope,
    )
    .await?;
    shared_memory_manager.create_shared_mem_file(isolate_id, request.region_size, data_scope).await
}

fn convert_to_isolate_request(invoke_ez_req: InvokeEzRequest) -> InvokeIsolateRequest {
    InvokeIsolateRequest {
        control_plane_metadata: invoke_ez_req.control_plane_metadata,
        isolate_input_iscope: invoke_ez_req.isolate_request_iscope,
        isolate_input: invoke_ez_req.isolate_request_payload,
    }
}

fn convert_to_invoke_ez_response(
    invoke_isolate_response: InvokeIsolateResponse,
) -> InvokeEzResponse {
    InvokeEzResponse {
        control_plane_metadata: invoke_isolate_response.control_plane_metadata,
        ez_response_iscope: invoke_isolate_response.isolate_output_iscope,
        ez_response_payload: invoke_isolate_response.isolate_output,
        response_extensions: invoke_isolate_response.response_extensions,
    }
}

fn get_connector(
    connector_option: &Option<Box<dyn ExternalProxyChannel>>,
    isolate_id: IsolateId,
) -> Result<&dyn ExternalProxyChannel, Box<Status>> {
    match connector_option {
        Some(connector) => Ok(connector.as_ref()),
        None => Err(Box::new(Status::failed_precondition(format!(
            "External call for isolate {} failed: No external proxy is configured.",
            isolate_id
        )))),
    }
}

/// Reads the shared memory payload from an [`InvokeEzRequest`], converts the delivery method back to
/// inline data, and returns an error if reading from shared memory fails.
fn read_request_shm_payload(
    shared_memory_manager: &SharedMemManager,
    isolate_id: IsolateId,
    req: &mut InvokeEzRequest,
) -> Result<(), Status> {
    // No payload or unknown delivery method, nothing to do.
    let Some(hybrid) = &mut req.isolate_request_payload else {
        return Ok(());
    };
    // If the delivery method is not shared memory, nothing to do, leave as inline.
    let Some(DeliveryMethod::ShmData(shm_data)) = &mut hybrid.delivery_method else {
        return Ok(());
    };

    // Read the payload out of SHM, return an error if the read fails.
    let data = shared_memory_manager
        .read_from_isolate(isolate_id, &shm_data.slots)
        .map_err(|e| Status::internal(format!("Failed to read from SHM: {e:#?}")))?;

    // Convert delivery method from shared memory back to inline data to forward to the proxies.
    hybrid.delivery_method =
        Some(DeliveryMethod::InlineData(EzPayloadData { datagrams: vec![data] }));
    Ok(())
}

/// Attempts to convert the response payload to a shared memory payload if its size is greater
/// than or equal to the `shm_payload_threshold`.
///
/// If writing to shared memory fails, the system logs an error and falls back to sending the
/// payload over inline data (i.e., gRPC over UDS).
async fn maybe_convert_to_shm(
    shared_memory_manager: &SharedMemManager,
    isolate_id: IsolateId,
    shm_payload_threshold: u64,
    invoke_ez_response: &mut InvokeEzResponse,
) {
    let Some(hybrid) = &mut invoke_ez_response.ez_response_payload else { return };
    let Some(DeliveryMethod::InlineData(inline)) = &mut hybrid.delivery_method else { return };
    let Some(first_datagram) = inline.datagrams.first() else { return };

    let payload_bytes = &first_datagram[..];
    if (payload_bytes.len() as u64) < shm_payload_threshold {
        return;
    }

    match shared_memory_manager.write_to_isolate(isolate_id, payload_bytes).await {
        Ok(slots) => {
            hybrid.delivery_method = Some(DeliveryMethod::ShmData(ShmSlotData { slots }));
        }
        Err(e) => {
            log::error!(
                "Failed to write to SHM, falling back to sending payload over inline data: {:?}",
                e
            );
        }
    }
}
