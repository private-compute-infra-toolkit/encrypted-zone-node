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

use anyhow::{Context, Result};
use boring::ssl::SslConnector;
use hyper_util::rt::tokio::TokioIo;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixStream;
use tokio_retry::strategy::ExponentialBackoff;
use tokio_retry::Retry;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

pub const DEFAULT_CONNECT_RETRY_DELAY_MS: u64 = 1000;
pub const DEFAULT_CONNECT_RETRY_SCALING: u64 = 2;
pub const DEFAULT_CONNECT_RETRY_COUNT: usize = 30;
pub const DEFAULT_POOL_SIZE: usize = 8;
pub const DEFAULT_MAX_HEADER_LIST_SIZE: u32 = 32 * 1024 * 1024;

pub const INITIAL_STREAM_WINDOW_SIZE: u32 = 64 * 1024 * 1024; // 64 MiB
pub const INITIAL_CONNECTION_WINDOW_SIZE: u32 = 128 * 1024 * 1024; // 128 MiB

pub const ENV_PROXY_CONNECT_RETRY_DELAY_MS: &str = "PROXY_CONNECT_RETRY_DELAY_MS";
pub const ENV_PROXY_CONNECT_RETRY_COUNT: &str = "PROXY_CONNECT_RETRY_COUNT";
pub const ENV_PROXY_CONNECT_RETRY_SCALING: &str = "PROXY_CONNECT_RETRY_SCALING";

const TLS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Configuration options for outbound TLS gRPC channels.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TlsChannelOptions {
    /// Initial maximum number of locally initiated HTTP/2 send streams allowed before
    /// receiving the server's initial `SETTINGS` frame. When `None`, uses `hyper`'s default.
    /// Setting this to `Some(0)` holds outbound request `HEADERS`/`DATA` frames until the
    /// server's initial `SETTINGS` frame arrives.
    pub http2_initial_max_send_streams: Option<usize>,
}

/// Holds a pool of tonic::Channels to a gRPC server.
/// Provides an interface for round-robin selection of channels.
#[derive(Clone, Debug)]
pub struct GrpcChannelPool {
    channels: Vec<Channel>,
    next_idx: Arc<AtomicUsize>,
}

impl GrpcChannelPool {
    /// Creates a new GrpcChannelPool, establishing a connection to the given address.
    ///
    /// This function supports both TCP and Unix Domain Socket (UDS) connections.
    /// It includes a configurable retry mechanism with exponential backoff.
    pub async fn new(
        address: String,
        pool_size: usize,
        retry_count: usize,
        retry_delay_ms: u64,
        retry_scaling: u64,
    ) -> Result<Self> {
        let mut channels = Vec::new();
        for _ in 0..pool_size {
            channels
                .push(connect(address.clone(), retry_count, retry_delay_ms, retry_scaling).await?);
        }
        Ok(Self { channels, next_idx: Arc::new(AtomicUsize::new(0)) })
    }

    /// Creates a new GrpcChannelPool by reading retry configuration from environment variables.
    pub async fn new_from_env(address: &str) -> Result<Self> {
        let retry = retry_config_from_env();
        Self::new(
            address.to_string(),
            DEFAULT_POOL_SIZE,
            retry.retry_count,
            retry.retry_delay_ms,
            retry.retry_scaling,
        )
        .await
    }

    /// Creates a new GrpcChannelPool with TLS enabled, establishing a connection to the given address.
    ///
    /// This function supports UDS connections with TLS (and will fail for TCP connections with TLS).
    /// It includes a configurable retry mechanism with exponential backoff.
    pub async fn new_tls(
        address: String,
        pool_size: usize,
        retry_count: usize,
        retry_multiplier: u64,
        retry_initial_delay_ms: u64,
        ssl_connector: SslConnector,
        sni: String,
    ) -> Result<Self> {
        Self::new_tls_with_options(
            address,
            pool_size,
            RetryConfig {
                retry_count,
                retry_delay_ms: retry_initial_delay_ms,
                retry_scaling: retry_multiplier,
            },
            ssl_connector,
            sni,
            TlsChannelOptions::default(),
        )
        .await
    }

    async fn new_tls_with_options(
        address: String,
        pool_size: usize,
        retry: RetryConfig,
        ssl_connector: SslConnector,
        sni: String,
        options: TlsChannelOptions,
    ) -> Result<Self> {
        let mut channels = Vec::new();
        for _ in 0..pool_size {
            channels.push(
                connect_tls_with_options(
                    address.clone(),
                    retry.retry_count,
                    retry.retry_scaling,
                    retry.retry_delay_ms,
                    ssl_connector.clone(),
                    sni.clone(),
                    options,
                )
                .await?,
            );
        }
        Ok(Self { channels, next_idx: Arc::new(AtomicUsize::new(0)) })
    }

    /// Creates a new GrpcChannelPool with TLS enabled by reading retry configuration from environment variables.
    pub async fn new_tls_from_env(
        address: &str,
        ssl_connector: SslConnector,
        sni: String,
    ) -> Result<Self> {
        Self::new_tls_from_env_with_options(
            address,
            ssl_connector,
            sni,
            TlsChannelOptions::default(),
        )
        .await
    }

    /// Creates a new GrpcChannelPool with TLS enabled and explicit TLS channel options by reading
    /// retry configuration from environment variables.
    pub async fn new_tls_from_env_with_options(
        address: &str,
        ssl_connector: SslConnector,
        sni: String,
        options: TlsChannelOptions,
    ) -> Result<Self> {
        let retry = retry_config_from_env();
        Self::new_tls_with_options(
            address.to_string(),
            DEFAULT_POOL_SIZE,
            retry,
            ssl_connector,
            sni,
            options,
        )
        .await
    }

    /// Method to get the next channel in line.
    ///
    /// Utilizes round-robin for load balancing by default.
    pub fn next_channel(&self) -> Channel {
        let idx = self.next_idx.fetch_add(1, Ordering::Relaxed) % self.channels.len();
        self.channels[idx].clone()
    }
}

/// Establishes a connection to a gRPC service and returns the channel.
///
/// This function supports both TCP and Unix Domain Socket (UDS) connections.
/// It includes a configurable retry mechanism with exponential backoff.
async fn connect(
    address: String,
    retry_count: usize,
    retry_delay_ms: u64,
    retry_scaling: u64,
) -> Result<Channel> {
    log::info!("Attempting to connect to gRPC service at {}...", address);

    // TokioRetry's ExponentialBackoff arguments swap the from and factor usage.
    let retry_strategy =
        ExponentialBackoff::from_millis(retry_scaling).factor(retry_delay_ms).take(retry_count);

    let channel = if let Some(path) = address.strip_prefix("unix:") {
        connect_uds(path, retry_strategy).await?
    } else {
        connect_tcp(&address, retry_strategy).await?
    };

    log::info!("Successfully connected to gRPC service at {}.", address);
    Ok(channel)
}

struct RetryConfig {
    retry_count: usize,
    retry_delay_ms: u64,
    retry_scaling: u64,
}

fn retry_config_from_env() -> RetryConfig {
    let retry_delay_ms = std::env::var(ENV_PROXY_CONNECT_RETRY_DELAY_MS)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_CONNECT_RETRY_DELAY_MS);
    let retry_count = std::env::var(ENV_PROXY_CONNECT_RETRY_COUNT)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_CONNECT_RETRY_COUNT);
    let retry_scaling = std::env::var(ENV_PROXY_CONNECT_RETRY_SCALING)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_CONNECT_RETRY_SCALING);
    RetryConfig { retry_count, retry_delay_ms, retry_scaling }
}

/// Establishes a single TLS-enabled connection to a gRPC service by reading retry configuration
/// from environment variables.
pub async fn connect_tls_from_env(
    address: &str,
    ssl_connector: SslConnector,
    sni: String,
) -> Result<Channel> {
    connect_tls_from_env_with_options(address, ssl_connector, sni, TlsChannelOptions::default())
        .await
}

/// Establishes a single TLS-enabled connection to a gRPC service with explicit TLS channel
/// options by reading retry configuration from environment variables.
pub async fn connect_tls_from_env_with_options(
    address: &str,
    ssl_connector: SslConnector,
    sni: String,
    options: TlsChannelOptions,
) -> Result<Channel> {
    let retry = retry_config_from_env();
    connect_tls_with_options(
        address.to_string(),
        retry.retry_count,
        retry.retry_scaling,
        retry.retry_delay_ms,
        ssl_connector,
        sni,
        options,
    )
    .await
}

/// Establishes a single TLS-enabled connection to a gRPC service with configurable retry
/// parameters and returns the channel.
pub async fn connect_tls(
    address: String,
    retry_count: usize,
    retry_multiplier: u64,
    initial_delay_ms: u64,
    ssl_connector: SslConnector,
    sni: String,
) -> Result<Channel> {
    connect_tls_with_options(
        address,
        retry_count,
        retry_multiplier,
        initial_delay_ms,
        ssl_connector,
        sni,
        TlsChannelOptions::default(),
    )
    .await
}

/// Establishes a single TLS-enabled connection to a gRPC service with configurable retry
/// parameters and explicit TLS channel options, returning the channel.
pub async fn connect_tls_with_options(
    address: String,
    retry_count: usize,
    retry_multiplier: u64,
    initial_delay_ms: u64,
    ssl_connector: SslConnector,
    sni: String,
    options: TlsChannelOptions,
) -> Result<Channel> {
    log::info!("Attempting to connect to gRPC service (TLS) at {}...", address);

    // TokioRetry's ExponentialBackoff arguments swap the from and factor usage.
    let retry_strategy = ExponentialBackoff::from_millis(retry_multiplier)
        .factor(initial_delay_ms)
        .take(retry_count);

    let channel = if let Some(path) = address.strip_prefix("unix:") {
        connect_uds_tls(path, retry_strategy, ssl_connector, sni, options).await?
    } else {
        anyhow::bail!("TLS over TCP is not supported yet.");
    };

    log::info!("Successfully connected to gRPC service (TLS) at {}.", address);
    Ok(channel)
}

/// Creates an endpoint for a Unix Domain Socket with a specified header list size.
///
/// When `is_proxied_tunnel` is true, disables HTTP/2 adaptive windowing and sets 64MiB/128MiB
/// initial window sizes. When `http2_initial_max_send_streams` is `Some(val)`, configures HTTP/2
/// `initial_max_send_streams(val)` on the endpoint (setting `0` holds outbound request frames
/// until the server's initial `SETTINGS` frame arrives).
fn create_uds_endpoint(
    header_list_size: u32,
    is_proxied_tunnel: bool,
    http2_initial_max_send_streams: Option<usize>,
) -> Result<Endpoint> {
    // UDS connections in tonic require a URI, but the host part is ignored.
    // We use http://localhost as a base URI and use the captured socket_path for connecting.
    let mut builder = Endpoint::from_static("http://localhost");
    if is_proxied_tunnel {
        // When tunneling mTLS over UDS through EZ Proxy and Stubby, the effective RTT is
        // determined by the datacenter network and proxy hops. Hyper's adaptive BDP algorithm
        // misbehaves over this hybrid UDS-RPC tunnel. We disable adaptive windowing and set
        // a larger static initial window to prevent sender-side flow control starvation.
        // TODO(b/556385356): Allow overriding window sizes via environment variables if needed.
        builder = builder
            .http2_adaptive_window(false)
            .initial_stream_window_size(INITIAL_STREAM_WINDOW_SIZE)
            .initial_connection_window_size(INITIAL_CONNECTION_WINDOW_SIZE);
    }
    if let Some(initial_max_send_streams) = http2_initial_max_send_streams {
        builder = builder.http2_initial_max_send_streams(initial_max_send_streams);
    }
    Ok(builder.http2_max_header_list_size(header_list_size))
}

/// Handles connecting to a service via a Unix Domain Socket.
async fn connect_uds(
    path: &str,
    retry_strategy: impl Iterator<Item = Duration> + Clone,
) -> Result<Channel> {
    // Normalize path in case it starts with // (e.g. from unix:///path)
    let path = path.strip_prefix("//").unwrap_or(path);
    let socket_path = std::path::PathBuf::from(path);

    let connect_action = || {
        let socket_path = socket_path.clone();
        async move {
            // UDS connections in tonic require a URI, but the host part is ignored.
            // We use http://localhost as a base URI and use the captured socket_path for connecting.
            create_uds_endpoint(
                DEFAULT_MAX_HEADER_LIST_SIZE,
                /*is_proxied_tunnel=*/ false,
                /*http2_initial_max_send_streams=*/ None,
            )?
            .connect_with_connector(service_fn(move |_: Uri| {
                let socket_path = socket_path.clone();
                async move {
                    Ok::<_, std::io::Error>(TokioIo::new(UnixStream::connect(socket_path).await?))
                }
            }))
            .await
            .context("Failed to connect to UDS endpoint")
        }
    };

    Retry::start(retry_strategy, connect_action).await
}

/// Handles connecting to a service via a Unix Domain Socket with TLS.
async fn connect_uds_tls(
    path: &str,
    retry_strategy: impl Iterator<Item = Duration> + Clone,
    ssl_connector: SslConnector,
    sni: String,
    options: TlsChannelOptions,
) -> Result<Channel> {
    // Normalize path to prevent redundant slashes and enable the fallback option
    // (Unix domain socket behavior). Example: "unix:///tmp/socket" or "unix:/tmp/socket"
    let path = path.strip_prefix("//").unwrap_or(path);
    let socket_path = std::path::PathBuf::from(path);

    let connect_action = || {
        let socket_path = socket_path.clone();
        let ssl_connector = ssl_connector.clone();
        let sni = sni.clone();
        async move {
            // The endpoint URI is unused because we use a custom connector.
            // However, it still expects a valid HTTP URI.
            let endpoint = create_uds_endpoint(
                DEFAULT_MAX_HEADER_LIST_SIZE,
                /*is_proxied_tunnel=*/ true,
                options.http2_initial_max_send_streams,
            )?;
            // When the SNI is a standard domain or service name, set it as the HTTP/2 authority
            // (e.g. for application-level authorization or virtual host routing).
            //
            // For cross-replica and peer worker communication, the SNI may be prefixed with a
            // physical instance or cluster path that contains slashes or colons. Because these
            // cannot be parsed as valid HTTP/2 URI authorities, we fall back to the default origin.
            // The full SNI is still conveyed to the transport proxy in the TLS ClientHello via
            // `ssl.set_hostname(&sni)` below.
            //
            // Note: Instance-prefixed SNIs that fall back to the default origin do not propagate
            // an HTTP/2 :authority header and are not compatible with upstream authorization
            // schemes that rely on :authority verification.
            let endpoint = match Uri::try_from(format!("http://{sni}")) {
                Ok(origin_uri) => endpoint.origin(origin_uri),
                Err(e) => {
                    log::warn!(
                        "SNI {:?} cannot be parsed into HTTP/2 origin URI ({:?}), using default origin",
                        sni,
                        e
                    );
                    endpoint
                }
            };
            endpoint
                .connect_with_connector(service_fn(move |_uri: Uri| {
                    let socket_path = socket_path.clone();
                    let ssl_connector = ssl_connector.clone();
                    let sni = sni.clone();
                    async move {
                        let stream = UnixStream::connect(socket_path).await?;
                        // SNI carries the peer isolate information and not used for hostname verification.
                        // Disabling verify_hostname because SNI will not match the certificate.
                        // ssl_connector.config() is a single-use object and should be called per connection.
                        let tls_future = tokio_boring::connect(
                            ssl_connector
                                .configure()
                                .map_err(std::io::Error::other)?
                                .verify_hostname(false),
                            &sni,
                            stream,
                        );
                        let tls_stream = tokio::time::timeout(TLS_CONNECT_TIMEOUT, tls_future)
                            .await
                            .map_err(|_| {
                                std::io::Error::new(
                                    std::io::ErrorKind::TimedOut,
                                    format!(
                                        "tokio_boring::connect timed out after {:?}",
                                        TLS_CONNECT_TIMEOUT
                                    ),
                                )
                            })?
                            .map_err(std::io::Error::other)?;
                        Ok::<_, std::io::Error>(TokioIo::new(tls_stream))
                    }
                }))
                .await
                .context("Failed to connect to UDS TLS endpoint")
        }
    };

    Retry::start(retry_strategy, connect_action).await
}

/// Handles connecting to a service via TCP.
async fn connect_tcp(
    address: &str,
    retry_strategy: impl Iterator<Item = Duration> + Clone,
) -> Result<Channel> {
    let endpoint = Channel::from_shared(address.to_owned())
        .with_context(|| format!("Invalid TCP address URI: {}", address))?;

    let connect_action =
        || async { endpoint.connect().await.context("Failed to connect to TCP endpoint") };

    Retry::start(retry_strategy, connect_action).await
}

/// Extracts the `grpc-timeout` header from gRPC metadata.
/// If parsing fails, logs a debug message and returns `None`.
pub fn get_grpc_timeout_or_log(headers: &tonic::metadata::MetadataMap) -> Option<Duration> {
    try_parse_grpc_timeout(headers).unwrap_or_else(|e| {
        log::debug!("Failed to parse grpc-timeout header: {e}");
        None
    })
}

/// Parses the `grpc-timeout` header from gRPC metadata.
/// Follows the gRPC HTTP/2 spec for timeout encodings.
pub fn try_parse_grpc_timeout(headers: &tonic::metadata::MetadataMap) -> Result<Option<Duration>> {
    match headers.get("grpc-timeout") {
        Some(val) => {
            let s = val.to_str().context("Invalid grpc-timeout header format")?;
            if s.is_empty() {
                anyhow::bail!("grpc-timeout header value is empty");
            }
            if s.len() < 2 {
                anyhow::bail!("Invalid grpc-timeout format: too short");
            }
            let (timeout_value, timeout_unit) = s.split_at(s.len() - 1);
            let parsed_value: u64 = timeout_value
                .parse()
                .with_context(|| format!("Invalid number in grpc-timeout: {timeout_value}"))?;

            match timeout_unit {
                "H" => Ok(Some(Duration::from_secs(parsed_value * 60 * 60))),
                "M" => Ok(Some(Duration::from_secs(parsed_value * 60))),
                "S" => Ok(Some(Duration::from_secs(parsed_value))),
                "m" => Ok(Some(Duration::from_millis(parsed_value))),
                "u" => Ok(Some(Duration::from_micros(parsed_value))),
                "n" => Ok(Some(Duration::from_nanos(parsed_value))),
                _ => anyhow::bail!("Invalid unit in grpc-timeout: {timeout_unit}"),
            }
        }
        None => Ok(None),
    }
}
