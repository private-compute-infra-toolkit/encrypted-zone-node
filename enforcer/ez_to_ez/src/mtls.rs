// Copyright 2026 Google LLC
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

use anyhow::{anyhow, ensure, Context, Result};
use boring::ec::{EcGroup, EcKey};
use boring::hash::MessageDigest;
use boring::nid::Nid;
use boring::pkey::{PKey, Private};
use boring::ssl::{
    select_next_proto, AlpnError, SslAcceptor, SslConnector, SslMethod, SslVerifyMode,
};
use boring::x509::store::X509StoreBuilder;
use boring::x509::{X509Ref, X509Req, X509};
use ez_mtls_proto::enforcer::v1::ez_mtls_service_client::EzMtlsServiceClient;
use ez_mtls_proto::enforcer::v1::{GetCertificateRequest, PolicyHint};
use grpc_connector::GrpcChannelPool;
use manifest_proto::enforcer::v1::{ez_manifest::ManifestType, EzManifest};
use setup_isolate_client::SetupIsolateClient;
use setup_isolate_proto::enforcer::v2::FetchTlsCertificateRequest;
use sha2::Digest;
use std::collections::HashSet;
use std::sync::Arc;

const HASH_VERSION: &str = "a";
const ALPN_H2_WIRE: &[u8] = b"\x02h2";

/// Sentinel SPIFFE URI required exclusively on peer leaves anchored at an unattested fallback root.
pub const UNATTESTED_FALLBACK_SPIFFE_ID: &str = concat!(
    "spiffe://untrusted-operator.untrusted-domain/operator/untrusted-operator/",
    "role/publisher/untrusted/role/workload/untrusted-fallback"
);

pub use manifest_parser::v2::IsolateIdentity;

/// Generates a Server Name Indication (SNI) string based on the provided parameters.
///
/// The resulting SNI is designed to be compatible with DNS hostname parsing rules.
/// To achieve this, a secure identifier is generated using a SHA-256 checksum over the
/// `isolate_name`, `publisher_id`, and `operator_domain` (including their lengths to
/// prevent collision vulnerabilities). The first 16 bytes of this hash are hex-encoded,
/// producing a 32-character string that is safely embedded within the SNI along with
/// the `ez_instance_id` and `trust_domain` using DNS-valid delimiters (`-` and `.`).
pub fn sni(
    ez_instance_id: &str,
    isolate_name: &str,
    publisher_id: &str,
    operator_domain: &str,
    trust_domain: &str,
) -> String {
    let mut hasher = sha2::Sha256::new();
    sha2::Digest::update(&mut hasher, isolate_name.as_bytes());
    sha2::Digest::update(&mut hasher, format!("{}", isolate_name.len()).as_bytes());
    sha2::Digest::update(&mut hasher, "/".as_bytes());
    sha2::Digest::update(&mut hasher, publisher_id.as_bytes());
    sha2::Digest::update(&mut hasher, format!("{}", publisher_id.len()).as_bytes());
    sha2::Digest::update(&mut hasher, "/".as_bytes());
    sha2::Digest::update(&mut hasher, operator_domain.as_bytes());
    sha2::Digest::update(&mut hasher, format!("{}", operator_domain.len()).as_bytes());
    let hash = sha2::Digest::finalize(hasher);
    format!(
        "{}--{}-{}.{}",
        ez_instance_id,
        // {:x02x} converts the raw bytes into HEX format using 2 characters to
        // represent each byte therefore, the final length of the hash is 32.
        hash[..16].iter().map(|b| format!("{:02x}", b)).collect::<String>(),
        HASH_VERSION,
        trust_domain
    )
}

/// Extracts the isolate identities from an EzManifest.
pub fn extract_sni_params(manifest: &EzManifest) -> Vec<IsolateIdentity> {
    if let Some(ManifestType::BundleManifest(bundle_manifest)) = &manifest.manifest_type {
        bundle_manifest.manifests.iter().flat_map(extract_sni_params).collect()
    } else {
        vec![IsolateIdentity::new(manifest.isolate_name.clone(), manifest.publisher_id.clone())]
    }
}

/// A generic stream that wraps UDS or TCP, and satisfies Tonic `Connected`.
///
/// This wrapper is required because `tokio_boring::SslStream` does not natively implement
/// `tonic::transport::server::Connected`, which Tonic's server expects to read peer
/// connection information (e.g., remote address). We delegate reads/writes to `SslStream`
/// and forward `ConnectInfo` from the underlying stream (UDS or TCP) to Tonic.
pub struct BoringTlsStream<S> {
    inner: tokio_boring::SslStream<S>,
}

impl<S> BoringTlsStream<S> {
    /// Creates a new `BoringTlsStream` wrapping the underlying `SslStream`.
    pub fn new(inner: tokio_boring::SslStream<S>) -> Self {
        Self { inner }
    }
}

impl<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> tokio::io::AsyncRead
    for BoringTlsStream<S>
{
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite
    for BoringTlsStream<S>
{
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

// Connected is required by serve_with_incoming.
impl<S: tonic::transport::server::Connected> tonic::transport::server::Connected
    for BoringTlsStream<S>
{
    type ConnectInfo = S::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.inner.get_ref().connect_info()
    }
}

#[derive(Clone, Debug, Default)]
pub struct EzMtlsManagerConfig {
    /// Path to read the mTLS private key in pem format.
    pub mtls_key_path: Option<String>,
    /// Path to read the CSR in der format.
    pub csr_path: Option<String>,
    /// Address to talk to EZ proxy.
    pub proxy_address: Option<String>,
    /// Client to talk to Setup Isolate. If set, generates the private key and CSR
    /// in memory and fetches the mTLS certificate from the Setup Isolate instead of
    /// reading from disk and proxy.
    pub setup_isolate_client: Option<SetupIsolateClient>,
    /// Allowlist of peer EZ node SPIFFE IDs permitted for mTLS communication.
    pub allowed_peer_identities: Vec<String>,
}

impl EzMtlsManagerConfig {
    // TODO(b/535256367): Deprecate this once static mTLS cert fetching via proxy is removed.
    pub fn new_with_proxy(
        mtls_key_path: String,
        csr_path: String,
        proxy_address: String,
        allowed_peer_identities: Option<Vec<String>>,
    ) -> Self {
        Self {
            mtls_key_path: Some(mtls_key_path),
            csr_path: Some(csr_path),
            proxy_address: Some(proxy_address),
            setup_isolate_client: None,
            allowed_peer_identities: allowed_peer_identities.unwrap_or_default(),
        }
    }

    pub fn new_with_setup_isolate(
        setup_isolate_client: SetupIsolateClient,
        allowed_peer_identities: Option<Vec<String>>,
    ) -> Self {
        Self {
            mtls_key_path: None,
            csr_path: None,
            proxy_address: None,
            setup_isolate_client: Some(setup_isolate_client),
            allowed_peer_identities: allowed_peer_identities.unwrap_or_default(),
        }
    }
}

/// A manager that holds the mTLS certificate, private key, trust anchors, and SPIFFE identity.
#[derive(Clone)]
pub struct EzMtlsManager {
    // Leaf private key for mTLS encryption.
    leaf_private_key: PKey<Private>,
    // Vector of X509 certificates.
    // The leaf certificate is at index 0, followed by intermediate certificates.
    cert_chain: Vec<X509>,
    // Trust anchors for certificate verification (used for outbound connections).
    trust_anchors: Vec<X509>,
    // Attested-only trust anchors for inbound connections (excludes unattested fallback roots).
    inbound_trust_anchors: Vec<X509>,
    // The SPIFFE URI of this manager parsed from the leaf certificate.
    self_identity: SpiffeUri,
    // Allowlist of peer SPIFFE URIs permitted for mTLS communication.
    allowed_peer_identities: Arc<HashSet<SpiffeUri>>,
    // SPKI DERs of unattested fallback trust anchors subject to the exclusive fallback SAN guard.
    // Empty when this node itself holds a standalone fallback identity.
    guarded_fallback_anchor_spkis: Arc<HashSet<Vec<u8>>>,
}

impl EzMtlsManager {
    /// Builds and initializes a new `EzMtlsManager`.
    pub async fn build(config: EzMtlsManagerConfig) -> Result<Self> {
        let allowed_peer_identities =
            Arc::new(Self::parse_allowed_peer_identities(&config.allowed_peer_identities)?);
        let (leaf_private_key, csr) = Self::load_keys(&config).await?;
        let (cert_chain, trust_anchors) = Self::fetch_certs(&config, &csr).await?;
        let leaf_cert = cert_chain.first().context("No leaf certificate found in chain")?;
        let self_identity = Self::extract_spiffe_uri_from_cert(leaf_cert)
            .context("Failed to extract SPIFFE ID from leaf certificate")?;
        let (inbound_trust_anchors, guarded_fallback_anchor_spkis) =
            if Self::has_exclusive_fallback_uri_san(leaf_cert) {
                (Vec::new(), Arc::new(HashSet::new()))
            } else {
                let (attested_anchors, fallback_spkis) =
                    Self::partition_trust_anchors(&cert_chain, &trust_anchors)?;
                let inbound = if Self::has_fallback_uri_san(leaf_cert) {
                    Vec::new()
                } else {
                    attested_anchors
                };
                (inbound, Arc::new(fallback_spkis))
            };
        Ok(Self {
            leaf_private_key,
            cert_chain,
            trust_anchors,
            inbound_trust_anchors,
            self_identity,
            allowed_peer_identities,
            guarded_fallback_anchor_spkis,
        })
    }

    fn parse_allowed_peer_identities(allowed_peers: &[String]) -> Result<HashSet<SpiffeUri>> {
        let mut parsed = HashSet::with_capacity(allowed_peers.len());
        for spiffe_id in allowed_peers {
            let uri = SpiffeUri::new(spiffe_id)
                .with_context(|| format!("Failed to parse allowed peer SPIFFE ID: {spiffe_id}"))?;
            parsed.insert(uri);
        }
        Ok(parsed)
    }

    /// Returns the SPIFFE identity of this manager.
    pub fn self_identity(&self) -> SpiffeUri {
        self.self_identity.clone()
    }

    /// Loads the leaf private key and CSR from disk, or generates them in memory if
    /// setup_isolate_client is set.
    ///
    /// # Returns
    /// A tuple of `(leaf_private_key, csr_bytes)` where `leaf_private_key` is the
    /// private key for mTLS encryption and `csr_bytes` is the raw Certificate
    /// Signing Request (CSR) bytes.
    async fn load_keys(config: &EzMtlsManagerConfig) -> Result<(PKey<Private>, Vec<u8>)> {
        if config.setup_isolate_client.is_some() {
            return Self::generate_key_and_csr();
        }

        let key_path = config
            .mtls_key_path
            .as_ref()
            .context("mtls_key_path must be provided when setup_isolate_client is not set")?;
        let csr_path = config
            .csr_path
            .as_ref()
            .context("csr_path must be provided when setup_isolate_client is not set")?;

        let leaf_private_key_bytes =
            tokio::fs::read(key_path).await.context("Failed to read leaf private key from path")?;
        let leaf_private_key = PKey::private_key_from_pem(&leaf_private_key_bytes)
            .context("Failed to parse leaf private key from pem")?;

        let csr = tokio::fs::read(csr_path).await.context("Failed to read leaf CSR from path")?;

        Ok((leaf_private_key, csr))
    }

    /// Generates a local EC P-256 key pair and an empty CSR in memory.
    ///
    /// # Returns
    /// A tuple of `(leaf_private_key, csr_der)` where `leaf_private_key` is the generated
    /// EC P-256 private key and `csr_der` is the DER-encoded Certificate Signing Request.
    pub fn generate_key_and_csr() -> Result<(PKey<Private>, Vec<u8>)> {
        let ec_group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1)
            .context("Failed to get EC group for P-256")?;
        let ec_key = EcKey::generate(&ec_group).context("Failed to generate EC P-256 key")?;
        let pkey = PKey::from_ec_key(ec_key).context("Failed to create PKey from EC key")?;

        let mut req_builder = X509Req::builder().context("Failed to create X509Req builder")?;
        req_builder.set_pubkey(&pkey).context("Failed to set public key on CSR")?;
        req_builder.sign(&pkey, MessageDigest::sha256()).context("Failed to sign CSR")?;
        let req = req_builder.build();
        let csr_der = req.to_der().context("Failed to serialize CSR to DER")?;

        Ok((pkey, csr_der))
    }

    /// Fetches initial certificates from Setup Isolate if setup_isolate_client is set,
    /// or from the EzToEz proxy otherwise.
    async fn fetch_certs(
        config: &EzMtlsManagerConfig,
        csr: &[u8],
    ) -> Result<(Vec<X509>, Vec<X509>)> {
        if let Some(client) = &config.setup_isolate_client {
            Self::fetch_certs_from_setup_isolate(client, csr).await
        } else {
            let proxy_address = config
                .proxy_address
                .as_ref()
                .context("proxy_address must be provided when setup_isolate_client is not set")?;
            Self::fetch_certs_from_proxy(proxy_address, csr).await
        }
    }

    async fn fetch_certs_from_proxy(
        proxy_address: &str,
        csr: &[u8],
    ) -> Result<(Vec<X509>, Vec<X509>)> {
        let client_channel_pool = GrpcChannelPool::new_from_env(proxy_address)
            .await
            .map_err(|e| anyhow!("Failed to connect to EzToEz proxy: {}", e))?;
        let mut client = EzMtlsServiceClient::new(client_channel_pool.next_channel());

        let req = GetCertificateRequest {
            csr: csr.to_vec(),
            evidence: None,
            endorsements: None,
            operator_role: String::new(),
            policy_hint: PolicyHint::Unspecified as i32,
        };
        let resp = client.get_certificate(tonic::Request::new(req)).await.map_err(|e| {
            anyhow::anyhow!("Failed to fetch certificate from EzMtlsService: {}", e)
        })?;

        let mut parsed_certs = Vec::new();
        for cert in resp.into_inner().certs {
            parsed_certs.push(X509::from_der(&cert)?);
        }

        let mut trust_anchors = Vec::new();
        if let Some(last_cert) = parsed_certs.last() {
            trust_anchors.push(last_cert.clone());
        }

        Ok((parsed_certs, trust_anchors))
    }

    async fn fetch_certs_from_setup_isolate(
        setup_isolate_client: &SetupIsolateClient,
        csr: &[u8],
    ) -> Result<(Vec<X509>, Vec<X509>)> {
        let req = FetchTlsCertificateRequest { signed_certificate_signing_request: csr.to_vec() };
        let resp = setup_isolate_client.fetch_mtls_certificate(req).await.map_err(|e| {
            anyhow::anyhow!("Failed to fetch certificate from Setup Isolate: {}", e)
        })?;

        let mut cert_chain = Vec::new();
        for cert_bytes in resp.certificate_chain {
            cert_chain.push(
                X509::from_der(&cert_bytes)
                    .context("Failed to parse certificate chain cert from DER")?,
            );
        }

        let mut trust_anchors = Vec::new();
        for anchor_bytes in resp.trust_anchors {
            trust_anchors.push(
                X509::from_der(&anchor_bytes).context("Failed to parse trust anchor from DER")?,
            );
        }

        ensure!(
            !trust_anchors.is_empty(),
            "Trust anchors returned from Setup Isolate must not be empty"
        );

        Ok((cert_chain, trust_anchors))
    }

    fn cert_spki_der(cert: &X509Ref) -> Result<Vec<u8>> {
        cert.public_key()
            .context("Failed to extract public key from certificate")?
            .public_key_to_der()
            .context("Failed to encode certificate public key to DER")
    }

    fn is_signed_by(cert: &X509Ref, signer: &X509Ref) -> bool {
        signer.public_key().and_then(|pk| cert.verify(&pk)).unwrap_or(false)
    }

    fn has_fallback_uri_san(cert: &X509Ref) -> bool {
        cert.subject_alt_names().is_some_and(|sans| {
            sans.iter().any(|san| san.uri() == Some(UNATTESTED_FALLBACK_SPIFFE_ID))
        })
    }

    fn has_exclusive_fallback_uri_san(cert: &X509Ref) -> bool {
        let Some(sans) = cert.subject_alt_names() else {
            return false;
        };
        sans.len() == 1
            && sans.iter().next().and_then(|san| san.uri()) == Some(UNATTESTED_FALLBACK_SPIFFE_ID)
    }

    /// Partitions `trust_anchors` into `(attested_anchors, fallback_anchor_spkis)`.
    /// Rotated roots are signed by the current root (so the cross-signature check excludes them),
    /// whereas a fallback root only signs a bridge certificate sharing another anchor's SPKI.
    fn partition_trust_anchors(
        cert_chain: &[X509],
        trust_anchors: &[X509],
    ) -> Result<(Vec<X509>, HashSet<Vec<u8>>)> {
        let anchor_spkis: Vec<Vec<u8>> =
            trust_anchors.iter().map(|c| Self::cert_spki_der(c)).collect::<Result<_>>()?;
        let extra_chain: Vec<(&X509, Vec<u8>)> = cert_chain
            .iter()
            .skip(1)
            .map(|c| Ok((c, Self::cert_spki_der(c)?)))
            .collect::<Result<_>>()?;

        let is_fallback: Vec<bool> = trust_anchors
            .iter()
            .zip(&anchor_spkis)
            .map(|(anchor, anchor_spki)| {
                trust_anchors.iter().zip(&anchor_spkis).any(|(other, other_spki)| {
                    anchor_spki != other_spki
                        && !Self::is_signed_by(anchor, other)
                        && !Self::is_signed_by(other, anchor)
                        && extra_chain.iter().any(|(chain_cert, chain_spki)| {
                            chain_spki == other_spki && Self::is_signed_by(chain_cert, anchor)
                        })
                })
            })
            .collect();

        let mut attested = Vec::with_capacity(trust_anchors.len());
        let mut fallback_spkis = HashSet::new();
        for ((anchor, spki), fallback) in trust_anchors.iter().zip(anchor_spkis).zip(is_fallback) {
            if fallback {
                fallback_spkis.insert(spki);
            } else {
                attested.push(anchor.clone());
            }
        }
        Ok((attested, fallback_spkis))
    }

    /// Rejects peer certificates terminating at a guarded fallback root unless their sole SAN is
    /// `UNATTESTED_FALLBACK_SPIFFE_ID`. Fails closed if the verified chain or root SPKI is absent.
    fn verify_fallback_root_san(
        ctx: &boring::x509::X509StoreContextRef,
        cert: &X509Ref,
        guarded_fallback_anchor_spkis: &HashSet<Vec<u8>>,
    ) -> Result<(), boring::x509::X509VerifyError> {
        if guarded_fallback_anchor_spkis.is_empty() {
            return Ok(());
        }
        let Some(root) = ctx.chain().and_then(|chain| chain.iter().next_back()) else {
            log::warn!("Missing verified certificate chain while checking fallback trust anchor");
            return Err(boring::x509::X509VerifyError::APPLICATION_VERIFICATION);
        };
        let Ok(root_spki) = Self::cert_spki_der(root) else {
            log::warn!("Failed to extract verified root SPKI while checking fallback trust anchor");
            return Err(boring::x509::X509VerifyError::APPLICATION_VERIFICATION);
        };
        if guarded_fallback_anchor_spkis.contains(&root_spki)
            && !Self::has_exclusive_fallback_uri_san(cert)
        {
            log::warn!(
                "Peer certificate anchored at unattested fallback root must carry exclusively the designated fallback URI SAN"
            );
            return Err(boring::x509::X509VerifyError::APPLICATION_VERIFICATION);
        }
        Ok(())
    }

    /// Helper function to extract exactly one SPIFFE URI from a certificate.
    fn extract_spiffe_uri_from_cert(cert: &X509Ref) -> anyhow::Result<SpiffeUri> {
        let sans = cert
            .subject_alt_names()
            .ok_or_else(|| anyhow::anyhow!("Failed to extract SAN extensions from certificate"))?;

        let mut uris = sans.into_iter().filter_map(|san| san.uri().map(|s| s.to_string()));
        let first_uri = uris.next().ok_or_else(|| anyhow::anyhow!("No URI SAN found"))?;
        if uris.next().is_some() {
            anyhow::bail!("Multiple URI SANs found in certificate, SPIFFE requires exactly one.")
        }
        SpiffeUri::new(&first_uri).context("failed to parse spiffe URI from cert")
    }

    /// Helper function to verify that a certificate contains exactly one SPIFFE URI
    /// and that it matches the manager's self identity or one of the allowed peer identities.
    /// If `allowed_peer_identities` is empty, fails open with a warning when the peer identity
    /// does not match `self_identity`.
    fn verify_certificate_spiffe_identity(
        cert: &boring::x509::X509Ref,
        self_identity: &SpiffeUri,
        allowed_peer_identities: &HashSet<SpiffeUri>,
    ) -> Result<(), boring::x509::X509VerifyError> {
        match Self::extract_spiffe_uri_from_cert(cert) {
            Ok(parsed) => {
                if &parsed == self_identity || allowed_peer_identities.contains(&parsed) {
                    Ok(())
                } else if allowed_peer_identities.is_empty() {
                    // TODO(b/545145139): Fail closed once allowlist is configured on all nodes.
                    log::warn!(
                        "SPIFFE URI does not match self identity and allowed peer identities is empty; allowing connection"
                    );
                    Ok(())
                } else {
                    log::warn!(
                        "SPIFFE URI does not match self identity or allowed peer identities"
                    );
                    Err(boring::x509::X509VerifyError::APPLICATION_VERIFICATION)
                }
            }
            Err(e) => {
                log::warn!("Failed to extract SPIFFE ID: {}", e);
                Err(boring::x509::X509VerifyError::APPLICATION_VERIFICATION)
            }
        }
    }

    /// Helper factory that builds a callback verifying if a peer's certificate contains exactly 1 SPIFFE URI SAN
    /// and if it matches the manager's self identity or one of the allowed peer identities.
    fn build_verify_spiffe_uri_callback(
        &self,
    ) -> impl Fn(bool, &mut boring::x509::X509StoreContextRef) -> bool + Sync + Send + 'static {
        let self_identity = self.self_identity.clone();
        // BoringSSL's set_verify_callback requires a 'static closure, so share via Arc.
        let allowed_peer_identities = Arc::clone(&self.allowed_peer_identities);
        let guarded_fallback_anchor_spkis = Arc::clone(&self.guarded_fallback_anchor_spkis);
        move |ok: bool, ctx: &mut boring::x509::X509StoreContextRef| -> bool {
            if !ok {
                return false; // Trust chain or signature failed
            }

            // Intermediate certs don't need SAN checks. Only evaluate depth 0 (leaf).
            if ctx.error_depth() != 0 {
                return true;
            }

            let verify_result = match ctx.current_cert() {
                Some(cert) => {
                    Self::verify_fallback_root_san(ctx, cert, &guarded_fallback_anchor_spkis)
                        .and_then(|()| {
                            Self::verify_certificate_spiffe_identity(
                                cert,
                                &self_identity,
                                &allowed_peer_identities,
                            )
                        })
                }
                None => {
                    log::warn!("Failed to get current certificate from context.");
                    Err(boring::x509::X509VerifyError::APPLICATION_VERIFICATION)
                }
            };
            if let Err(e) = verify_result {
                ctx.set_error(Err(e));
                return false;
            }
            true
        }
    }

    /// Helper function to build an X509 store from the given trust anchors.
    fn build_x509_store(trust_anchors: &[X509]) -> Result<boring::x509::store::X509Store> {
        let mut store = X509StoreBuilder::new()?;
        for ca_cert in trust_anchors {
            store.add_cert(ca_cert.clone())?;
        }
        Ok(store.build())
    }

    /// Creates a TLS acceptor from the stored certificate chain for server side connections.
    pub async fn create_tls_acceptor(&self) -> anyhow::Result<SslAcceptor> {
        let mut acceptor = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls())?;
        acceptor.set_private_key(&self.leaf_private_key)?;

        let leaf_cert =
            self.cert_chain.first().ok_or_else(|| anyhow!("No leaf certificate found in chain"))?;
        acceptor.set_certificate(leaf_cert)?;

        for cert in self.cert_chain.iter().skip(1) {
            acceptor.add_extra_chain_cert(cert.clone())?;
        }

        let store = Self::build_x509_store(&self.inbound_trust_anchors)?;
        acceptor.set_verify_cert_store(store)?;

        let verify_mode = SslVerifyMode::PEER | SslVerifyMode::FAIL_IF_NO_PEER_CERT;
        acceptor.set_verify_callback(verify_mode, self.build_verify_spiffe_uri_callback());
        acceptor.set_alpn_protos(ALPN_H2_WIRE)?;
        acceptor.set_alpn_select_callback(|_ssl, client_protos| {
            select_next_proto(ALPN_H2_WIRE, client_protos).ok_or(AlpnError::NOACK)
        });
        Ok(acceptor.build())
    }

    /// Creates a TLS connector for outbound client connections.
    async fn create_tls_connector_internal(&self) -> anyhow::Result<SslConnector> {
        let mut connector = SslConnector::builder(SslMethod::tls())?;
        connector.set_private_key(&self.leaf_private_key)?;

        let leaf_cert =
            self.cert_chain.first().ok_or_else(|| anyhow!("No leaf certificate found in chain"))?;
        connector.set_certificate(leaf_cert)?;

        for cert in self.cert_chain.iter().skip(1) {
            connector.add_extra_chain_cert(cert.clone())?;
        }

        let store = Self::build_x509_store(&self.trust_anchors)?;
        connector.set_verify_cert_store(store)?;

        // Same verification as acceptor but without fail_if_no_peer_cert (the server provides it).
        connector.set_verify_callback(SslVerifyMode::PEER, self.build_verify_spiffe_uri_callback());
        connector.set_alpn_protos(ALPN_H2_WIRE)?;
        Ok(connector.build())
    }

    /// Returns a factory that can create TLS connectors for specific targets.
    pub fn get_connector_factory(&self) -> TlsConnectorFactory {
        TlsConnectorFactory { manager: self.clone() }
    }
}

/// A factory that can create TLS connectors for specific targets.
#[derive(Clone)]
pub struct TlsConnectorFactory {
    manager: EzMtlsManager,
}

impl TlsConnectorFactory {
    /// Creates a TLS connector for outbound connections.
    pub async fn create_connector(&self) -> anyhow::Result<SslConnector> {
        self.manager.create_tls_connector_internal().await
    }
}

/// Represents the parsed components of a SPIFFE URI.
#[derive(Debug, PartialEq, Eq, Clone, Hash)]
pub struct SpiffeUri {
    /// The trust domain of the SPIFFE URI.
    pub trust_domain: String,
    /// The operator domain.
    pub operator_domain: String,
    /// The publisher ID.
    pub publisher_id: String,
    /// The workload name.
    pub workload_name: String,
}

impl SpiffeUri {
    /// Parses a strictly formatted SPIFFE URI into its logical components.
    /// Expected format: spiffe://<trust_domain>/operator/<operator_domain>/publisher/<publisher_id>/workload/<workload_name>
    pub fn new(uri: &str) -> anyhow::Result<Self> {
        const OPERATOR_TAG: &str = "/operator/";
        const PUBLISHER_TAG: &str = "/publisher/";
        const WORKLOAD_TAG: &str = "/workload/";

        let without_scheme = uri
            .strip_prefix("spiffe://")
            .ok_or_else(|| anyhow::anyhow!("Missing 'spiffe://' scheme"))?;
        // Find the indices of each delimiter
        let op_idx = without_scheme
            .find(OPERATOR_TAG)
            .ok_or_else(|| anyhow::anyhow!("Missing '/operator/' tag"))?;
        let pub_idx = without_scheme
            .find(PUBLISHER_TAG)
            .ok_or_else(|| anyhow::anyhow!("Missing '/publisher/' tag"))?;
        let work_idx = without_scheme
            .find(WORKLOAD_TAG)
            .ok_or_else(|| anyhow::anyhow!("Missing '/workload/' tag"))?;

        // Validate that the tags appear in the correct sequential order
        if !(op_idx < pub_idx && pub_idx < work_idx) {
            anyhow::bail!("Tags are out of correct sequential order");
        }

        let trust_domain = &without_scheme[..op_idx];
        let operator_domain = &without_scheme[op_idx + OPERATOR_TAG.len()..pub_idx];
        let publisher_id = &without_scheme[pub_idx + PUBLISHER_TAG.len()..work_idx];
        let workload_name = &without_scheme[work_idx + WORKLOAD_TAG.len()..];

        Ok(Self {
            trust_domain: trust_domain.to_string(),
            operator_domain: operator_domain.to_string(),
            publisher_id: publisher_id.to_string(),
            workload_name: workload_name.to_string(),
        })
    }
}

impl std::fmt::Debug for EzMtlsManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EzMtlsManager")
            .field("self_identity", &self.self_identity)
            .field("allowed_peer_identities", &self.allowed_peer_identities)
            .field("cert_chain_len", &self.cert_chain.len())
            .field("trust_anchors_len", &self.trust_anchors.len())
            .finish()
    }
}
