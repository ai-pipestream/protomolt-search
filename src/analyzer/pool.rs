//! Pooled channels to remote analysis endpoints: one table for each runtime, because a
//! channel works on the one that made it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::http2::Channel;
use tonic::transport::Endpoint;
use tonic::Status;

use super::embed::parse_embed_endpoint;
use super::embed_remote::ModelConnection;
use super::spec_convert::turbo_field_config;
use super::status::{client_err_to_status, inspect_remote_client_err, inspect_remote_status};
use super::{RemoteCallOptions, RemoteClient};
use crate::pb::AnalysisSpec;

type AnalysisChannels = Mutex<Channels>;

#[derive(Default)]
pub(super) struct Channels {
    pub(super) analysis: HashMap<turbo_client::RemoteEndpointConfig, Channel>,
    /// For embedding, by an endpoint without the limits of a single call.
    pub(super) models: HashMap<turbo_client::RemoteEndpointConfig, Arc<ModelConnection>>,
}

type RuntimeChannelPools = Mutex<HashMap<tokio::runtime::Id, Weak<AnalysisChannels>>>;
static CHANNEL_POOLS: OnceLock<RuntimeChannelPools> = OnceLock::new();
static GENERATION: AtomicU64 = AtomicU64::new(0);

/// Monotonic counter, incremented whenever unhealthy channels to `turbo-kserve` are dropped
/// from the pool.
pub fn turbo_pool_generation() -> u64 {
    GENERATION.load(Ordering::SeqCst)
}

/// Drops the pooled channels to `addr` after a transport reset, `Unavailable`, `Unknown`,
/// or `DeadlineExceeded` error, so that subsequent calls dial a fresh connection.
pub fn evict_unhealthy_turbo_channel(addr: &str) {
    let pools = CHANNEL_POOLS.get_or_init(Default::default);
    let pools = pools.lock().expect("channel pool registry poisoned");
    for channels in pools.values().filter_map(Weak::upgrade) {
        let mut channels = channels.lock().expect("analysis channel pool poisoned");
        let other = |endpoint: &str| without_scheme(endpoint) != without_scheme(addr);
        channels.analysis.retain(|at, _| other(&at.endpoint));
        channels.models.retain(|at, _| other(&at.endpoint));
    }
    // Who reads a new number gets no channel from before it.
    GENERATION.fetch_add(1, Ordering::SeqCst);
}

/// TLS replaces the scheme that an address was given with.
fn without_scheme(addr: &str) -> &str {
    let host = addr.split_once("://").map_or(addr, |(_, host)| host);
    host.trim_end_matches('/')
}

/// Build a [`turbo_client::RemoteEndpointConfig`] honoring `options` and
/// process-wide TLS/bearer settings.
pub fn remote_endpoint_config_for(
    addr: &str,
    options: &RemoteCallOptions,
) -> Result<turbo_client::RemoteEndpointConfig, Status> {
    let tls_ref = options
        .tls
        .as_ref()
        .or_else(|| crate::security::process_client_tls());
    let endpoint_uri = if tls_ref.is_some() {
        crate::security::secure_url(addr, tls_ref)
    } else {
        addr.to_string()
    };
    let priority = if options.interactive {
        turbo_client::RemotePriority::Interactive
    } else {
        turbo_client::RemotePriority::Bulk
    };
    let mut cfg = turbo_client::RemoteEndpointConfig::new(endpoint_uri).with_priority(priority);
    if let Some(token) = options
        .bearer_token
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(crate::security::process_client_bearer_token)
    {
        cfg = cfg.with_bearer_token(token);
    }
    if let Some(timeout) = options.timeout {
        cfg = cfg.with_timeout(timeout);
    }
    #[cfg(feature = "tls")]
    if let Some(tls) = tls_ref {
        crate::security::tls_provider().map_err(Status::failed_precondition)?;
        cfg = cfg.with_tls(turbo_client::RemoteTlsConfig {
            server_ca_pem: tls.ca_pem.clone(),
            client_identity_pem: tls.identity_pem.clone(),
            domain_name: tls.domain.clone(),
        });
    }
    #[cfg(not(feature = "tls"))]
    if tls_ref.is_some() {
        return Err(Status::failed_precondition(
            "this build has no TLS support (feature `tls` is off)",
        ));
    }
    Ok(cfg)
}

/// A client of the endpoint at `addr`, honoring `options` and process-wide TLS/bearer
/// settings. It takes its channel from the pool.
pub fn remote_client_for(addr: &str, options: &RemoteCallOptions) -> Result<RemoteClient, Status> {
    Ok(RemoteClient::new(remote_endpoint_config_for(
        addr, options,
    )?))
}

/// Builds a [`turbo_client::TurboClient`] whose lexical analysis matches `handshake`, and
/// checks the model behind `addr` against it through `turbo-kserve` `ModelMetadata`,
/// failing loudly with `FAILED_PRECONDITION` at startup/bind on any fingerprint mismatch.
pub async fn connect_verified_turbo_client(
    addr: &str,
    spec: Option<&AnalysisSpec>,
    options: &RemoteCallOptions,
    handshake: turbo_client::IndexGenerationHandshake,
) -> Result<turbo_client::TurboClient, Status> {
    let (clean_addr, model_name, _) = parse_embed_endpoint(addr);
    let remote = remote_client_for(&clean_addr, options)?;
    let field_cfg = turbo_field_config(spec)?;
    let client = turbo_client::TurboClient::builder()
        .with_default_field(field_cfg)
        .with_handshake(handshake.clone())
        .build()
        .map_err(client_err_to_status)?;
    if handshake.bundle.is_some() {
        let stated = remote.model_spec(remote.channel()?, &model_name).await;
        let spec = stated.map_err(|error| inspect_remote_status(&clean_addr, error.into()))?;
        handshake
            .verify_bundle(&spec.fingerprint())
            .map_err(|error| inspect_remote_client_err(&clean_addr, error))?;
    }
    Ok(client)
}

pub(super) fn runtime_channel_pool() -> Result<Arc<AnalysisChannels>, Status> {
    let handle = tokio::runtime::Handle::try_current().map_err(|_| {
        Status::failed_precondition("analysis channels require an active Tokio runtime")
    })?;
    let registry = CHANNEL_POOLS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut pools = registry.lock().expect("channel pool registry poisoned");
    pools.retain(|_, pool| pool.strong_count() != 0);
    if let Some(pool) = pools.get(&handle.id()).and_then(Weak::upgrade) {
        return Ok(pool);
    }
    let pool = Arc::new(AnalysisChannels::default());
    pools.insert(handle.id(), Arc::downgrade(&pool));
    let owner = Arc::clone(&pool);
    handle.spawn(async move {
        std::future::pending::<()>().await;
        drop(owner);
    });
    Ok(pool)
}

/// The channel for `config` within the current Tokio runtime.
pub(super) fn channel(config: &turbo_client::RemoteEndpointConfig) -> Result<Channel, Status> {
    let pool = runtime_channel_pool()?;
    let mut channels = pool.lock().expect("analysis channel pool poisoned");
    if let Some(channel) = channels.analysis.get(config) {
        return Ok(channel.clone());
    }
    let channel = crate::http2::watching(endpoint(config)?, dial_limit());
    channels.analysis.insert(config.clone(), channel.clone());
    Ok(channel)
}

/// The connection to the embedding server of `config`: a new one once the last one is gone.
pub(super) fn model_connection(
    config: &turbo_client::RemoteEndpointConfig,
) -> Result<Arc<ModelConnection>, Status> {
    let config = turbo_client::RemoteEndpointConfig {
        default_priority: turbo_client::RemotePriority::Bulk,
        default_timeout: None,
        ..config.clone()
    };
    let pool = runtime_channel_pool()?;
    let mut channels = pool.lock().expect("analysis channel pool poisoned");
    if let Some(connection) = channels.models.get(&config).filter(|it| !it.is_over()) {
        return Ok(connection.clone());
    }
    let (channel, only) = crate::http2::dialing_once(endpoint(&config)?, dial_limit());
    let connection = Arc::new(ModelConnection::new(channel, only));
    channels.models.insert(config, connection.clone());
    Ok(connection)
}

fn dial_limit() -> std::time::Duration {
    crate::http2::Keepalive::default().timeout
}

fn endpoint(config: &turbo_client::RemoteEndpointConfig) -> Result<Endpoint, Status> {
    let endpoint = Endpoint::from_shared(config.endpoint.clone()).map_err(|error| {
        Status::invalid_argument(format!(
            "bad analysis address {:?}: {error}",
            config.endpoint
        ))
    })?;
    with_tls(endpoint.tcp_nodelay(true), config)
}

#[cfg(feature = "tls")]
fn with_tls(
    endpoint: Endpoint,
    config: &turbo_client::RemoteEndpointConfig,
) -> Result<Endpoint, Status> {
    let tls = config.tls.as_ref().map(|tls| crate::security::ClientTls {
        ca_pem: tls.server_ca_pem.clone(),
        identity_pem: tls.client_identity_pem.clone(),
        domain: tls.domain_name.clone(),
    });
    crate::security::apply_client_tls(endpoint, tls.as_ref()).map_err(Status::failed_precondition)
}

#[cfg(not(feature = "tls"))]
fn with_tls(
    endpoint: Endpoint,
    _config: &turbo_client::RemoteEndpointConfig,
) -> Result<Endpoint, Status> {
    Ok(endpoint)
}
