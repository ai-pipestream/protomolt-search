//! Batch and single-text embedding with a configured local bundle or remote model.

use tonic::Status;

#[cfg(feature = "net")]
use super::embed_remote;
#[cfg(not(feature = "net"))]
use super::status::sidecar_needs_net;
#[cfg(feature = "net")]
use super::DEFAULT_EMBED_MODEL;
use super::{AnalysisBackend, RemoteCallOptions};
use crate::turbo_bridge::embed::{BatchEmbedder, EmbedOptions, RemoteBatchEmbedder};
use crate::turbo_bridge::tensor::OwnedMatrix;

/// Embed `text` through `turbo-kserve`'s Open Inference Protocol (`ModelInfer`)
/// into one L2-normalized query vector.
pub async fn embed_text(addr: &str, text: &str) -> Result<Vec<f32>, Status> {
    embed_text_with_options(
        addr,
        text,
        &RemoteCallOptions {
            interactive: true,
            ..Default::default()
        },
    )
    .await
}

/// Embed `text` through `turbo-kserve` with explicit [`RemoteCallOptions`]
/// (mTLS, bearer auth, RPC deadline, and optional [`turbo_client::IndexGenerationHandshake`]
/// model verification via `ModelMetadata`).
pub async fn embed_text_with_options(
    addr: &str,
    text: &str,
    options: &RemoteCallOptions,
) -> Result<Vec<f32>, Status> {
    let (vector, _) = embed_text_with_model(addr, text, options).await?;
    Ok(vector)
}

/// [`embed_text_with_options`], and the model that made this very vector.
pub async fn embed_text_with_model(
    addr: &str,
    text: &str,
    options: &RemoteCallOptions,
) -> Result<(Vec<f32>, EmbedderIdentity), Status> {
    if text.is_empty() {
        require_provider(addr)?;
        return Err(Status::invalid_argument("empty text"));
    }
    let options = EmbedOptions {
        call: options.clone(),
        ..Default::default()
    };
    let (matrix, model) = embed_texts(addr, &[text], &options).await?;
    if !matrix.empty_rows().is_empty() {
        return Err(Status::failed_precondition("embedding pooled to zero"));
    }
    Ok((matrix.data().to_vec(), model))
}

/// Embed a batch with the configured local bundle or in one remote `ModelInfer` call:
/// one unit-length row per text, in input order. A row that pools to zero
/// comes back as a zero row listed in [`OwnedMatrix::empty_rows`].
pub async fn embed_texts_with_options(
    addr: &str,
    texts: &[&str],
    options: &EmbedOptions,
) -> Result<OwnedMatrix, Status> {
    let (matrix, _) = embed_texts(addr, texts, options).await?;
    Ok(matrix)
}

async fn embed_texts(
    addr: &str,
    texts: &[&str],
    options: &EmbedOptions,
) -> Result<(OwnedMatrix, EmbedderIdentity), Status> {
    let backend = require_provider(addr)?;
    if texts.is_empty() {
        return Err(Status::invalid_argument("embed batch is empty"));
    }
    match backend {
        #[cfg(feature = "local-core")]
        AnalysisBackend::Turbo => {
            let engine = local::configured(options).await?;
            let matrix = engine.embed_batch(texts, options).await?;
            Ok((matrix, local_identity(addr, &engine)?))
        }
        #[cfg(feature = "net")]
        AnalysisBackend::Sidecar(endpoint) => embed_remote::embed(&endpoint, texts, options).await,
        #[cfg(not(feature = "net"))]
        AnalysisBackend::Sidecar(_) => {
            let _ = options;
            Err(sidecar_needs_net(addr))
        }
        _ => Err(missing_bundle()),
    }
}

#[cfg(feature = "local-core")]
#[path = "embed_local.rs"]
mod local;

/// The model an embedding provider says it runs, and its output width.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbedderIdentity {
    /// `model_info.model_id` from a remote `ModelMetadata`, or the local
    /// bundle manifest's model id.
    pub model: String,
    /// The provider's full output width.
    pub dims: u32,
}

/// Ask the provider at `addr` which model it runs: a remote endpoint's
/// `ModelMetadata`, or the local bundle's manifest. A query vector it
/// produces came from that model, so this is what a vector query names.
/// A provider that reports no model id or no width is an error; nothing
/// is assumed in its place.
pub async fn embedder_identity(
    addr: &str,
    options: &RemoteCallOptions,
) -> Result<EmbedderIdentity, Status> {
    match require_provider(addr)? {
        #[cfg(feature = "local-core")]
        AnalysisBackend::Turbo => {
            let engine = local::configured(&EmbedOptions {
                call: options.clone(),
                ..Default::default()
            })
            .await?;
            local_identity(addr, &engine)
        }
        #[cfg(feature = "net")]
        AnalysisBackend::Sidecar(_) => embed_remote::identity(addr, options).await,
        #[cfg(not(feature = "net"))]
        AnalysisBackend::Sidecar(_) => {
            let _ = options;
            Err(sidecar_needs_net(addr))
        }
        _ => Err(missing_bundle()),
    }
}

#[cfg(feature = "local-core")]
fn local_identity(
    addr: &str,
    engine: &crate::turbo_bridge::embed::LocalBatchEmbedder,
) -> Result<EmbedderIdentity, Status> {
    let identity = EmbedderIdentity {
        model: engine.model_id(),
        dims: u32::try_from(engine.dim()).unwrap_or(0),
    };
    reported(addr, identity)
}

/// A provider identity with both a model id and a width, or the error
/// naming what it reported.
#[cfg_attr(not(any(feature = "net", feature = "local-core")), allow(dead_code))]
pub(super) fn reported(addr: &str, identity: EmbedderIdentity) -> Result<EmbedderIdentity, Status> {
    if identity.model.trim().is_empty() || identity.dims == 0 {
        return Err(Status::failed_precondition(format!(
            "the embedding provider at {addr} reports model {:?} at {} dimensions; \
             a query vector's model cannot be named without both",
            identity.model, identity.dims
        )));
    }
    Ok(identity)
}

impl BatchEmbedder for RemoteBatchEmbedder {
    async fn embed_batch<'a>(
        &'a self,
        texts: &'a [&'a str],
        options: &'a EmbedOptions,
    ) -> Result<OwnedMatrix, Status> {
        let addr = self.addr.as_str();
        if !matches!(AnalysisBackend::parse(addr)?, AnalysisBackend::Sidecar(_)) {
            return Err(missing_bundle());
        }
        if texts.is_empty() {
            return Err(Status::invalid_argument("embed batch is empty"));
        }
        #[cfg(not(feature = "net"))]
        {
            let _ = options;
            Err(sidecar_needs_net(addr))
        }
        #[cfg(feature = "net")]
        {
            let (matrix, _) = embed_remote::embed(addr, texts, options).await?;
            Ok(matrix)
        }
    }
}

fn missing_bundle() -> Status {
    Status::failed_precondition("in-process lexical analysis does not provide neural embeddings without a configured model bundle; configure a turbo-kserve endpoint or local embedding provider")
}

fn require_provider(addr: &str) -> Result<AnalysisBackend, Status> {
    let backend = AnalysisBackend::parse(addr)?;
    match backend {
        #[cfg(feature = "local-core")]
        AnalysisBackend::Turbo if std::env::var_os("TURBO_EMBED_BUNDLE").is_some() => Ok(backend),
        AnalysisBackend::Sidecar(_) => Ok(backend),
        _ => Err(missing_bundle()),
    }
}

#[cfg(feature = "net")]
pub(super) fn parse_embed_endpoint(
    addr: &str,
) -> (
    String,
    String,
    Option<turbo_client::IndexGenerationHandshake>,
) {
    let mut model = None;
    let mut sha256 = None;
    let mut dim = None;
    let mut revision = String::new();
    let mut pooling = "mean".to_string();
    let mut normalize = "l2".to_string();

    let base = if let Some((base, query)) = addr.split_once('?') {
        for pair in query.split('&') {
            let Some((k, v)) = pair.split_once('=') else {
                continue;
            };
            let val = v.trim();
            if val.is_empty() {
                continue;
            }
            match k.trim() {
                "model" => model = Some(val.to_string()),
                "sha256" | "manifest_sha256" => sha256 = Some(val.to_string()),
                "dim" => dim = val.parse::<u32>().ok(),
                "revision" => revision = val.to_string(),
                "pooling" => pooling = val.to_string(),
                "normalize" => normalize = val.to_string(),
                _ => {}
            }
        }
        base.to_string()
    } else {
        addr.to_string()
    };

    let resolved_model = model.unwrap_or_else(env_embed_model);
    if sha256.is_none() {
        sha256 = std::env::var("TURBO_MODEL_SHA256")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
    }
    if dim.is_none() {
        dim = std::env::var("TURBO_MODEL_DIM")
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok());
    }

    let hs = sha256.map(|manifest_sha256| {
        let bundle_fp = turbo_client::BundleScoringSpec {
            model_id: resolved_model.clone(),
            revision,
            manifest_sha256,
            task: "embed".to_string(),
            dim: dim.unwrap_or(0),
            pooling,
            normalize,
        }
        .fingerprint();
        turbo_client::IndexGenerationHandshake {
            analysis: None,
            bundle: Some(bundle_fp),
        }
    });

    (base, resolved_model, hs)
}

#[cfg(feature = "net")]
fn env_embed_model() -> String {
    std::env::var("TURBO_EMBED_MODEL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_EMBED_MODEL.to_string())
}
