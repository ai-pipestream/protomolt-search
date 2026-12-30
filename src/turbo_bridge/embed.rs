//! The batch embedding seam: one call shape for every model bundle.
//!
//! A remote `turbo-kserve` model and an in-process bundle answer the same
//! question — rows of text in, one vector per row out — so both sit behind
//! [`BatchEmbedder`] and return an [`OwnedMatrix`]. Static (`Model2Vec`)
//! and transformer bundles are not distinguished here: libturbo loads both
//! through the same session contract, so `LocalBatchEmbedder` opens
//! either. A row whose text pools to nothing, or whose norm is not finite,
//! comes back as a zero row listed in [`OwnedMatrix::empty_rows`] rather
//! than failing the batch.

use std::future::Future;

use tonic::Status;

use super::tensor::OwnedMatrix;
use crate::analyzer::RemoteCallOptions;

/// Which side of a retrieval pair the texts are, for bundles that prompt
/// queries and documents differently.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EmbedRole {
    /// Search queries.
    #[default]
    Query,
    /// Indexed passages.
    Document,
    /// No prompt: the bundle embeds the text as given.
    None,
}

impl EmbedRole {
    /// The `prompt_role` parameter that `turbo-kserve` reads, if any.
    pub fn wire_name(self) -> Option<&'static str> {
        match self {
            Self::Query => Some("PROMPT_QUERY"),
            Self::Document => Some("PROMPT_DOCUMENT"),
            Self::None => None,
        }
    }

    #[cfg(feature = "local-core")]
    fn prompt(self) -> turbo_client::EmbedPromptRole {
        match self {
            Self::Query => turbo_client::EmbedPromptRole::Query,
            Self::Document => turbo_client::EmbedPromptRole::Document,
            Self::None => turbo_client::EmbedPromptRole::None,
        }
    }
}

/// Per-batch embedding options for the selected provider.
#[derive(Debug, Clone, Default)]
pub struct EmbedOptions {
    /// Prompt role for every text in the batch.
    pub role: EmbedRole,
    /// Admission timeout and model pin, plus scheduling and credentials for remote calls.
    pub call: RemoteCallOptions,
}

/// Embeds a batch of texts into one row each, in input order.
pub trait BatchEmbedder: Send + Sync {
    /// Embed `texts`; the result has exactly `texts.len()` rows.
    fn embed_batch<'a>(
        &'a self,
        texts: &'a [&'a str],
        options: &'a EmbedOptions,
    ) -> impl Future<Output = Result<OwnedMatrix, Status>> + Send + 'a;
}

/// A `turbo-kserve` endpoint, addressed exactly as
/// [`crate::analyzer::embed_text_with_options`] addresses it.
#[derive(Debug, Clone)]
pub struct RemoteBatchEmbedder {
    pub(crate) addr: String,
}

impl RemoteBatchEmbedder {
    pub fn new(addr: impl Into<String>) -> Self {
        Self { addr: addr.into() }
    }
}

#[cfg(feature = "net")]
/// Shape and normalize a flat `[rows, dim]` response: each row is scaled
/// to unit length once, and a row with a zero or non-finite norm becomes a
/// zero row listed in `empty_rows`.
pub(crate) fn unit_rows(flat: Vec<f32>, rows: usize, dim: usize) -> Result<OwnedMatrix, Status> {
    if flat.is_empty() || dim == 0 {
        return Err(Status::failed_precondition(
            "turbo-kserve returned no embeddings",
        ));
    }
    if flat.len() != rows.saturating_mul(dim) {
        return Err(Status::failed_precondition(format!(
            "turbo-kserve returned {} values for {rows} rows of dimension {dim}",
            flat.len()
        )));
    }
    let mut matrix = OwnedMatrix::from_flat(flat, dim)?;
    matrix.l2_normalize_rows();
    Ok(matrix)
}

/// An in-process libturbo embedding bundle, static or transformer.
#[cfg(feature = "local-core")]
#[derive(Clone)]
pub struct LocalBatchEmbedder {
    engine: std::sync::Arc<turbo_client::LocalEmbedEngine>,
    runs: std::sync::Arc<super::joined_runs::JoinedRuns>,
}

#[cfg(feature = "local-core")]
impl LocalBatchEmbedder {
    /// Open the bundle at `dir`, verifying `handshake` when given.
    pub fn open(
        dir: &std::path::Path,
        handshake: Option<&turbo_client::IndexGenerationHandshake>,
    ) -> Result<Self, Status> {
        let options = turbo_client::LocalEncoderOptions::default();
        let engine = turbo_client::LocalEmbedEngine::open(dir, &options, None, handshake)
            .map_err(|e| Status::failed_precondition(format!("embedding bundle: {e}")))?;
        // The CPU computes each row of a batch from its own tokens, in one
        // order. A GPU's rows only come close to what they are alone.
        let same_in_any_batch = options.device == turbo_analysis_embed::Device::Cpu;
        Ok(Self {
            engine: std::sync::Arc::new(engine),
            runs: std::sync::Arc::new(super::joined_runs::JoinedRuns::new(same_in_any_batch)),
        })
    }

    /// The bundle's full output width.
    pub fn dim(&self) -> usize {
        self.engine.scoring_spec().dim as usize
    }

    /// The model id the bundle's manifest names.
    pub fn model_id(&self) -> String {
        self.engine.scoring_spec().model_id.clone()
    }

    /// Embed on the calling thread. A text that pools to nothing becomes a
    /// zero row listed in `empty_rows`; the bundle's own refusals surface
    /// as `internal`.
    pub fn embed_blocking(&self, texts: &[&str], role: EmbedRole) -> Result<OwnedMatrix, Status> {
        if texts.is_empty() {
            return Err(Status::invalid_argument("embed batch is empty"));
        }
        let vectors = self
            .engine
            .embed_texts_multires(
                texts,
                role.prompt(),
                &turbo_client::MultiResOptions::default(),
            )
            .map_err(|e| Status::internal(format!("local embedding failed: {e}")))?;
        let tier = vectors.full;
        if tier.rows as usize != texts.len() {
            return Err(Status::internal(format!(
                "local embedding returned {} rows for {} texts",
                tier.rows,
                texts.len()
            )));
        }
        let mut matrix = OwnedMatrix::from_flat(tier.data, tier.dim as usize)?;
        matrix.l2_normalize_rows();
        Ok(matrix)
    }
}

/// The turn to compute on the process's processors. An embedding session runs
/// on all of them, so one run at a time is what they can carry, whichever
/// bundle it is for.
#[cfg(feature = "local-core")]
pub(crate) async fn local_permit(
    timeout: Option<std::time::Duration>,
) -> Result<tokio::sync::SemaphorePermit<'static>, Status> {
    static LIMIT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
    let acquire = LIMIT.acquire();
    match timeout {
        Some(limit) => tokio::time::timeout(limit, acquire)
            .await
            .map_err(|_| Status::deadline_exceeded("local embedding capacity wait timed out"))?,
        None => acquire.await,
    }
    .map_err(|_| Status::unavailable("local embedding executor closed"))
}

#[cfg(feature = "local-core")]
impl BatchEmbedder for LocalBatchEmbedder {
    async fn embed_batch<'a>(
        &'a self,
        texts: &'a [&'a str],
        options: &'a EmbedOptions,
    ) -> Result<OwnedMatrix, Status> {
        if texts.is_empty() {
            return Err(Status::invalid_argument("embed batch is empty"));
        }
        if let Some(pin) = &options.call.expected_handshake {
            pin.verify_bundle(&self.engine.scoring_spec().fingerprint())
                .map_err(|e| Status::failed_precondition(format!("embedding bundle: {e}")))?;
        }
        let this = self.clone();
        self.runs
            .embed(
                texts,
                options.role,
                local_permit(options.call.timeout),
                move |texts, role| this.embed_blocking(texts, role),
            )
            .await
    }
}

#[cfg(all(test, feature = "net"))]
#[path = "embed_tests.rs"]
mod tests;
