//! Canonical identity of the vector plane in a descriptor-derived indexing plan.
use crate::mapping::MappingError;
use crate::pb::{
    ColumnFamily, MappedKind, MappedPlan, MappedVectorBinding, VectorEmbedding,
    VectorEmbeddingSimilarity as Similarity,
};
use prost::Message;
use tonic::Status;

const FORMAT_VERSION: u32 = 2;

/// How far a vector's squared length may be from one under `normalize`.
pub const UNIT_LENGTH_TOLERANCE: f32 = 1e-3;

/// Derive the exact indexed name and source path. A name is not an alias for a
/// different plane: collisions and built-in text/lineage names are invalid.
pub fn from_plan(plan: &MappedPlan) -> Result<MappedVectorBinding, MappingError> {
    let mut vectors = plan.fields.iter().filter(|field| {
        field.family == ColumnFamily::Vector as i32 || field.kind == MappedKind::Vector as i32
    });
    let vector = vectors
        .next()
        .ok_or_else(|| MappingError::invalid_argument("mapped plan has no vector field"))?;
    if !vector.repeated
        || vectors.next().is_some()
        || vector.family != ColumnFamily::Vector as i32
        || vector.kind != MappedKind::Vector as i32
        || vector.path != plan.vector_path
        || vector.vector_dims != plan.dim
    {
        return Err(MappingError::invalid_argument(
            "mapped plan has contradictory vector identity",
        ));
    }
    if plan.fields.iter().any(|field| {
        field.path != vector.path
            && field.family != ColumnFamily::None as i32
            && field.name == vector.name
    }) {
        return Err(MappingError::invalid_argument(
            "mapped vector name collides with another indexed column",
        ));
    }
    let binding = MappedVectorBinding {
        format_version: FORMAT_VERSION,
        field: vector.name.clone(),
        source_path: vector.path.clone(),
        declared_dimensions: plan.dim,
        plan_fingerprint: plan.fingerprint.clone(),
        embedding: None,
    };
    validate(&binding, &plan.fingerprint)?;
    Ok(binding)
}

impl VectorEmbedding {
    /// The embedding of `model` at `dims` dimensions, compared by dot product
    /// with no claim that its vectors are normalized.
    pub fn dot_product(model: &str, dims: u32) -> Self {
        Self {
            model: model.into(),
            dims,
            similarity: Similarity::DotProduct as i32,
            normalize: false,
        }
    }
}

/// The durable form of a plan's vector identity: the derived declaration
/// bound to the embedding a bind states. Refuses a missing or contradictory
/// embedding; nothing is defaulted.
pub fn bind(
    derived: &MappedVectorBinding,
    embedding: Option<&VectorEmbedding>,
) -> Result<MappedVectorBinding, MappingError> {
    let embedding = embedding.ok_or_else(|| {
        MappingError::invalid_argument(
            "vector_embedding is required: state the model, dimension, similarity and \
             normalization of the vector field",
        )
    })?;
    check_embedding(embedding).map_err(MappingError::invalid_argument)?;
    let dims = embedding.dims;
    if derived.declared_dimensions != 0 && derived.declared_dimensions != dims {
        return Err(MappingError::invalid_argument(format!(
            "vector_embedding declares {dims} dimensions for model {:?}, but the descriptor \
             declares {} for vector field {:?}",
            embedding.model, derived.declared_dimensions, derived.field
        )));
    }
    Ok(MappedVectorBinding {
        declared_dimensions: dims,
        embedding: Some(embedding.clone()),
        ..derived.clone()
    })
}

/// `model "m" at 384 dimensions, DOT_PRODUCT, normalized`: an embedding as
/// an error message names it.
pub fn describe(embedding: &VectorEmbedding) -> String {
    let similarity = Similarity::try_from(embedding.similarity)
        .map_or("an unknown similarity", |s| s.as_str_name());
    format!(
        "model {:?} at {} dimensions, {similarity}, {}",
        embedding.model,
        embedding.dims,
        if embedding.normalize {
            "normalized"
        } else {
            "not normalized"
        }
    )
}

/// What `what` (a profile, a policy, a measurement) states as its model,
/// against the embedding the live vector field holds. A field that states
/// no embedding fails too: the model cannot be checked, and is not assumed.
pub fn require_model(
    what: &str,
    stated: &str,
    live: Option<&VectorEmbedding>,
) -> Result<(), String> {
    match live {
        Some(embedding) if embedding.model == stated => Ok(()),
        Some(embedding) => Err(format!(
            "{what} names embedding model {stated:?}, but the vector field holds {}",
            describe(embedding)
        )),
        None => Err(format!(
            "{what} names embedding model {stated:?}, but the vector field states no \
             embedding; start each shard with --vector-embedding-model, -dims, -similarity \
             and -normalize"
        )),
    }
}

/// Longest model id a binding carries: it is copied into every read receipt.
pub const MAX_MODEL_ID_BYTES: usize = 256;

/// The embedding a durable binding may carry.
pub(crate) fn check_embedding(embedding: &VectorEmbedding) -> Result<(), String> {
    let model = &embedding.model;
    if model.is_empty()
        || model.len() > MAX_MODEL_ID_BYTES
        || model.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(format!(
            "vector_embedding requires an exact model id: 1 to {MAX_MODEL_ID_BYTES} bytes \
             with no whitespace or control characters"
        ));
    }
    if embedding.dims == 0 {
        return Err("vector_embedding requires a positive dimension".into());
    }
    match Similarity::try_from(embedding.similarity) {
        Ok(Similarity::DotProduct | Similarity::MaxInnerProduct) => Ok(()),
        Ok(Similarity::Cosine) if embedding.normalize => Ok(()),
        Ok(Similarity::Cosine) => Err(
            "vector_embedding COSINE requires normalize: the engine scores inner products, \
             which equal cosine only over unit vectors"
                .into(),
        ),
        Ok(Similarity::Unspecified) | Err(_) => {
            Err("vector_embedding requires an explicit similarity".into())
        }
    }
}

/// Refuse a vector that is not the bound embedding's: another dimension, or
/// not unit length when the embedding normalizes.
pub fn check_vector(binding: &MappedVectorBinding, vector: &[f32]) -> Result<(), String> {
    let embedding = binding
        .embedding
        .as_ref()
        .ok_or("the vector binding carries no embedding")?;
    if vector.len() != binding.declared_dimensions as usize {
        return Err(format!(
            "the vector has {} floats; model {:?} is bound at {} dimensions",
            vector.len(),
            embedding.model,
            binding.declared_dimensions
        ));
    }
    if embedding.normalize {
        let squared: f32 = vector.iter().map(|value| value * value).sum();
        if (squared - 1.0).abs() > UNIT_LENGTH_TOLERANCE || squared.is_nan() {
            return Err(format!(
                "the vector's squared length is {squared}; model {:?} is bound as normalized, \
                 so every vector must have unit length",
                embedding.model
            ));
        }
    }
    Ok(())
}

/// Validate a decoded declaration against the fingerprint of its containing
/// binding. Only a trusted derivation or durable binding establishes ownership.
pub fn validate(
    binding: &MappedVectorBinding,
    expected_fingerprint: &str,
) -> Result<(), MappingError> {
    if binding.format_version != FORMAT_VERSION {
        return Err(MappingError::failed_precondition(
            "unsupported mapped vector binding version",
        ));
    }
    if binding.field.trim().is_empty()
        || binding.source_path.trim().is_empty()
        || matches!(binding.field.as_str(), "body" | "parent_id" | "group_id")
    {
        return Err(MappingError::invalid_argument(
            "mapped vector binding requires a distinct vector column and source path",
        ));
    }
    if !crate::mapped_analysis::valid_digest(&binding.plan_fingerprint)
        || binding.plan_fingerprint != expected_fingerprint
    {
        return Err(MappingError::failed_precondition(
            "mapped vector binding does not match the plan fingerprint",
        ));
    }
    Ok(())
}

/// Validate a durable binding: the derived identity plus its embedding.
pub fn validate_bound(
    binding: &MappedVectorBinding,
    expected_fingerprint: &str,
) -> Result<(), MappingError> {
    validate(binding, expected_fingerprint)?;
    let embedding = binding.embedding.as_ref().ok_or_else(|| {
        MappingError::failed_precondition("mapped vector binding carries no embedding")
    })?;
    check_embedding(embedding).map_err(MappingError::failed_precondition)?;
    if binding.declared_dimensions != embedding.dims {
        return Err(MappingError::failed_precondition(
            "mapped vector binding and its embedding disagree on the dimension",
        ));
    }
    Ok(())
}

/// Canonical codec for persistence and control-plane handoff. Empty bytes
/// are a binding that declares no vector field: it grants no vector name and
/// no embedding. Bytes that declare a field always carry its embedding.
pub fn decode(
    bytes: &[u8],
    expected_fingerprint: &str,
) -> Result<Option<MappedVectorBinding>, Status> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let binding = MappedVectorBinding::decode(bytes)
        .map_err(|_| Status::invalid_argument("malformed mapped vector binding"))?;
    validate_bound(&binding, expected_fingerprint)?;
    if binding.encode_to_vec() != bytes {
        return Err(Status::invalid_argument(
            "mapped vector binding is not canonical",
        ));
    }
    Ok(Some(binding))
}

#[cfg(test)]
mod tests;
