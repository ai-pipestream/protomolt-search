//! A durable vector binding carries the embedding its bind stated.

use super::*;
use prost::Message;

fn derived() -> MappedVectorBinding {
    crate::mapping::derive_plan(
        include_bytes!("../../tests/fixtures/vector-binding/descriptor.bin"),
        "vector_binding.Named",
    )
    .unwrap()
    .vector_binding
    .unwrap()
}

fn embedding(dims: u32) -> VectorEmbedding {
    VectorEmbedding::dot_product("minilm-l6-v2", dims)
}

/// The fixture's dimension when it declares one, else four.
fn dims(derived: &MappedVectorBinding) -> u32 {
    match derived.declared_dimensions {
        0 => 4,
        declared => declared,
    }
}

#[test]
fn a_bind_records_the_embedding_and_its_dimension() {
    let derived = derived();
    assert_eq!(derived.embedding, None);
    let dims = dims(&derived);
    let bound = bind(&derived, Some(&embedding(dims))).unwrap();
    assert_eq!(bound.declared_dimensions, dims);
    assert_eq!(bound.embedding, Some(embedding(dims)));
    assert_eq!(
        (&bound.field, &bound.source_path),
        (&derived.field, &derived.source_path)
    );
    let bytes = bound.encode_to_vec();
    assert_eq!(
        decode(&bytes, &bound.plan_fingerprint).unwrap(),
        Some(bound)
    );
}

#[test]
fn a_bind_refuses_a_missing_or_contradictory_embedding() {
    let derived = derived();
    let dims = dims(&derived);
    let refused = |embedding: Option<VectorEmbedding>, needle: &str| {
        let error = Status::from(bind(&derived, embedding.as_ref()).unwrap_err());
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{needle}");
        assert!(error.message().contains(needle), "{}", error.message());
    };
    refused(None, "vector_embedding is required");
    for model in ["", " minilm", "minilm "] {
        let mut unnamed = embedding(dims);
        unnamed.model = model.into();
        refused(Some(unnamed), "exact model id");
    }
    refused(Some(embedding(0)), "positive dimension");
    let cosine = |normalize| VectorEmbedding {
        similarity: Similarity::Cosine as i32,
        normalize,
        ..embedding(dims)
    };
    refused(Some(cosine(false)), "COSINE requires normalize");
    assert!(bind(&derived, Some(&cosine(true))).is_ok());
    for similarity in [Similarity::Unspecified as i32, 99] {
        let mut unstated = embedding(dims);
        unstated.similarity = similarity;
        refused(Some(unstated), "explicit similarity");
    }
    if derived.declared_dimensions != 0 {
        refused(Some(embedding(dims + 1)), "but the descriptor declares");
    }
}

#[test]
fn a_durable_binding_without_its_embedding_is_not_read() {
    let derived = derived();
    let fingerprint = derived.plan_fingerprint.clone();
    let unbound = decode(&derived.encode_to_vec(), &fingerprint).unwrap_err();
    assert_eq!(unbound.code(), tonic::Code::FailedPrecondition);
    assert!(unbound.message().contains("carries no embedding"));
    let mut disagreeing = bind(&derived, Some(&embedding(dims(&derived)))).unwrap();
    disagreeing.declared_dimensions += 1;
    let error = decode(&disagreeing.encode_to_vec(), &fingerprint).unwrap_err();
    assert!(error.message().contains("disagree on the dimension"));
    let mut older = derived;
    older.format_version = 1;
    let error = decode(&older.encode_to_vec(), &fingerprint).unwrap_err();
    assert!(error
        .message()
        .contains("unsupported mapped vector binding version"));
}

#[test]
fn a_vector_of_another_dimension_or_length_is_refused() {
    let mut bound = bind(&derived(), Some(&embedding(dims(&derived())))).unwrap();
    bound.declared_dimensions = 4;
    bound.embedding.as_mut().unwrap().dims = 4;
    assert!(check_vector(&bound, &[2.0, 0.0, 0.0, 0.0]).is_ok());
    let short = check_vector(&bound, &[1.0, 0.0, 0.0]).unwrap_err();
    assert!(
        short.contains("3 floats") && short.contains("bound at 4 dimensions"),
        "{short}"
    );
    bound.embedding.as_mut().unwrap().normalize = true;
    assert!(check_vector(&bound, &[0.6, 0.8, 0.0, 0.0]).is_ok());
    for vector in [[2.0, 0.0, 0.0, 0.0], [0.0; 4], [f32::NAN, 0.0, 0.0, 0.0]] {
        let long = check_vector(&bound, &vector).unwrap_err();
        assert!(
            long.contains("unit length") && long.contains("minilm-l6-v2"),
            "{long}"
        );
    }
}

#[test]
fn a_stated_model_must_be_the_one_the_vector_field_holds() {
    let held = VectorEmbedding::dot_product("minilm", 384);
    require_model("profile \"p\"", "minilm", Some(&held)).unwrap();
    let other = require_model("profile \"p\"", "bge", Some(&held)).unwrap_err();
    assert_eq!(
        other,
        "profile \"p\" names embedding model \"bge\", but the vector field holds model \
         \"minilm\" at 384 dimensions, VECTOR_EMBEDDING_SIMILARITY_DOT_PRODUCT, not normalized"
    );
    let none = require_model("profile \"p\"", "bge", None).unwrap_err();
    assert!(none.contains("states no embedding"), "{none}");
}
