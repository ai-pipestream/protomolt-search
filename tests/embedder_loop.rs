//! The full on-device loop: text -> `StaticEmbedder` vector -> embedded
//! ingest -> hybrid retrieval, over a SYNTHETIC Model2Vec table so the test
//! needs no model download and runs everywhere the workspace tests run.
//!
//! The synthetic vocabulary places finance words and food words in disjoint
//! subspaces, so the decisive assertion is semantic: the query "home loan"
//! shares NO token with any document, its BM25 leg is empty, and the
//! mortgage document must still win purely through the vector leg — the
//! capability an embedder adds to the embedded runtime. The second query
//! shares tokens AND meaning with the smoothie document and must carry
//! provenance from both legs.

mod common;

use pipestream_search::harness::TEST_MODEL;
use std::time::{SystemTime, UNIX_EPOCH};

use common::fit_calibration;
use pipestream_search::analyzer::body_spec;
use pipestream_search::embedded::{EmbeddedSearch, EmbeddedSearchConfig, EmbeddedShardConfig};
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, FusionMode, HybridLegOptions, HybridSearchRequest,
};
use protomolt_embedder::StaticEmbedder;

#[path = "common/scratch.rs"]
mod scratch;
use scratch::{scratch_path, ScratchPath};

const DIM: usize = 32;
const BIT_WIDTH: usize = 4;

/// Vocabulary in id order. Finance words share dims 0..4, food words share
/// dims 16..20, and every word gets a private dim so no two rows are equal.
/// `[UNK]` is deliberately non-zero: the embedder must exclude it, and a bug
/// that pooled it would drag every vector toward the same junk direction.
const WORDS: [(&str, usize, usize); 9] = [
    ("[UNK]", 24, 28),
    ("mortgage", 0, 8),
    ("refinancing", 0, 9),
    ("paperwork", 0, 10),
    ("banana", 16, 11),
    ("smoothie", 16, 12),
    ("recipe", 16, 13),
    ("home", 0, 14),
    ("loan", 0, 15),
];

fn synthetic_model_dir() -> ScratchPath {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = scratch_path(&format!(
        "protomolt-embedder-loop-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    let vocab: serde_json::Map<String, serde_json::Value> = WORDS
        .iter()
        .enumerate()
        .map(|(id, (word, _, _))| ((*word).to_string(), serde_json::json!(id)))
        .collect();
    let tokenizer = serde_json::json!({
        "normalizer": {"type": "BertNormalizer", "clean_text": true,
                        "handle_chinese_chars": true, "strip_accents": null, "lowercase": true},
        "pre_tokenizer": {"type": "BertPreTokenizer"},
        "added_tokens": [{"id": 0, "content": "[UNK]", "special": true}],
        "model": {"type": "WordPiece", "unk_token": "[UNK]",
                   "continuing_subword_prefix": "##", "max_input_chars_per_word": 100,
                   "vocab": vocab}
    });
    std::fs::write(dir.join("tokenizer.json"), tokenizer.to_string()).unwrap();

    let mut rows = Vec::with_capacity(WORDS.len() * DIM);
    for (_, base, private) in WORDS {
        let mut row = [0.0f32; DIM];
        row[base..base + 4].fill(1.0);
        row[private] = 0.5;
        rows.extend_from_slice(&row);
    }
    let header = format!(
        r#"{{"embeddings":{{"dtype":"F32","shape":[{},{DIM}],"data_offsets":[0,{}]}}}}"#,
        WORDS.len(),
        rows.len() * 4
    );
    let mut safetensors = Vec::new();
    safetensors.extend_from_slice(&(header.len() as u64).to_le_bytes());
    safetensors.extend_from_slice(header.as_bytes());
    for value in rows {
        safetensors.extend_from_slice(&value.to_le_bytes());
    }
    std::fs::write(dir.join("model.safetensors"), safetensors).unwrap();
    dir
}

/// The calibration sample: for a static table the coordinate
/// distribution is a property of the model, so the sample is every
/// single-word vector plus the documents themselves.
fn calibration_sample(embedder: &StaticEmbedder, doc_vectors: &[Vec<f32>]) -> Vec<f32> {
    let mut sample = Vec::new();
    for (word, _, _) in &WORDS[1..] {
        sample.extend(embedder.embed(word).expect("vocabulary words pool"));
    }
    for vector in doc_vectors {
        sample.extend_from_slice(vector);
    }
    sample
}

/// Add `documents`, then their vectors in document order.
async fn ingest_in_document_order(
    runtime: &EmbeddedSearch,
    documents: &[&str],
    doc_vectors: &[Vec<f32>],
) {
    runtime
        .add_documents(
            0,
            documents
                .iter()
                .map(|text| AddDocumentsRequest {
                    text: (*text).into(),
                    analysis: Some(body_spec()),
                    ..Default::default()
                })
                .collect(),
        )
        .await
        .unwrap();
    // Vectors stream in DOCUMENT ORDER: AddVectors assigns ids by position,
    // and this ordering is the entire doc/vector alignment contract.
    runtime
        .add_vectors(
            0,
            vec![AddVectorsRequest::vectors_only(
                doc_vectors.concat(),
                DIM as u32,
                TEST_MODEL,
            )],
        )
        .await
        .unwrap();
}

/// A hybrid search of `text` for the top two, its vector embedded by
/// `embedder`, under `legs`.
async fn hybrid(
    runtime: &EmbeddedSearch,
    embedder: &StaticEmbedder,
    text: &str,
    legs: Option<HybridLegOptions>,
) -> pipestream_search::pb::HybridSearchResponse {
    runtime
        .hybrid_search(HybridSearchRequest {
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            text: text.into(),
            vector: embedder.embed(text).unwrap(),
            k: 2,
            analysis: Some(body_spec()),
            legs,
            ..Default::default()
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn embed_ingest_hybrid_loop() {
    let model_dir = synthetic_model_dir();
    let embedder = StaticEmbedder::load(&model_dir).unwrap();
    assert_eq!((embedder.rows(), embedder.dim()), (WORDS.len(), DIM));

    let documents = ["mortgage refinancing paperwork", "banana smoothie recipe"];
    let doc_vectors: Vec<Vec<f32>> = documents
        .iter()
        .map(|text| embedder.embed(text).expect("documents pool"))
        .collect();

    // Calibrate from the embedder's own outputs: for a static table the
    // coordinate distribution is a property of the model, so the fit sample
    // is every single-word vector plus the documents themselves.
    let sample = calibration_sample(&embedder, &doc_vectors);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &sample);

    let runtime = EmbeddedSearch::create(EmbeddedSearchConfig::single(
        EmbeddedShardConfig::in_memory(0)
            .with_vector_embedding(pipestream_search::harness::embedding(TEST_MODEL, DIM)),
    ))
    .await
    .unwrap();
    // Through the COORDINATOR, not shard_client: hybrid's vector leg fans
    // out from coordinator state, so calibration must be broadcast, not
    // set per shard behind the coordinator's back.
    let applied = runtime
        .broadcast_vector_backend(pipestream_search::harness::embedded_broadcast_request(
            DIM,
            BIT_WIDTH,
            &shift,
            &scale,
            String::new(),
        ))
        .await
        .unwrap();
    assert!(applied.results.iter().all(|result| result.ok));
    ingest_in_document_order(&runtime, &documents, &doc_vectors).await;

    // Semantic-only retrieval: "home loan" appears in NEITHER document, so
    // the BM25 leg is empty and only the vector leg can rank the mortgage
    // document first.
    // GLOBAL_RANK explicitly: the default cascade mode generates vector
    // candidates and RERANKS them by BM25, so a query whose lexical leg is
    // empty surfaces nothing there — the proto directs true fusion to
    // GLOBAL_RANK, and an SDK doing "semantic search with optional
    // keywords" must select it the same way.
    let legs = Some(HybridLegOptions {
        fusion_mode: FusionMode::GlobalRank as i32,
        ..Default::default()
    });
    let semantic = hybrid(&runtime, &embedder, "home loan", legs).await;
    assert_eq!(semantic.hits.len(), 2);
    assert_eq!(
        semantic.hits[0].doc_id, 0,
        "mortgage doc must win on meaning"
    );
    assert_eq!(semantic.hits[0].vector_rank, Some(1));
    assert_eq!(
        semantic.hits[0].bm25_rank, None,
        "no query token occurs in any document; a BM25 rank here means the \
         lexical leg matched something it should not have"
    );

    // Fused retrieval: "smoothie recipe" matches the food document by both
    // token and meaning, and the winning hit must carry provenance from
    // BOTH legs.
    let fused = hybrid(&runtime, &embedder, "smoothie recipe", legs).await;
    assert_eq!(fused.hits[0].doc_id, 1);
    assert_eq!(fused.hits[0].vector_rank, Some(1));
    assert_eq!(fused.hits[0].bm25_rank, Some(1));

    drop(runtime);
}
