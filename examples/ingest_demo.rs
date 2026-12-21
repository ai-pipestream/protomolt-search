//! Live-interop demo: ingest documents into a pipestream-search node through
//! `turbo-client` / `turbo-kserve`, then run distributed BM25 queries
//! and fetch raw texts for highlighting.
//!
//! Usage (`turbo-kserve` or `--analysis-addr=turbo` and a pipestream-search node+coordinator running):
//!
//! ```text
//! cargo run --example ingest_demo -- \
//!     --node=127.0.0.1:50051 --coordinator=127.0.0.1:50050
//! ```
//!
//! The analysis spec is WHITESPACE tokenizer + PORTER stemmer + term
//! vectors in MODE_FULL with SOURCE_STEMS — so the terms landing in the
//! postings are pure-Rust Porter stems, and every occurrence keeps its
//! original-text span for highlighting.

use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_client::SearchServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, Bm25SearchRequest, GetDocumentsRequest, TermStatsRequest,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

const DOCS: [&str; 4] = [
    "The dogs are barking loudly at the running foxes",
    "A single dog barks at every passing runner",
    "Running through the forest, the fox escaped the hounds",
    "Completely unrelated sentences about cooking recipes and kitchen knives",
];

fn arg(key: &str) -> Option<String> {
    let prefix = format!("--{key}=");
    std::env::args().find_map(|a| a.strip_prefix(&prefix).map(str::to_string))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let node = format!(
        "http://{}",
        arg("node").unwrap_or_else(|| "127.0.0.1:50051".into())
    );
    let coordinator = format!(
        "http://{}",
        arg("coordinator").unwrap_or_else(|| "127.0.0.1:50050".into())
    );

    // WHITESPACE tokenizer, PORTER stemmer, MODE_FULL, SOURCE_STEMS.
    let spec = pipestream_search::analyzer::body_spec();

    let mut node_client = NodeServiceClient::connect(node).await?;

    // --- Ingest ------------------------------------------------------------
    let (tx, rx) = mpsc::channel(8);
    for text in DOCS {
        tx.send(AddDocumentsRequest {
            unsigned_integers: Vec::new(),
            map_integers: Vec::new(),
            map_unsigned_integers: Vec::new(),
            derived_fingerprint: String::new(),
            nlp_materialization: String::new(),
            original_source: None,
            source_chunk_ordinal: None,
            identity: None,
            collection: String::new(),
            cased_field: String::new(),
            sentence_fields: Vec::new(),
            materialize: None,
            map_numerics: Vec::new(),
            map_facets: Vec::new(),
            numerics: Vec::new(),
            facets: Vec::new(),
            text: text.to_string(),
            analysis: Some(spec.clone()),
            lineage: None,
            fields: Vec::new(),
            integers: Vec::new(),
            timestamps: Vec::new(),
            geo_points: Vec::new(),
            quality: None,
            geography: None,
            phrases: Vec::new(),
            phrase_fingerprint: 0,
            phrase_field: String::new(),
            position_fields: Vec::new(),
            bigram_fields: Vec::new(),
        })
        .await?;
    }
    drop(tx);
    let ingested = node_client
        .add_documents(ReceiverStream::new(rx))
        .await?
        .into_inner();
    println!(
        "ingested {} documents (total {}, first global id {})\n",
        ingested.added, ingested.total, ingested.first_id
    );

    // --- What landed in the postings (TermStats) ---------------------------
    let stats = node_client
        .term_stats(TermStatsRequest {
            version_only: false,
            visibility: None,
            terms: ["dog", "bark", "run", "runner", "fox", "kitchen"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
            fields: Vec::new(),
        })
        .await?
        .into_inner();
    println!("TermStats (df per term — Porter stems as stored in the postings):");
    for (term, df) in ["dog", "bark", "run", "runner", "fox", "kitchen"]
        .iter()
        .zip(stats.doc_frequencies.iter())
    {
        println!("  {term:<10} df={df}");
    }
    println!(
        "  (shard docs: {}, total doc length: {})\n",
        stats.doc_count, stats.total_doc_length
    );

    // --- Distributed BM25 queries ------------------------------------------
    let mut search_client = SearchServiceClient::connect(coordinator).await?;
    for query in ["dogs barking", "running", "fox", "kitchen"] {
        let response = search_client
            .bm25_search(Bm25SearchRequest {
                explain: false,
                collection: String::new(),
                highlight: None,
                projections: Vec::new(),
                filter: String::new(),
                map_facet_fields: Vec::new(),
                score_stages: Vec::new(),
                facet_fields: Vec::new(),
                text: query.to_string(),
                k: 10,
                analysis: Some(spec.clone()),
                min_score: 0.0,
                fields: Vec::new(),
                range_facet_fields: Vec::new(),
                geo_filters: Vec::new(),
                stats_fields: Vec::new(),
                cardinality_fields: Vec::new(),
                phrase: None,
                prefixes: Vec::new(),
                synonyms: Vec::new(),
                synonyms_off: false,
                pre_analyzed_terms: Vec::new(),
                allow_partial_results: None,
                shard_timeout_ms: None,
                query_timeout_ms: None,
                include_shard_stats: false,
            })
            .await?
            .into_inner();
        println!("query {query:?}:");
        for hit in &response.hits {
            let spans: Vec<String> = hit
                .terms
                .iter()
                .map(|t| {
                    let offs: Vec<String> = t
                        .offsets
                        .iter()
                        .map(|o| format!("[{},{})", o.start, o.end))
                        .collect();
                    format!("{}@{}", t.term, offs.join(","))
                })
                .collect();
            println!(
                "  doc {} score {:.4}  {}",
                hit.doc_id,
                hit.score,
                spans.join("  ")
            );
        }
        if response.hits.is_empty() {
            println!("  (no hits)");
        }

        // --- Highlight: slice one span out of the raw stored text ---------
        if let Some(hit) = response.hits.first() {
            if let Some(term) = hit.terms.first() {
                if let Some(span) = term.offsets.first() {
                    let docs = node_client
                        .get_documents(GetDocumentsRequest {
                            doc_ids: vec![hit.doc_id],
                            ..Default::default()
                        })
                        .await?
                        .into_inner();
                    let text = &docs.documents[0].text;
                    let slice = &text[span.start as usize..span.end as usize];
                    println!(
                        "  highlight: doc {} span [{},{}) of {text:?} = {slice:?} (term {:?})",
                        hit.doc_id, span.start, span.end, term.term
                    );
                }
            }
        }
        println!();
    }
    Ok(())
}
