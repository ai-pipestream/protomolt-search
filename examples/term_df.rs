//! Per-term document frequency across the fleet, for one query.
//!
//! A slow BM25 query is almost always a df problem: block-max pruning
//! can only skip a block whose best possible contribution cannot reach
//! the floor, and a term matching a large fraction of the corpus has both
//! a huge posting list and an idf too low to ever produce a skippable
//! bound. Several such terms in one query and the pruner degenerates to
//! an exhaustive walk over hundreds of millions of postings.
//!
//! This asks every shard for its share and sums them, which is exactly
//! what the coordinator does before scoring, so the numbers here are the
//! ones the scorer actually sees.
//!
//! ```text
//! term_df --nodes=127.0.0.1:59300,... --analysis-addr=http://127.0.0.1:59202 \
//!         --text="federal rules of civil procedure rule 12b6"
//! ```

use pipestream_search::analyzer;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{AnalysisSpec, FieldTerms, TermStatsRequest};

fn arg(key: &str, default: &str) -> String {
    let prefix = format!("--{key}=");
    std::env::args()
        .find_map(|a| a.strip_prefix(&prefix).map(str::to_string))
        .unwrap_or_else(|| default.to_string())
}

fn body_spec() -> AnalysisSpec {
    pipestream_search::analyzer::body_spec()
}

/// The fleet's statistics on both surfaces.
struct Shares {
    dfs: Vec<u64>,
    legacy_dfs: Vec<u64>,
    doc_count: u64,
    total_len: u64,
    field_len: u64,
}

/// Both stat surfaces in one round: the legacy body totals that
/// `fanout_bm25_seeded` scores with, and the per-field shares that
/// `fanout_bm25_fused` scores with. They feed the SAME idf and avgdl
/// for the body field, so any disagreement means the two query paths
/// are scoring the same corpus differently.
async fn fleet_shares(
    nodes: &[String],
    field: &str,
    terms: &[String],
) -> Result<Shares, Box<dyn std::error::Error>> {
    let mut shares = Shares {
        dfs: vec![0; terms.len()],
        legacy_dfs: vec![0; terms.len()],
        doc_count: 0,
        total_len: 0,
        field_len: 0,
    };
    for node in nodes {
        let mut client = NodeServiceClient::connect(node.clone()).await?;
        let r = client
            .term_stats(TermStatsRequest {
                version_only: false,
                visibility: None,
                terms: terms.to_vec(),
                fields: vec![FieldTerms {
                    field: field.to_string(),
                    terms: terms.to_vec(),
                }],
                ..Default::default()
            })
            .await?
            .into_inner();
        shares.doc_count += r.doc_count;
        shares.total_len += r.total_doc_length;
        for (acc, df) in shares.legacy_dfs.iter_mut().zip(&r.doc_frequencies) {
            *acc += u64::from(*df);
        }
        if let Some(fs) = r.field_stats.first() {
            shares.field_len += fs.total_doc_length;
            for (acc, df) in shares.dfs.iter_mut().zip(&fs.doc_frequencies) {
                *acc += u64::from(*df);
            }
        }
    }
    Ok(shares)
}

fn print_costs(field: &str, shards: usize, terms: &[String], shares: &Shares) {
    println!(
        "field {field:?}, {} documents across {} shards",
        shares.doc_count, shards
    );
    println!("  {:<16} {:>14} {:>8}   cost", "term", "df", "% corpus");
    let mut order: Vec<usize> = (0..terms.len()).collect();
    order.sort_by_key(|&i| std::cmp::Reverse(shares.dfs[i]));
    let mut total = 0u64;
    for i in order {
        let pct = shares.dfs[i] as f64 / shares.doc_count.max(1) as f64 * 100.0;
        total += shares.dfs[i];
        // A term in most of the corpus has near-zero idf and a posting
        // list the length of the corpus: it cannot discriminate and
        // cannot be skipped, so it is pure cost.
        let note = if pct > 50.0 {
            "DOMINATES: near-zero idf, unskippable"
        } else if pct > 10.0 {
            "expensive"
        } else {
            ""
        };
        println!(
            "  {:<16} {:>14} {:>7.1}%   {note}",
            terms[i], shares.dfs[i], pct
        );
    }
    println!(
        "  {:<16} {:>14}  postings the scorer must consider",
        "TOTAL", total
    );
}

/// Both surfaces side by side; exits with 1 when they disagree.
fn print_surfaces(field: &str, shares: &Shares) {
    let avg = |len: u64| len as f64 / shares.doc_count.max(1) as f64;
    println!("\n  stat surface        total_doc_length        avgdl   used by");
    println!(
        "  legacy body         {:>16} {:>12.2}   Bm25Search with no fields (seeded)",
        shares.total_len,
        avg(shares.total_len)
    );
    println!(
        "  field {field:<14}{:>16} {:>12.2}   Bm25Search with fields (fused), hybrid",
        shares.field_len,
        avg(shares.field_len)
    );
    if shares.total_len != shares.field_len || shares.legacy_dfs != shares.dfs {
        // Same field, same corpus: the two surfaces must agree, or the
        // two query paths are scoring different corpora and every
        // comparison between them is meaningless.
        println!(
            "\n  MISMATCH: the two paths do not agree about {field:?}.\n  \
             df legacy {:?}\n  df field  {:?}",
            shares.legacy_dfs, shares.dfs
        );
        std::process::exit(1);
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let nodes: Vec<String> = arg("nodes", "127.0.0.1:59300")
        .split(',')
        .map(|s| {
            let s = s.trim();
            if s.starts_with("http") {
                s.to_string()
            } else {
                format!("http://{s}")
            }
        })
        .collect();
    let analysis_addr = arg("analysis-addr", "http://127.0.0.1:59202");
    let text = arg("text", "federal rules of civil procedure rule 12b6");
    let field = arg("field", "body");

    // Same analysis the index was built with, deduped in first-seen
    // order: this is the term set the scorer walks.
    let doc = analyzer::analyze_document(&analysis_addr, &text, Some(&body_spec())).await?;
    let mut terms: Vec<String> = Vec::new();
    for (t, _, _) in doc.into_body().terms {
        if !terms.contains(&t) {
            terms.push(t);
        }
    }
    if terms.is_empty() {
        println!("no terms after analysis");
        return Ok(());
    }

    let shares = fleet_shares(&nodes, &field, &terms).await?;
    print_costs(&field, nodes.len(), &terms, &shares);
    print_surfaces(&field, &shares);
    Ok(())
}
