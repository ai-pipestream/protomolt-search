//! Which field a SPLADE query scores: a field no shard indexes, or one no
//! shard keeps a SPLADE section for, is refused with the field named
//! instead of answering zero hits, an empty field is refused instead of
//! meaning "body", and a field some shards lack is scored where it exists.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::scratch::{scratch_path, ScratchPath};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{ScoreSpladeRequest, SpladeTermWeight};
use pipestream_search::postings::{AnalyzedDoc, AnalyzedField, Bm25Store};
use tonic::Code;

const SHARD_SPAN: u64 = 100;

struct Shard {
    node: NodeServiceImpl,
    addr: String,
    server: ServerTask,
    _root: ScratchPath,
}

impl Drop for Shard {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Shard `shard` holding three rows over `fields`, each row weighting term
/// "a" in every field; with `splade` false the fields keep no SPLADE terms.
async fn shard(shard: usize, fields: &[&str], splade: bool) -> Shard {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let root = scratch_path(&format!(
        "splade-fields-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let stage = root.join("stage");
    std::fs::create_dir_all(&stage).unwrap();
    let mut store = Bm25Store::with_text_fields(fields);
    for row in 0..3u16 {
        let field = || AnalyzedField {
            terms: vec![("a".into(), 1, Vec::new())],
            length: 1,
            splade: if splade {
                vec![("a".into(), row + 1)]
            } else {
                Vec::new()
            },
            splade_scale_bits: 1.0_f32.to_bits(),
            ..Default::default()
        };
        store.add_document(
            u32::from(row),
            format!("shard {shard} row {row}"),
            AnalyzedDoc {
                fields: fields.iter().map(|_| field()).collect(),
                ..Default::default()
            },
        );
    }
    let bm25 = stage.join("source.bm25");
    store.save(&bm25).unwrap();
    let path = root.join("index");
    common::catalog::seal_bm25_file(&path, &bm25);
    std::fs::remove_dir_all(&stage).unwrap();
    let node = NodeServiceImpl::open(
        NodeConfig {
            slot_offset: shard as u64 * SHARD_SPAN,
            index_path: Some(path),
            bm25_fields: fields.iter().map(|f| f.to_string()).collect(),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let service = NodeServiceImpl::into_server(node.clone(), pipestream_search::MAX_MESSAGE_BYTES);
    let (addr, server) = serve(service).await;
    Shard {
        node,
        addr,
        server,
        _root: root,
    }
}

fn coordinator(shards: &[Shard]) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(shards.iter().map(|s| s.addr.clone()).collect())
}

async fn score(shards: &[Shard], field: &str) -> Result<Vec<(u64, f32)>, tonic::Status> {
    coordinator(shards)
        .score_splade(field, &[("a".into(), 1.0)], 0.0, 10, "")
        .await
}

#[tokio::test]
async fn a_field_no_shard_indexes_is_refused_with_its_name() {
    let shards = [
        shard(0, &["body"], true).await,
        shard(1, &["body"], true).await,
    ];
    let error = score(&shards, "bdoy").await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    assert!(
        error.message().contains("\"bdoy\"") && error.message().contains("no shard indexes"),
        "{error}"
    );
}

#[tokio::test]
async fn a_field_with_no_splade_section_anywhere_is_refused() {
    let shards = [
        shard(0, &["body"], false).await,
        shard(1, &["body"], false).await,
    ];
    let error = score(&shards, "body").await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    assert!(
        error.message().contains("\"body\"") && error.message().contains("no SPLADE section"),
        "{error}"
    );
}

#[tokio::test]
async fn an_empty_field_is_refused_by_the_coordinator_and_the_node() {
    let shards = [shard(0, &["body"], true).await];
    let error = score(&shards, "").await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    assert!(error.message().contains("requires a field"), "{error}");

    let request = ScoreSpladeRequest {
        query_weights: vec![SpladeTermWeight {
            term: "a".into(),
            weight: 1.0,
        }],
        k: 3,
        ..Default::default()
    };
    let error = NodeServiceClient::connect(shards[0].addr.clone())
        .await
        .unwrap()
        .score_splade(request)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    assert!(error.message().contains("requires a field"), "{error}");
}

/// A field some shards lack, or keep without SPLADE terms, is scored on the
/// shards that have it: the answer is theirs, as a BM25 field's is.
#[tokio::test]
async fn a_field_some_shards_lack_is_scored_where_it_exists() {
    let shards = [
        shard(0, &["body"], true).await,
        shard(1, &["title"], true).await,
        shard(2, &["body"], false).await,
    ];
    let hits = score(&shards, "body").await.unwrap();
    let ids: Vec<u64> = hits.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, [2, 1, 0], "{hits:?}");
}

#[tokio::test]
async fn the_node_helper_refuses_a_field_it_cannot_score() {
    let indexed = shard(0, &["body"], true).await;
    let error = indexed
        .node
        .score_splade_field("bdoy", &[("a".into(), 1.0)], 0.0, 3, None)
        .unwrap_err();
    assert!(
        error.message().contains("does not index field \"bdoy\""),
        "{error}"
    );
    let plain = shard(1, &["body"], false).await;
    let error = plain
        .node
        .score_splade_field("body", &[("a".into(), 1.0)], 0.0, 3, None)
        .unwrap_err();
    assert!(error.message().contains("no SPLADE section"), "{error}");
}

/// A coordinator over one relay that fronts the shards: the relay merges
/// its children's flags, so its answer must carry `splade_known` up. A
/// relay that dropped it would have every SPLADE query through it refused.
async fn score_through_relay(
    shards: &[Shard],
    field: &str,
) -> Result<Vec<(u64, f32)>, tonic::Status> {
    let children = shards.iter().map(|s| s.addr.clone()).collect();
    let (relay, _service, _handle) = pipestream_search::harness::start_relay(children).await;
    CoordinatorServiceImpl::new(vec![relay])
        .score_splade(field, &[("a".into(), 1.0)], 0.0, 10, "")
        .await
}

#[tokio::test]
async fn a_relay_carries_the_splade_flag_so_its_queries_are_served() {
    let shards = [
        shard(0, &["body"], true).await,
        shard(1, &["body"], false).await,
    ];
    let direct = score(&shards, "body").await.unwrap();
    let relayed = score_through_relay(&shards, "body").await.unwrap();
    assert_eq!(relayed, direct);
    assert_eq!(
        relayed.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [2, 1, 0]
    );
}

#[tokio::test]
async fn a_relay_over_shards_that_cannot_score_the_field_is_refused() {
    let shards = [
        shard(0, &["body"], false).await,
        shard(1, &["body"], false).await,
    ];
    let error = score_through_relay(&shards, "body").await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    assert!(error.message().contains("no SPLADE section"), "{error}");
    let error = score_through_relay(&shards, "bdoy").await.unwrap_err();
    assert!(
        error.message().contains("no shard indexes field \"bdoy\""),
        "{error}"
    );
}
