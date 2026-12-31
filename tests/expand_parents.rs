//! ExpandParents (#507): every admitted chunk of a parent document, on one
//! node and across shards through the coordinator.

mod common;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::{
    analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND},
    coordinator::{CoordinatorServiceImpl, RequestFilters},
    node::NodeConfig,
    pb::{node_service_client::NodeServiceClient, *},
};
use tonic::{transport::Channel, Code};

const SELF_PARENT: u64 = 1 << 63;

fn config(slot_offset: u64) -> NodeConfig {
    NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(16),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        facet_fields: vec!["audience".into()],
        slot_offset,
        ..Default::default()
    }
}

/// One chunk: its parent (None = no lineage), audience and span start.
struct Chunk(Option<u64>, &'static str, u32);

async fn seed(client: &mut NodeServiceClient<Channel>, chunks: &[Chunk], seed: u64) {
    let vectors = common::unit_vectors(chunks.len().max(2), 16, seed);
    let (shift, scale) = common::fit_calibration(16, 4, &vectors);
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            16, 4, &shift, &scale,
        ))
        .await
        .unwrap();
    append(client, chunks, &vectors).await;
}

/// Adds chunks to an already configured shard, one vector per chunk.
async fn append(client: &mut NodeServiceClient<Channel>, chunks: &[Chunk], vectors: &[f32]) {
    for (chunk, vector) in chunks.iter().zip(vectors.chunks(16)) {
        client
            .add_documents(tokio_stream::iter([AddDocumentsRequest {
                text: "alpha".into(),
                analysis: Some(body_spec()),
                facets: vec![FacetValue {
                    field: "audience".into(),
                    value: chunk.1.into(),
                }],
                lineage: chunk.0.map(|parent_id| DocLineage {
                    parent_id,
                    span_start: chunk.2,
                    span_end: chunk.2 + 5,
                    ..Default::default()
                }),
                ..Default::default()
            }]))
            .await
            .unwrap();
        pipestream_search::harness::add_vectors(
            client,
            tokio_stream::iter([AddVectorsRequest::vectors_only(
                vector.to_vec(),
                16,
                TEST_MODEL,
            )]),
        )
        .await
        .unwrap();
    }
}

/// Rows 0..6: parent 10 owns 0, 2, 4 (row 2 private); parent 11 owns 1, 5;
/// row 3 has no lineage.
fn corpus() -> Vec<Chunk> {
    vec![
        Chunk(Some(10), "public", 40),
        Chunk(Some(11), "public", 0),
        Chunk(Some(10), "private", 20),
        Chunk(None, "public", 0),
        Chunk(Some(10), "public", 0),
        Chunk(Some(11), "public", 9),
    ]
}

fn request(parent_ids: Vec<u64>) -> ExpandParentsRequest {
    ExpandParentsRequest {
        parent_ids,
        max_rows_per_parent: 10,
        ..Default::default()
    }
}

/// `(parent, admitted count, [(doc_id, span_start)])` per listed parent.
type Listed = Vec<(u64, u32, Vec<(u64, u32)>)>;

fn listed(reply: &ExpandParentsResponse) -> Listed {
    reply
        .parents
        .iter()
        .map(|p| {
            (
                p.parent_id,
                p.admitted_rows,
                p.rows.iter().map(|r| (r.doc_id, r.span_start)).collect(),
            )
        })
        .collect()
}

fn filter(cel: &str) -> FilterExpr {
    pipestream_search::cel::compile_filter(cel)
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn every_admitted_row_of_each_parent_comes_back_in_request_order() {
    let (address, server) = common::start_empty_node(config(0)).await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    seed(&mut client, &corpus(), 7001).await;
    let reply = client
        .expand_parents(request(vec![11, 10, SELF_PARENT | 3, 99]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        listed(&reply),
        vec![
            (11, 2, vec![(1, 0), (5, 9)]),
            (10, 3, vec![(0, 40), (2, 20), (4, 0)]),
            (SELF_PARENT | 3, 1, vec![(3, 0)]),
        ]
    );
    assert!(reply.stats_epoch > 0);
    assert_eq!(reply.stats_incarnation.len(), 32);
    assert_eq!(reply.slot_offset, 0);
    assert_eq!(reply.document_slots, 6);
    // A self-parent tag on row 0, which has lineage, names no document.
    let reply = client
        .expand_parents(request(vec![SELF_PARENT]))
        .await
        .unwrap()
        .into_inner();
    assert!(reply.parents.is_empty());
    server.abort();
}

#[tokio::test]
async fn the_view_the_filter_and_deletes_remove_rows_and_counts() {
    let (address, server) = common::start_empty_node(config(0)).await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    seed(&mut client, &corpus(), 7002).await;
    let mut viewed = request(vec![10]);
    viewed.visibility = Some(DocumentVisibility {
        filter: Some(filter("audience == 'public'")),
    });
    let reply = client.expand_parents(viewed).await.unwrap().into_inner();
    assert_eq!(listed(&reply), vec![(10, 2, vec![(0, 40), (4, 0)])]);
    assert_eq!(reply.visibility_columns_known, vec![true]);
    let mut filtered = request(vec![10]);
    filtered.filter = Some(filter("audience == 'private'"));
    let reply = client.expand_parents(filtered).await.unwrap().into_inner();
    assert_eq!(listed(&reply), vec![(10, 1, vec![(2, 20)])]);
    assert_eq!(reply.filter_columns_known, vec![true]);
    let mut unknown = request(vec![10]);
    unknown.filter = Some(filter("missing == 'x'"));
    let reply = client.expand_parents(unknown).await.unwrap().into_inner();
    assert!(reply.parents.is_empty());
    assert_eq!(reply.filter_columns_known, vec![false]);
    client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![4, 3],
            expected_wal_generation: None,
        })
        .await
        .unwrap();
    let reply = client
        .expand_parents(request(vec![10, SELF_PARENT | 3]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed(&reply), vec![(10, 2, vec![(0, 40), (2, 20)])]);
    server.abort();
}

#[tokio::test]
async fn a_parent_over_the_cap_reports_its_count_without_rows() {
    let (address, server) = common::start_empty_node(config(0)).await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    seed(&mut client, &corpus(), 7003).await;
    let mut capped = request(vec![10, 11]);
    capped.max_rows_per_parent = 2;
    let reply = client.expand_parents(capped).await.unwrap().into_inner();
    assert_eq!(
        listed(&reply),
        vec![(10, 3, vec![]), (11, 2, vec![(1, 0), (5, 9)])]
    );
    server.abort();
}

#[tokio::test]
async fn malformed_requests_and_stale_versions_are_refused() {
    let (address, server) = common::start_empty_node(config(0)).await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    seed(&mut client, &corpus(), 7004).await;
    for (bad, needle) in [
        (request(vec![]), "parent_ids is empty"),
        (request(vec![10, 10]), "listed twice"),
        (
            ExpandParentsRequest {
                max_rows_per_parent: 0,
                ..request(vec![10])
            },
            "max_rows_per_parent",
        ),
    ] {
        let status = client.expand_parents(bad).await.unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
        assert!(status.message().contains(needle), "{status:?}");
    }
    let current = client
        .expand_parents(request(vec![10]))
        .await
        .unwrap()
        .into_inner();
    let mut pinned = request(vec![10]);
    pinned.expected_stats_epoch = current.stats_epoch;
    pinned.expected_stats_incarnation = current.stats_incarnation.clone();
    client.expand_parents(pinned.clone()).await.unwrap();
    client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![0],
            expected_wal_generation: None,
        })
        .await
        .unwrap();
    assert_eq!(
        client.expand_parents(pinned).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    server.abort();
}

/// Parent 10 has chunks on both shards; the coordinator returns them all.
#[tokio::test]
async fn the_coordinator_gathers_a_parent_split_across_shards() {
    let (first, first_server) = common::start_empty_node(config(0)).await;
    let (second, second_server) = common::start_empty_node(config(1000)).await;
    seed(
        &mut NodeServiceClient::connect(first.clone()).await.unwrap(),
        &corpus(),
        7005,
    )
    .await;
    seed(
        &mut NodeServiceClient::connect(second.clone()).await.unwrap(),
        &[
            Chunk(Some(10), "public", 60),
            Chunk(Some(12), "public", 0),
            Chunk(Some(10), "public", 80),
        ],
        7006,
    )
    .await;
    let coordinator = CoordinatorServiceImpl::new(vec![first, second]);
    let documents = coordinator
        .expand_parents(&[10, 12, 77], &RequestFilters::default(), 8)
        .await
        .unwrap();
    assert!(documents.whole);
    let documents = documents.documents;
    assert_eq!(
        documents[&10].chunks,
        vec![(0, 40), (2, 20), (4, 0), (1000, 60), (1002, 80)]
    );
    assert_eq!(documents[&12].chunks, vec![(1001, 0)]);
    assert!(documents[&77].chunks.is_empty());
    // Five chunks in total: a cap of 4 refuses, though neither shard holds
    // more than three.
    let status = coordinator
        .expand_parents(&[10], &RequestFilters::default(), 4)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(
        status.message().contains("parent 10 has 5 admitted chunks"),
        "{status:?}"
    );
    let filtered = RequestFilters {
        tree: Some(filter("audience == 'private'")),
        ..Default::default()
    };
    let documents = coordinator
        .expand_parents(&[10], &filtered, 8)
        .await
        .unwrap()
        .documents;
    assert_eq!(documents[&10].chunks, vec![(2, 20)]);
    let unknown = RequestFilters {
        tree: Some(filter("missing == 'x'")),
        ..Default::default()
    };
    assert!(coordinator
        .expand_parents(&[10], &unknown, 8)
        .await
        .is_err());
    assert_eq!(
        coordinator
            .expand_parents(&[10], &RequestFilters::default(), 0)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    first_server.abort();
    second_server.abort();
}

/// The oracle: every live row's parent through ResolveParents, grouped.
async fn oracle(
    client: &mut NodeServiceClient<Channel>,
    parents: &[u64],
) -> Vec<(u64, u32, Vec<u64>)> {
    let resolved = client
        .resolve_parents(ResolveParentsRequest {
            doc_ids: (0..64).collect(),
            fields: vec![LineageField::ParentId as i32],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    parents
        .iter()
        .filter_map(|&parent| {
            let rows: Vec<u64> = resolved
                .parents
                .iter()
                .filter(|row| row.parent_id == parent)
                .map(|row| row.doc_id)
                .collect();
            let count = rows.len() as u32;
            (count > 0).then_some((parent, count, rows))
        })
        .collect()
}

async fn expanded(
    client: &mut NodeServiceClient<Channel>,
    parents: &[u64],
) -> Vec<(u64, u32, Vec<u64>)> {
    listed(
        &client
            .expand_parents(request(parents.to_vec()))
            .await
            .unwrap()
            .into_inner(),
    )
    .into_iter()
    .map(|(parent, count, rows)| (parent, count, rows.into_iter().map(|(id, _)| id).collect()))
    .collect()
}

#[tokio::test]
async fn expansion_matches_the_lineage_oracle_through_seal_compaction_and_reopen() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("expand-parents-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(16),
        index_path: Some(dir.join("shard.tv")),
        wal: true,
        ..config(0)
    };
    let parents = [10, 11, 12, SELF_PARENT | 3];
    let (address, server) = common::start_empty_node(cfg.clone()).await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    seed(&mut client, &corpus(), 7007).await;
    client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![2],
            expected_wal_generation: None,
        })
        .await
        .unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    // A tail written after the seal: parent 10 now spans a sealed segment
    // and the live tail.
    append(
        &mut client,
        &[Chunk(Some(10), "public", 100), Chunk(Some(12), "public", 0)],
        &common::unit_vectors(2, 16, 7008),
    )
    .await;
    let sealed = expanded(&mut client, &parents).await;
    assert_eq!(sealed, oracle(&mut client, &parents).await);
    assert_eq!(sealed[0].2.len(), 3, "{sealed:?}");
    client.flush(FlushRequest {}).await.unwrap();
    client
        .compact_shard(CompactShardRequest::default())
        .await
        .unwrap();
    let compacted = expanded(&mut client, &parents).await;
    assert_eq!(compacted, oracle(&mut client, &parents).await);
    assert_eq!(compacted[0].1, 3, "{compacted:?}");
    client.flush(FlushRequest {}).await.unwrap();
    drop(client);
    server.abort();
    let _ = server.await;
    let (address, server) = common::start_opened_node(cfg).await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    assert_eq!(expanded(&mut client, &parents).await, compacted);
    server.abort();
    let _ = server.await;
    std::fs::remove_dir_all(dir).unwrap();
}

/// Adds one vector with no document: slot 6, which is its own parent.
async fn add_vector_only_row(client: &mut NodeServiceClient<Channel>, seed: u64) {
    pipestream_search::harness::add_vectors(
        client,
        tokio_stream::iter([AddVectorsRequest::vectors_only(
            common::unit_vectors(1, 16, seed),
            16,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_vector_only_row_is_admitted_only_when_nothing_restricts_membership() {
    let (address, server) = common::start_empty_node(config(0)).await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    seed(&mut client, &corpus(), 7009).await;
    add_vector_only_row(&mut client, 7010).await;
    let plain = client
        .expand_parents(request(vec![SELF_PARENT | 6]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed(&plain), vec![(SELF_PARENT | 6, 1, vec![(6, 0)])]);
    assert_eq!(plain.document_slots, 7);
    let mut filtered = request(vec![SELF_PARENT | 6]);
    filtered.filter = Some(filter("audience == 'public'"));
    let reply = client.expand_parents(filtered).await.unwrap().into_inner();
    assert!(reply.parents.is_empty(), "{:?}", listed(&reply));
    let mut viewed = request(vec![SELF_PARENT | 6]);
    viewed.visibility = Some(DocumentVisibility {
        filter: Some(filter("audience == 'public'")),
    });
    let reply = client.expand_parents(viewed).await.unwrap().into_inner();
    assert!(reply.parents.is_empty(), "{:?}", listed(&reply));
    server.abort();
}

#[tokio::test]
async fn a_deleted_vector_only_row_is_not_listed() {
    let (address, server) = common::start_empty_node(config(0)).await;
    let mut client = NodeServiceClient::connect(address).await.unwrap();
    seed(&mut client, &corpus(), 7011).await;
    add_vector_only_row(&mut client, 7012).await;
    client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![6],
            expected_wal_generation: None,
        })
        .await
        .unwrap();
    let reply = client
        .expand_parents(request(vec![SELF_PARENT | 6]))
        .await
        .unwrap()
        .into_inner();
    assert!(reply.parents.is_empty(), "{:?}", listed(&reply));
    server.abort();
}

#[tokio::test]
async fn a_shard_that_cannot_answer_fails_the_whole_expansion() {
    let (first, first_server) = common::start_empty_node(config(0)).await;
    seed(
        &mut NodeServiceClient::connect(first.clone()).await.unwrap(),
        &corpus(),
        7013,
    )
    .await;
    // Port 9 (discard) has no gRPC server: the second shard never answers.
    let coordinator = CoordinatorServiceImpl::new(vec![first, "http://127.0.0.1:9".into()]);
    let status = coordinator
        .expand_parents(&[10], &RequestFilters::default(), 8)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    first_server.abort();
}
