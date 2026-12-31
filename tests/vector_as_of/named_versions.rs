//! Which versions of its rows a shard reads, and what an answer from one
//! names.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_version_is_named_with_the_claim_it_came_with() {
    let node = node(0, None).await;
    let good = version(&node).await;
    let request = |stats: &TermStatsResponse| VectorRescoreRequest {
        vector: target(),
        candidate_ids: vec![1],
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        expected_stats_epoch: stats.stats_epoch,
        expected_stats_incarnation: stats.stats_incarnation.clone(),
        as_of: stats.rows.clone(),
        ..Default::default()
    };
    let mut unclaimed = good.clone();
    unclaimed.stats_epoch = 0;
    unclaimed.stats_incarnation = Vec::new();
    let mut ahead = good.clone();
    ahead.stats_epoch += 1;
    let mut more = good.clone();
    more.rows.as_mut().unwrap().vectors += 1;
    let mut link = NodeLink::local(node.clone());
    link.vector_rescore(request(&good)).await.unwrap();
    for (case, wrong) in [("unclaimed", unclaimed), ("ahead", ahead), ("more", more)] {
        let refused = link.vector_rescore(request(&wrong)).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{case}");
    }
}

/// A shard that started again gives its rows a new lifetime. Its count of
/// changes begins low and grows past the old one, so only the lifetime tells
/// that an earlier version is not one of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_that_started_again_refuses_the_versions_it_gave_before() {
    let dir = dir::tempdir("vector-as-of-restart");
    let node = node(0, Some(dir.as_ref())).await;
    let before = version(&node).await;
    delete(&node, vec![4]).await;
    let mut link = NodeLink::local(node.clone());
    link.flush(FlushRequest {}).await.unwrap();
    drop((link, node));

    let config = NodeConfig {
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        facet_fields: vec!["color".into()],
        integer_fields: vec!["size".into()],
        position_fields: vec!["body".into()],
        wal: true,
        index_path: Some(dir.join("shard.tv")),
        ..stated_embedding(TEST_MODEL, DIM)
    };
    let node = Arc::new(NodeServiceImpl::open(config, None).unwrap());
    for gone in 20..26 {
        let refused = answers(&node, &before).await.unwrap_err();
        assert!(is_stale_stats_epoch(&refused), "{refused}");
        delete(&node, vec![gone]).await;
    }
}

/// A caller joins two answers that name the same data, so a scan of an
/// earlier version must not name the current one.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_of_an_earlier_version_names_no_data_version() {
    let node = node(0, None).await;
    let named = async |stats: &TermStatsResponse, exact_fp32_scan| {
        let start = StartStreamSearch {
            vector_field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            vector: target(),
            exact_fp32_scan,
            as_of: stats.rows.clone(),
            ..Default::default()
        };
        let start = StreamSearchRequest {
            payload: Some(stream_search_request::Payload::Start(start)),
        };
        let mut link = NodeLink::local(node.clone());
        let frames = link.stream_search(tokio_stream::iter([start])).await;
        let mut frames = frames.unwrap().into_inner();
        while let Some(frame) = frames.message().await.unwrap() {
            if let Some(stream_search_response::Payload::Summary(summary)) = frame.payload {
                return summary.data_version;
            }
        }
        panic!("the stream ended without its summary");
    };
    let earlier = version(&node).await;
    for exact in [false, true] {
        assert!(!named(&earlier, exact).await.is_empty(), "exact {exact}");
    }
    add(&node, target(), 1 << 40).await;
    let now = version(&node).await;
    for exact in [false, true] {
        assert!(named(&earlier, exact).await.is_empty(), "exact {exact}");
        assert!(!named(&now, exact).await.is_empty(), "exact {exact}");
    }
}

/// An id of a row the version does not have is one of no row to it, also when
/// the row has a document and no vector yet.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_tells_no_identity_of_a_document_added_since() {
    let node = node(0, None).await;
    let mut link = NodeLink::local(node.clone());
    let earlier = version(&node).await;
    let document = AddDocumentsRequest {
        text: "late".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    link.add_documents(tokio_stream::iter([document]))
        .await
        .unwrap();
    let now = version(&node).await;
    for (stats, told) in [(&earlier, vec![1]), (&now, vec![1, ROWS as u64])] {
        let request = FetchValuesRequest {
            candidate_ids: vec![1, ROWS as u64],
            include_identities: true,
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation.clone(),
            as_of: stats.rows.clone(),
            ..Default::default()
        };
        let answer = link.fetch_values(request).await.unwrap().into_inner();
        let ids: Vec<u64> = answer.identities.iter().map(|row| row.doc_id).collect();
        assert_eq!(ids, told);
    }
}

/// Every compaction leaves a shard at the same count of changes, so only the
/// lifetime tells a version from before one from the rows after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_from_before_a_compaction_is_refused_at_the_same_count_of_changes() {
    let dir = dir::tempdir("vector-as-of-compacted");
    let node = node(0, Some(dir.as_ref())).await;
    let mut versions = Vec::new();
    for _ in 0..2 {
        let mut link = NodeLink::local(node.clone());
        link.flush(FlushRequest {}).await.unwrap();
        let compacted = node.clone();
        let request = CompactShardRequest::default();
        tokio::task::spawn_blocking(move || compacted.compact_shard(&request))
            .await
            .unwrap()
            .unwrap();
        versions.push(version(&node).await);
    }
    let revision = |stats: &TermStatsResponse| stats.rows.as_ref().unwrap().revision;
    assert_eq!(revision(&versions[0]), revision(&versions[1]));
    answers(&node, &versions[1]).await.unwrap();
    let refused = answers(&node, &versions[0]).await.unwrap_err();
    assert!(is_stale_stats_epoch(&refused), "{refused}");
}

/// Whichever call of a query finds that its shard has started anew, the
/// refusal carries the mark that tells a caller why.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_refused_for_a_version_that_ended_says_so() {
    let ways = queries();
    let pool = &ways[4].1;
    for rpc in ["StreamSearch", "FetchValues"] {
        let fleet = fleet().await;
        ask(&fleet.coordinator, pool.clone(), false).await.unwrap();
        let faults = fleet.faults[0].clone();
        fleet.faults[0].change_after(rpc, 0, async move {
            let anew = node(0, None).await;
            faults.restart_as(anew.as_ref().clone());
        });
        let refused = ask(&fleet.coordinator, pool.clone(), false).await;
        assert!(fleet.faults[0].changed(), "{rpc}");
        let refused = refused.unwrap_err();
        assert!(is_stale_stats_epoch(&refused), "{rpc}: {refused}");
    }
}
