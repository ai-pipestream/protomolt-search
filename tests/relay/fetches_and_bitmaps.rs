//! Roaring bitmap union and gap enforcement through a relay.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bitmaps_through_a_relay_lie_over_the_children_and_refuse_a_gap() {
    let leaves = lexical_leaves(&[true; LEX_LEAVES]).await;
    let l = &leaves.addrs;
    let relay_addr = relay_over(&[&l[1], &l[0]]).await;
    let mut relay = NodeServiceClient::connect(relay_addr).await.unwrap();
    let request = pipestream_search::pb::LexicalBitmapRequest {
        terms: vec!["court".into()],

        ..Default::default()
    };
    let through = relay
        .resolve_lexical_bitmap(request.clone())
        .await
        .expect("relayed lexical bitmap")
        .into_inner();
    assert_eq!(through.base_label, 0);
    assert_eq!(through.label_count, 2 * LEX_ROWS as u64);
    assert_ne!(through.stats_epoch, 0, "the epoch is a relay token");
    let mut want = vec![false; 2 * LEX_ROWS];
    for (child, addr) in l.iter().take(2).enumerate() {
        let direct = NodeServiceClient::connect(addr.clone())
            .await
            .unwrap()
            .resolve_lexical_bitmap(request.clone())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(direct.base_label, (child * LEX_ROWS) as u64);
        for position in 0..direct.label_count as usize {
            want[child * LEX_ROWS + position] =
                direct.bits[position / 8] & (1 << (position % 8)) != 0;
        }
    }
    let got: Vec<bool> = (0..2 * LEX_ROWS)
        .map(|position| through.bits[position / 8] & (1 << (position % 8)) != 0)
        .collect();
    assert_eq!(
        got, want,
        "the relayed bitmap is the children's laid side by side"
    );
    assert!(got.iter().any(|&b| b), "the term matched");
    // The token translates on a rescore that echoes it.
    let stats = relay
        .term_stats(TermStatsRequest {
            terms: vec!["court".into()],
            fields: Vec::new(),

            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let members: Vec<u64> = got
        .iter()
        .enumerate()
        .filter_map(|(id, &member)| member.then_some(id as u64))
        .collect();
    let rescored = relay
        .bm25_rescore(pipestream_search::pb::Bm25RescoreRequest {
            terms: vec!["court".into()],
            global_doc_count: stats.doc_count,
            global_total_doc_length: stats.total_doc_length,
            global_doc_frequencies: stats.doc_frequencies.clone(),
            candidate_ids: members.clone(),
            k1: 1.2,
            b: 0.75,
            expected_stats_epoch: through.stats_epoch,
            expected_stats_incarnation: through.stats_incarnation.clone(),
            score_stages: Vec::new(),

            ..Default::default()
        })
        .await
        .expect("the bitmap's token is a claim the relay translates")
        .into_inner();
    assert_eq!(rescored.hits.len(), members.len());
    // The filter and vector bitmaps share the layout.
    let filtered = relay
        .resolve_filter_bitmap(pipestream_search::pb::FilterBitmapRequest {
            geo_filters: Vec::new(),
            filter: pipestream_search::cel::compile_filter(r#"court == "scotus""#)
                .expect("compiles"),

            ..Default::default()
        })
        .await
        .expect("relayed filter bitmap")
        .into_inner();
    assert_eq!(filtered.base_label, 0);
    assert_eq!(filtered.label_count, 2 * LEX_ROWS as u64);
    assert_eq!(filtered.filter_columns_known, vec![true]);
    let scotus = (0..2 * LEX_ROWS)
        .filter(|position| filtered.bits[position / 8] & (1 << (position % 8)) != 0)
        .count();
    assert_eq!(scotus, LEX_ROWS, "every other document is scotus");
    let vectors = relay
        .resolve_vector_bitmap(pipestream_search::pb::VectorBitmapRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            ..Default::default()
        })
        .await
        .expect("relayed vector bitmap")
        .into_inner();
    assert_eq!(vectors.label_count, 2 * LEX_ROWS as u64);
    assert_ne!(
        vectors.stats_epoch, 0,
        "vector membership carries a physical relay token"
    );
    assert_eq!(vectors.stats_incarnation.len(), 32);

    // A child past a gap: the layout the parent would derive is a lie,
    // so the routes refuse by name.
    let (gapped, _handle) = start_empty_node(NodeConfig {
        slot_offset: (LEX_ROWS + 3) as u64,
        analysis_addr: Some(leaves.analysis.clone()),
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    })
    .await;
    let relay_addr = relay_over(&[&l[0], &gapped]).await;
    let mut relay = NodeServiceClient::connect(relay_addr).await.unwrap();
    let err = relay
        .resolve_vector_bitmap(pipestream_search::pb::VectorBitmapRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(err.message().contains("gap"), "{}", err.message());
    let err = relay
        .vector_rescore(pipestream_search::pb::VectorRescoreRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: leaves.corpus[..DIM].to_vec(),
            candidate_ids: vec![0],

            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(err.message().contains("gap"), "{}", err.message());
}
