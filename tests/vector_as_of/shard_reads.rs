//! What one shard counts, folds and orders as of a version.

use super::*;
use pipestream_search::cel;

const TERMS: [&str; 3] = ["row", "5", "79"];

fn terms() -> Vec<String> {
    TERMS.map(String::from).to_vec()
}

/// The documents a restricted view admits.
fn small() -> Option<DocumentVisibility> {
    Some(DocumentVisibility {
        filter: cel::compile_filter("size < 30").unwrap(),
    })
}

async fn counted(
    node: &Arc<NodeServiceImpl>,
    named: &TermStatsResponse,
    visibility: Option<DocumentVisibility>,
) -> Result<TermStatsResponse, Status> {
    let request = TermStatsRequest {
        terms: terms(),
        fields: ["body", "no such field"]
            .map(|field| FieldTerms {
                field: field.into(),
                terms: terms(),
            })
            .to_vec(),
        visibility,
        expected_stats_epoch: named.stats_epoch,
        expected_stats_incarnation: named.stats_incarnation.clone(),
        as_of: named.rows.clone(),
        ..Default::default()
    };
    let mut link = NodeLink::local(node.clone());
    link.term_stats(request)
        .await
        .map(|stats| stats.into_inner())
}

async fn folded(
    node: &Arc<NodeServiceImpl>,
    named: &TermStatsResponse,
    doc_ids: Option<Vec<u64>>,
) -> Result<(AggregateShardResponse, QuantileCountsResponse), Status> {
    let size = cel::compile_value("size").unwrap();
    let percentiles = vec![CompiledPercentile {
        expr: Some(size.clone()),
        name: "p".into(),
    }];
    let request = AggregateShardRequest {
        aggregations: vec![CompiledAggregation {
            expr: Some(size),
            op: AggregateOp::Sum as i32,
            name: "sum".into(),
            max_distinct: 0,
        }],
        group_by: "color".into(),
        max_groups: 10,
        percentiles: percentiles.clone(),
        restrict_doc_ids: doc_ids.is_some(),
        doc_ids: doc_ids.clone().unwrap_or_default(),
        expected_stats_epoch: named.stats_epoch,
        expected_stats_incarnation: named.stats_incarnation.clone(),
        as_of: named.rows.clone(),
        ..Default::default()
    };
    let mut link = NodeLink::local(node.clone());
    let mut folds = link.aggregate_shard(request).await?.into_inner();
    folds.groups.sort_by(|a, b| a.value.cmp(&b.value));
    let request = QuantileCountsRequest {
        exprs: percentiles,
        targets: vec![QuantileTarget {
            expr_index: 0,
            threshold_bits: folds.percentile_partials[0].max_bits,
        }],
        restrict_doc_ids: doc_ids.is_some(),
        doc_ids: doc_ids.unwrap_or_default(),
        expected_stats_epoch: named.stats_epoch,
        expected_stats_incarnation: named.stats_incarnation.clone(),
        as_of: named.rows.clone(),
        ..Default::default()
    };
    let counts = link.quantile_counts(request).await?.into_inner();
    Ok((folds, counts))
}

/// The rows by id and by size, all of them and those with the term "5".
async fn listed(
    node: &Arc<NodeServiceImpl>,
    named: &TermStatsResponse,
) -> Result<Vec<Vec<u64>>, Status> {
    let mut link = NodeLink::local(node.clone());
    let mut out = Vec::new();
    for sorted in [false, true] {
        for lexical_terms in [Vec::new(), vec!["5".to_string()]] {
            let sort = BrowseSort {
                column: "size".into(),
                descending: true,
                ..Default::default()
            };
            let request = BrowseShardRequest {
                k: 200,
                first_page: true,
                sort: sorted.then_some(sort).into_iter().collect(),
                analysis_fingerprint: pipestream_search::analyzer::analysis_fingerprint(Some(
                    &body_spec(),
                )),
                lexical_terms,
                expected_stats_epoch: named.stats_epoch,
                expected_stats_incarnation: named.stats_incarnation.clone(),
                as_of: named.rows.clone(),
                ..Default::default()
            };
            let page = link.browse_shard(request).await?.into_inner();
            assert_eq!(page.stats_epoch, named.stats_epoch);
            out.push(page.doc_ids);
        }
    }
    Ok(out)
}

/// Every answer without how the rows are stored, which a flush may change.
async fn reads(node: &Arc<NodeServiceImpl>, named: &TermStatsResponse) -> Result<Reads, Status> {
    let mut folds = Vec::new();
    for ids in [None, Some((0..ROWS as u64 + 10).step_by(2).collect())] {
        let (mut fold, counts) = folded(node, named, ids).await?;
        for epoch in [fold.stats_epoch, counts.stats_epoch] {
            assert_eq!(epoch, named.stats_epoch);
        }
        (fold.segments_total, fold.segments_skipped) = (0, 0);
        folds.push((fold, counts));
    }
    let stats = [
        counted(node, named, None).await?,
        counted(node, named, small()).await?,
    ];
    for stats in &stats {
        assert_eq!(stats.rows, named.rows);
        assert_eq!(stats.stats_epoch, named.stats_epoch);
    }
    Ok(Reads {
        stats,
        folds,
        listed: listed(node, named).await?,
    })
}

#[derive(Debug, PartialEq)]
struct Reads {
    stats: [TermStatsResponse; 2],
    folds: Vec<(AggregateShardResponse, QuantileCountsResponse)>,
    listed: Vec<Vec<u64>>,
}

/// The counts as another shard has them that never held the other rows.
fn check_counts(reads: &Reads, documents: u64, with_five: u32) {
    let [all, some] = &reads.stats;
    assert_eq!(all.doc_count, documents);
    assert_eq!(all.total_doc_length, 2 * documents);
    assert_eq!(all.doc_frequencies, [documents as u32, with_five, 1]);
    assert_eq!(all.field_stats[0].doc_frequencies, all.doc_frequencies);
    assert_eq!(all.field_stats[0].total_doc_length, all.total_doc_length);
    assert!(!all.field_stats[1].known);
    assert!(some.doc_count < documents && some.doc_count > 0);
    assert_eq!(some.doc_frequencies[0] as u64, some.doc_count);
    assert_eq!(reads.folds[0].0.matched, documents);
    assert_eq!(reads.folds[0].1.counts, [documents]);
    let lengths: Vec<_> = reads.listed.iter().map(Vec::len).collect();
    let (all, five) = (documents as usize, with_five as usize);
    assert_eq!(lengths, [all, five, all, five]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_counts_folds_and_orders_the_rows_of_a_version() {
    let dir = dir::tempdir("reads-as-of");
    let node = node(0, Some(dir.as_ref())).await;
    let whole = version(&node).await;
    let at_whole = reads(&node, &whole).await.unwrap();
    check_counts(&at_whole, ROWS as u64, 1);

    // Rows past a version that never saw a delete, then deletes on both
    // sides of its end.
    add(&node, unit_vectors(6, DIM, 9), 1).await;
    assert_eq!(reads(&node, &whole).await.unwrap(), at_whole, "added");
    let more = version(&node).await;
    let at_more = reads(&node, &more).await.unwrap();
    check_counts(&at_more, ROWS as u64 + 6, 2);
    delete(&node, vec![5, 40, ROWS as u64 + 1]).await;
    let fewer = version(&node).await;
    let at_fewer = reads(&node, &fewer).await.unwrap();
    check_counts(&at_fewer, ROWS as u64 + 3, 1);
    add(&node, unit_vectors(6, DIM, 10), 2).await;

    let versions = [(&whole, &at_whole), (&more, &at_more), (&fewer, &at_fewer)];
    for (named, before) in versions {
        assert_eq!(&reads(&node, named).await.unwrap(), before, "deleted");
    }
    let mut link = NodeLink::local(node.clone());
    link.flush(FlushRequest {}).await.unwrap();
    delete(&node, vec![6]).await;
    for (named, before) in versions {
        assert_eq!(&reads(&node, named).await.unwrap(), before, "sealed");
    }

    let compacted = node.clone();
    let request = CompactShardRequest::default();
    tokio::task::spawn_blocking(move || compacted.compact_shard(&request))
        .await
        .unwrap()
        .unwrap();
    for refused in [
        counted(&node, &fewer, None).await.err(),
        folded(&node, &fewer, None).await.err(),
        listed(&node, &fewer).await.err(),
    ] {
        let refused = refused.expect("the version ended");
        assert!(is_stale_stats_epoch(&refused), "{refused}");
    }
}

/// A version comes with its claim, and is one of a single shard's rows.
#[tokio::test(flavor = "multi_thread")]
async fn statistics_of_a_version_are_asked_for_with_its_claim() {
    let node = node(0, None).await;
    let good = version(&node).await;
    let request = TermStatsRequest {
        expected_stats_epoch: good.stats_epoch,
        expected_stats_incarnation: good.stats_incarnation.clone(),
        as_of: good.rows.clone(),
        ..Default::default()
    };
    let unclaimed = TermStatsRequest {
        expected_stats_epoch: 0,
        expected_stats_incarnation: Vec::new(),
        ..request.clone()
    };
    let without_rows = TermStatsRequest {
        as_of: None,
        ..request.clone()
    };
    let probe = TermStatsRequest {
        version_only: true,
        ..request.clone()
    };
    let without_nodes = TermStatsRequest {
        left_out: vec!["x".into()],
        ..request.clone()
    };
    let mut link = NodeLink::local(node.clone());
    link.term_stats(request).await.unwrap();
    for wrong in [unclaimed, without_rows, probe, without_nodes] {
        let refused = link.term_stats(wrong.clone()).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{wrong:?}");
    }
}
