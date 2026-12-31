use super::*;

fn row(vector_id: u64, score: f32) -> ScoredHit {
    ScoredHit {
        vector_id,
        score,
        ..Default::default()
    }
}

fn ids(hits: &[ScoredHit]) -> Vec<u64> {
    hits.iter().map(|hit| hit.vector_id).collect()
}

#[test]
fn rows_the_top_k_holds_or_outranks_are_not_kept_beside_it() {
    let baseline = [row(1, 0.9), row(2, 0.5)];
    let rows = || {
        vec![
            row(9, 0.4),
            row(8, 0.5),
            row(2, 0.5),
            row(7, 0.7),
            row(7, 0.7),
        ]
    };
    let kept = beside(&baseline, 2, rows());
    assert_eq!(ids(&kept), [7, 8]);
    assert!(kept.iter().all(|row| row.opportunistic));
    // A top k that is not full has room for every row there is.
    assert_eq!(ids(&beside(&baseline, 3, rows())), [7, 8, 9]);
    assert!(beside(&[], 1, []).is_empty());
}

#[test]
fn dropping_the_tagged_rows_leaves_the_ranked_top_k() {
    let baseline = vec![row(5, 0.9), row(3, 0.5), row(4, 0.5)];
    let extras = beside(&baseline, 3, [row(1, 0.5), row(6, 0.95), row(2, 0.7)]);
    let hits = ranked(baseline.clone(), extras);
    assert_eq!(ids(&hits), [6, 5, 2, 3, 4, 1]);
    assert!(hits.windows(2).all(|pair| pair[0].score >= pair[1].score));
    let kept: Vec<&ScoredHit> = hits.iter().filter(|hit| !hit.opportunistic).collect();
    let ranks: Vec<u32> = kept.iter().map(|hit| hit.baseline_rank).collect();
    assert_eq!(ranks, [1, 2, 3]);
    assert!(kept
        .iter()
        .zip(&baseline)
        .all(|(a, b)| a.vector_id == b.vector_id));
    let tagged = hits.iter().filter(|hit| hit.opportunistic);
    assert!(tagged.into_iter().all(|hit| hit.baseline_rank == 0));
}
