use super::*;

/// A staged query coalesced with an exhaustive one must not pull it off the
/// chunk scan: the exhaustive query keeps its whole boundary tie group, as it
/// would alone, while the staged query runs the provider's own search.
#[test]
fn a_staged_neighbor_leaves_an_exhaustive_query_tie_complete() {
    let (n, dim, k) = (512, 64, 3);
    let mut index = VectorIndex::create(crate::vector::EMBEDDED_TURBOVEC, dim, 4).unwrap();
    index.add(&unit_vectors(n, dim, 0xC40C_0002), dim).unwrap();
    let query = unit_vectors(1, dim, 0x0E50_0006);
    for _ in 0..6 {
        index.add(&query, dim).unwrap();
    }
    let exhaustive = BatchQuery {
        vector: &query,
        k,
        keep_ties: true,
        allow: None,
        enumerate_max_rows: None,
        controls: Default::default(),
        patience: None,
        floor_prune: None,
    };
    let staged = BatchQuery {
        keep_ties: false,
        controls: crate::vector::SelectionControls {
            staged: true,
            ..Default::default()
        },
        ..exhaustive
    };
    let solo = chunked_topk_batch(&index, &[exhaustive], 1, &mut |_| None, &mut |_, _| false);
    let mixed = chunked_topk_batch(
        &index,
        &[staged, exhaustive, staged],
        1,
        &mut |_| None,
        &mut |_, _| false,
    );
    assert_eq!(solo[0].0.len(), 6, "the whole boundary tie group survives");
    assert_eq!(
        mixed[1].0, solo[0].0,
        "the coalesced result equals the solo one"
    );
    assert!(solo[0].1.chunk_calls > 1);
    assert_eq!(
        mixed[1].1.chunk_calls, solo[0].1.chunk_calls,
        "the exhaustive query kept the chunk scan"
    );
    for position in [0, 2] {
        assert!(
            mixed[position].0.len() <= k,
            "a staged query returns at most k"
        );
        assert_eq!(mixed[position].1.chunk_calls, 1, "one whole-index search");
    }
}
