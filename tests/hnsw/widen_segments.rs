//! Paused walks over a shard of several sealed segments.

use super::*;

/// A shard whose rows lie in four sealed segments, each with a graph of its
/// own, and a tail.
async fn shard_of_segments(tag: &str) -> Shard {
    let dir = tempdir(&format!("widen_{tag}"));
    let node = NodeServiceImpl::open(config(&dir, 0), None).unwrap();
    let faults = Faults::default();
    let (addr, _) = serve_faulty(node, faults.clone()).await;
    configure_as(&addr, &fixtures::fixed_graph_index()).await;
    for part in 0..4 {
        let ids: Vec<usize> = (part * 3_000..(part + 1) * 3_000).collect();
        append_identified(
            &addr,
            &ids,
            1,
            on_side(3_000, 1.0, 0x71DE_0000 + part as u64),
        )
        .await;
        flush(&addr).await;
    }
    delete(&addr, (0..12_000).step_by(601).collect()).await;
    let ids: Vec<usize> = (12_000..12_050).collect();
    append_identified(&addr, &ids, 1, on_side(50, 1.0, 0x71DE_0200)).await;
    Shard { dir, addr, faults }
}

/// Every segment whose walk paused goes on, not only the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_scan_goes_on_in_every_segment() {
    let shard = shard_of_segments("segments").await;
    let mut went_on = 0;
    for q in 0..12 {
        let (rows, whole) = alone(&shard.addr, q).await;
        let mut talk = Talk::open(&shard.addr, start(q, offer(60_000))).await;
        let summary = match talk.next().await.unwrap() {
            Said::Unsettled(_) => {
                went_on += 1;
                talk.bar(None).await;
                talk.summary().await
            }
            Said::Summary(summary) => summary,
            other => panic!("{other:?}"),
        };
        assert_eq!((&talk.rows, work(&summary)), (&rows, work(&whole)), "q{q}");
    }
    assert!(went_on > 0);
}
