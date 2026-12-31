//! The bar a whole search tells its paused shards, against the rule worked
//! out by hand.

use super::*;

fn start_for(q: u64, k: u32) -> StartStreamSearch {
    let reported = if k < 100 { k } else { 0 };
    StartStreamSearch {
        candidate_depth: Some(k),
        keep_rows: Some(k),
        widen_together: Some(StreamWidenOffer {
            max_wait_ms: 60_000,
            best_scores: reported,
            rows_before_bar: true,
            first_depth: None,
        }),
        ..start(q, None)
    }
}

/// The bar of an answer of `k` rows, worked out by hand from what the shards
/// said before they paused: under 100 rows, the place-`2k` score among the
/// best scores they reported (place 100 at most); from 100 rows, the `k`-th
/// score of the rows they sent.
fn bar_by_hand(k: u32, said: &[(StreamSearchSummary, BTreeMap<u64, u32>)]) -> Option<f32> {
    let k = k as usize;
    let mut scores: Vec<f32> = if k < 100 {
        said.iter()
            .flat_map(|(scan, _)| scan.best_scores.clone())
            .collect()
    } else {
        let rows = said.iter().flat_map(|(_, rows)| rows.values());
        rows.map(|&bits| f32::from_bits(bits)).collect()
    };
    scores.sort_unstable_by(|a, b| b.total_cmp(a));
    let place = if k < 100 { (2 * k).min(100) } else { k };
    scores.get(place - 1).copied()
}

/// How far each shard walked when its paused walks went on under `bar`, and
/// how many shards paused.
async fn walked_under(addrs: &[String], q: u64, k: u32, bar: Bar) -> (Vec<(u32, u32, u64)>, usize) {
    let mut talks = Vec::new();
    let mut said = Vec::new();
    for addr in addrs {
        let mut talk = Talk::open(addr, start_for(q, k)).await;
        let (paused, scan) = match talk.next().await.unwrap() {
            Said::Unsettled(paused) => (true, paused.scan.unwrap()),
            Said::Summary(summary) => (false, summary),
            other => panic!("{other:?}"),
        };
        said.push((scan, talk.rows.clone()));
        talks.push((paused, talk));
    }
    let score = match bar {
        Bar::ByHand => bar_by_hand(k, &said),
        Bar::Missing => None,
    };
    let mut walked = Vec::new();
    let paused_shards = talks.iter().filter(|(paused, _)| *paused).count();
    for ((paused, mut talk), (scan, _)) in talks.into_iter().zip(said) {
        let summary = if paused {
            talk.bar(score).await;
            talk.summary().await
        } else {
            scan
        };
        walked.push((
            summary.beam_doublings,
            summary.widest_beam,
            summary.blocks_scanned,
        ));
    }
    (walked, paused_shards)
}

#[derive(Clone, Copy)]
enum Bar {
    ByHand,
    Missing,
}

/// A whole search tells its paused shards the bar the rule puts, below 100
/// rows and from 100 on: each shard walks as far as it does when told that
/// bar by hand. A bar left out would have walked further. On shards of
/// [`ROWS`] rows a search for 100 or more scores every row and no walk
/// pauses, so that half runs on shards twice as large, and each half proves
/// that walks paused and that the bar cut some short.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_search_tells_its_shards_the_bar_the_rule_puts() {
    let filters = pipestream_search::coordinator::RequestFilters::default();
    for (rows, k) in [(ROWS, 10), (2 * ROWS, 120)] {
        let mut shards = Vec::new();
        for at in 0..3 {
            shards.push(shard_of(&format!("bar_rule_{k}"), at, rows).await);
        }
        let addrs: Vec<String> = shards.iter().map(|it| it.addr.clone()).collect();
        let coordinator = identified_coordinator(addrs.clone()).with_stream_search(true);
        let (mut paused, mut cut) = (0, 0);
        for q in 0..8 {
            let vector = far_query(q);
            let whole = coordinator
                .fanout_stream_search(&format!("bar-{q}-{k}"), &vector, k, None, &filters)
                .await
                .unwrap();
            let walked: Vec<(u32, u32, u64)> = whole
                .summaries
                .iter()
                .map(|s| (s.beam_doublings, s.widest_beam, s.blocks_scanned))
                .collect();
            let (by_hand, stopped) = walked_under(&addrs, q, k, Bar::ByHand).await;
            assert_eq!(walked, by_hand, "q{q} k{k}");
            let (without, _) = walked_under(&addrs, q, k, Bar::Missing).await;
            paused += stopped;
            cut += usize::from(without != by_hand);
        }
        assert!(paused > 0, "no walk paused at k {k}");
        assert!(cut > 0, "the bar never cut a walk short at k {k}");
        drop(shards);
    }
}

/// A shard of `rows` rows on the near side, as [`shard`] makes them.
async fn shard_of(tag: &str, at: usize, rows: usize) -> Shard {
    let dir = tempdir(&format!("widen_{tag}_{at}"));
    let config = NodeConfig {
        slot_offset: (at * 2 * rows) as u64,
        ..super::super::seeded_changes::config(&dir)
    };
    let node = NodeServiceImpl::open(config, None).unwrap();
    let faults = Faults::default();
    let (addr, _) = serve_faulty(node, faults.clone()).await;
    configure_as(&addr, &fixtures::fixed_graph_index()).await;
    let first = at * 2 * rows;
    let ids: Vec<usize> = (first..first + rows).collect();
    append_identified(&addr, &ids, 1, on_side(rows, 1.0, 0x71DE_0000 + at as u64)).await;
    delete(&addr, (first..first + GONE).collect()).await;
    flush(&addr).await;
    Shard { dir, addr, faults }
}
