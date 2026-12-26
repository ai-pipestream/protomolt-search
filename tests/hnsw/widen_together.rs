//! Shards that widen their graph walks together, on real nodes: each way a
//! paused walk's wait can end, what writes do to it meanwhile, how much a
//! node keeps, and whole queries, also through relays.

use super::seeded_cap::{append_identified, identified_coordinator};
use super::seeded_changes::dir::{tempdir, TestDir};
use super::seeded_changes::{configure_as, delete, relay};
use super::*;
use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::stream_search_request::Payload as Told;
use pipestream_search::pb::stream_search_response::Payload as Said;
use pipestream_search::pb::{
    CompactShardRequest, QueryStatus, SearchRequest, SearchResponse, StopStreamSearch,
    StreamEndReason, StreamSearchResponse, StreamSearchSummary, StreamWidenBar, StreamWidenOffer,
};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tonic::Streaming;

pub(super) const ROWS: usize = 3_000;
const K: u32 = 50;
/// The beam of [`K`] rows of [`ROWS`].
const BEAM: u32 = K + 21;
/// Rows deleted before any request, so that a compaction numbers the rest
/// anew.
pub(super) const GONE: usize = 5;

/// `count` rows on one side of the space, or on the other. A query from the
/// other side has its best rows far from each other: its walk widens.
pub(super) fn on_side(count: usize, side: f32, seed: u64) -> Vec<f32> {
    let mut rows = unit_vectors(count, DIM, seed);
    for row in rows.as_chunks_mut::<DIM>().0 {
        row[0] = side * 1.6;
        let norm = row.iter().map(|x| x * x).sum::<f32>().sqrt();
        row.iter_mut().for_each(|x| *x /= norm);
    }
    rows
}

fn far_query(q: u64) -> Vec<f32> {
    on_side(1, -1.0, 0x71DE_F000 + q)
}

pub(super) struct Shard {
    pub(super) dir: TestDir,
    pub(super) addr: String,
    pub(super) faults: Faults,
}

pub(super) fn config(dir: &TestDir, shard: usize) -> NodeConfig {
    NodeConfig {
        slot_offset: (shard * 2 * ROWS) as u64,
        ..super::seeded_changes::config(dir)
    }
}

/// A shard on disk, its rows sealed in one segment with a graph, that lets
/// paused walks hold `most` bytes.
pub(super) async fn shard(tag: &str, shard: usize, most: Option<usize>) -> Shard {
    let dir = tempdir(&format!("widen_{tag}_{shard}"));
    let mut node = NodeServiceImpl::open(config(&dir, shard), None).unwrap();
    if let Some(most) = most {
        node = node.with_paused_walk_bytes(most);
    }
    let faults = Faults::default();
    let (addr, _) = serve_faulty(node, faults.clone()).await;
    configure_as(&addr, &fixtures::fixed_graph_index()).await;
    let first = shard * 2 * ROWS;
    let ids: Vec<usize> = (first..first + ROWS).collect();
    let rows = on_side(ROWS, 1.0, 0x71DE_0000 + shard as u64);
    append_identified(&addr, &ids, 1, rows).await;
    delete(&addr, (first..first + GONE).collect()).await;
    flush(&addr).await;
    Shard { dir, addr, faults }
}

pub(super) async fn flush(addr: &str) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
}

/// One `StreamSearch` a test speaks both sides of.
struct Talk {
    tell: Option<mpsc::Sender<StreamSearchRequest>>,
    answers: Streaming<StreamSearchResponse>,
    /// Every row sent so far, and its score's bits; none comes twice.
    rows: BTreeMap<u64, u32>,
}

fn start(q: u64, offer: Option<StreamWidenOffer>) -> StartStreamSearch {
    StartStreamSearch {
        request_id: format!("widen-{q}"),
        vector: far_query(q),
        vector_field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        candidate_depth: Some(K),
        widen_together: offer,
        inline_identities: true,
        ..Default::default()
    }
}

/// What a coordinator asks each shard for an answer of `k` rows that widens
/// together: the best `k` rows of each, and its best `k` scores when the bar
/// lies deeper than the answer.
fn start_for(q: u64, k: u32) -> StartStreamSearch {
    let reported = if k < 100 { k } else { 0 };
    StartStreamSearch {
        candidate_depth: Some(k),
        keep_rows: Some(k),
        widen_together: Some(StreamWidenOffer {
            max_wait_ms: 60_000,
            best_scores: reported,
        }),
        ..start(q, None)
    }
}

fn offer(max_wait_ms: u32) -> Option<StreamWidenOffer> {
    Some(StreamWidenOffer {
        max_wait_ms,
        best_scores: K,
    })
}

impl Talk {
    async fn open(addr: &str, start: StartStreamSearch) -> Self {
        let (tell, told) = mpsc::channel(8);
        let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
        let start = StreamSearchRequest {
            payload: Some(Told::Start(start)),
        };
        tell.send(start).await.unwrap();
        let answers = client.stream_search(ReceiverStream::new(told)).await;
        Self {
            tell: Some(tell),
            answers: answers.unwrap().into_inner(),
            rows: BTreeMap::new(),
        }
    }

    async fn tell(&self, payload: Told) {
        let request = StreamSearchRequest {
            payload: Some(payload),
        };
        self.tell.as_ref().unwrap().send(request).await.unwrap();
    }

    async fn bar(&self, score: Option<f32>) {
        self.tell(Told::WidenBar(StreamWidenBar { score })).await;
    }

    /// Take rows until the shard says something else.
    async fn next(&mut self) -> Result<Said, tonic::Status> {
        loop {
            let answer = self.answers.message().await?.expect("an open stream");
            let batch = match answer.payload.unwrap() {
                Said::Batch(batch) => batch,
                other => return Ok(other),
            };
            assert_eq!(batch.identities.len() * 12, batch.hits.len());
            for (row, identity) in batch.hits.as_chunks::<12>().0.iter().zip(&batch.identities) {
                let id = u64::from_le_bytes(row[..8].try_into().unwrap());
                let score = u32::from_le_bytes(row[8..].try_into().unwrap());
                assert!(self.rows.insert(id, score).is_none(), "row {id} twice");
                let key = format!("doc-{id:06}").into_bytes();
                assert_eq!(identity.document_key, key);
            }
        }
    }

    async fn paused(&mut self) -> StreamSearchSummary {
        match self.next().await.unwrap() {
            Said::Unsettled(paused) => paused.scan.unwrap(),
            other => panic!("not paused: {other:?}"),
        }
    }

    async fn summary(&mut self) -> StreamSearchSummary {
        match self.next().await.unwrap() {
            Said::Summary(summary) => summary,
            other => panic!("not done: {other:?}"),
        }
    }
}

/// What a shard that decides alone answers.
async fn alone(addr: &str, q: u64) -> (BTreeMap<u64, u32>, StreamSearchSummary) {
    let mut talk = Talk::open(addr, start(q, None)).await;
    let summary = talk.summary().await;
    assert_eq!(summary.widening, None);
    assert!(summary.best_scores.is_empty());
    (talk.rows, summary)
}

/// The first query from `from` on whose walk widens on `addr`.
async fn widening_query(addr: &str, from: u64) -> u64 {
    for q in from..from + 20 {
        if alone(addr, q).await.1.beam_doublings > 0 {
            return q;
        }
    }
    panic!("no walk widens");
}

/// The counters that say what a scan did, without its timings.
fn work(summary: &StreamSearchSummary) -> (i32, u64, u64, u32, u32) {
    let s = summary;
    let beam = (s.beam_doublings, s.widest_beam);
    (s.status, s.emitted, s.blocks_scanned, beam.0, beam.1)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_scan_goes_on_to_the_answer_of_a_shard_alone() {
    let shard = shard("goes_on", 0, None).await;
    let mut went_on = 0;
    for q in 0..12 {
        let (rows, whole) = alone(&shard.addr, q).await;
        let mut talk = Talk::open(&shard.addr, start(q, offer(60_000))).await;
        if whole.beam_doublings == 0 {
            let summary = talk.summary().await;
            assert_eq!(summary.widening, Some(Default::default()));
            assert_eq!(summary.best_scores.len(), K as usize);
            assert_eq!((&talk.rows, work(&summary)), (&rows, work(&whole)));
            continue;
        }
        let paused = talk.paused().await;
        assert_eq!(paused.widest_beam, BEAM);
        assert_eq!(paused.widening.unwrap().paused, 1);
        assert_eq!(paused.emitted, talk.rows.len() as u64);
        let mut scores: Vec<f32> = talk.rows.values().map(|it| f32::from_bits(*it)).collect();
        scores.sort_unstable_by(|a, b| b.total_cmp(a));
        assert_eq!(paused.best_scores, scores[..K as usize]);
        talk.bar(None).await;
        let summary = talk.summary().await;
        assert_eq!((&talk.rows, work(&summary)), (&rows, work(&whole)));
        assert_eq!(summary.widening.unwrap().went_on, 1);
        assert_eq!(summary.widening.unwrap().skipped(), 0);
        went_on += 1;
    }
    assert!(went_on > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bar_no_late_row_reaches_ends_the_scan_where_it_paused() {
    let shard = shard("bar", 0, None).await;
    let q = widening_query(&shard.addr, 0).await;
    let mut talk = Talk::open(&shard.addr, start(q, offer(60_000))).await;
    let paused = talk.paused().await;
    let before = talk.rows.clone();
    talk.bar(Some(2.0)).await;
    let summary = talk.summary().await;
    assert_eq!((talk.rows, work(&summary)), (before, work(&paused)));
    let widening = summary.widening.unwrap();
    assert_eq!((widening.paused, widening.went_on), (1, 0));
    assert_eq!(widening.skipped(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_that_ends_without_a_bar_leaves_the_first_answer() {
    // A wait with no end of its own would hang here: fail by name instead.
    let ends = async {
        let shard = shard("wait", 0, None).await;
        let q = widening_query(&shard.addr, 0).await;
        // Its time is up, or the caller has nothing more to say.
        for closes in [false, true] {
            let wait = if closes { 60_000 } else { 300 };
            let asked = Instant::now();
            let mut talk = Talk::open(&shard.addr, start(q, offer(wait))).await;
            let paused = talk.paused().await;
            if closes {
                talk.tell = None;
            }
            let summary = talk.summary().await;
            assert_eq!(closes, asked.elapsed() < Duration::from_millis(300));
            assert_eq!(work(&summary), work(&paused));
            assert_eq!(summary.emitted, talk.rows.len() as u64);
            let widening = summary.widening.unwrap();
            assert_eq!((widening.skipped_wait_ended, widening.skipped()), (1, 1));
        }
    };
    tokio::time::timeout(Duration::from_secs(120), ends)
        .await
        .expect("a wait without a bar ends by itself within the time it was given");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_ends_the_wait_uncertified() {
    let shard = shard("stop", 0, None).await;
    let q = widening_query(&shard.addr, 0).await;
    let mut talk = Talk::open(&shard.addr, start(q, offer(60_000))).await;
    talk.paused().await;
    talk.tell(Told::Stop(StopStreamSearch {})).await;
    let summary = talk.summary().await;
    assert_eq!(summary.status, QueryStatus::Warn as i32);
    assert_eq!(summary.end_reason, StreamEndReason::Abandoned as i32);
}

/// Room for one paused walk: while one waits, the next is not kept but
/// widens at once, with the same rows. The room comes back when the wait
/// ends, however it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_walk_past_the_limit_widens_at_once_and_an_ended_wait_makes_room() {
    let probe = shard("probe", 0, None).await;
    let q = widening_query(&probe.addr, 0).await;
    let (rows, whole) = alone(&probe.addr, q).await;
    // Each of its 1,168 rows takes 8 bytes and more: room for one walk.
    let limited = shard("limit", 0, Some(20_000)).await;
    let ask = || Talk::open(&limited.addr, start(q, offer(60_000)));
    for end in 0..4 {
        let mut waiting = ask().await;
        waiting.paused().await;
        let mut second = ask().await;
        let summary = second.summary().await;
        assert_eq!((&second.rows, work(&summary)), (&rows, work(&whole)));
        let widening = summary.widening.unwrap();
        assert_eq!((widening.paused, widening.at_once), (0, 1));
        match end {
            0 => waiting.bar(None).await,
            1 => waiting.bar(Some(2.0)).await,
            2 => waiting.tell(Told::Stop(StopStreamSearch {})).await,
            // The caller is gone.
            _ => {
                drop(waiting);
                let until = Instant::now() + Duration::from_secs(10);
                loop {
                    match ask().await.next().await.unwrap() {
                        Said::Unsettled(_) => break,
                        _ => assert!(Instant::now() < until, "the walk is still kept"),
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                continue;
            }
        }
        waiting.summary().await;
    }
}

/// Writes while a scan is paused: it goes on over the rows it began with,
/// to the answer it would have had without them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_during_the_wait_change_nothing_for_the_scan() {
    let shard = shard("writes", 0, None).await;
    let addr = &shard.addr;
    let mut from = 0;
    for write in ["append", "delete", "flush", "compact"] {
        let q = widening_query(addr, from).await;
        from = q + 1;
        let (rows, whole) = alone(addr, q).await;
        let mut talk = Talk::open(addr, start(q, offer(60_000))).await;
        talk.paused().await;
        let late = rows.keys().find(|id| !talk.rows.contains_key(id));
        let late = *late.expect("a row found past the pause") as usize;
        let done = tokio::time::timeout(Duration::from_secs(30), async {
            match write {
                "append" => append_identified(addr, &[ROWS], 1, far_query(q)).await,
                "delete" => delete(addr, vec![late]).await,
                "flush" => flush(addr).await,
                _ => {
                    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
                    let request = CompactShardRequest::default();
                    let done = client.compact_shard(request).await.unwrap().into_inner();
                    assert!(done.tombstones_reclaimed as usize >= GONE);
                }
            }
        });
        done.await.expect("a paused scan holds up no write");
        talk.bar(None).await;
        let summary = talk.summary().await;
        assert_eq!(
            (&talk.rows, work(&summary)),
            (&rows, work(&whole)),
            "{write}"
        );
        // The next scan sees the write.
        if write == "compact" {
            // Each row is numbered anew, so its identity no longer follows
            // from its id.
            break;
        }
        let (now, _) = alone(addr, q).await;
        match write {
            "append" => assert!(now.contains_key(&(ROWS as u64))),
            "delete" => assert!(!now.contains_key(&(late as u64))),
            _ => {}
        }
    }
    drop(shard.dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offer_a_stream_cannot_serve_is_refused() {
    let shard = shard("refused", 0, None).await;
    let relay = relay(vec![shard.addr.clone()]).await;
    let set: [fn(&mut StartStreamSearch); 6] = [
        |s| s.floor_prune = Some(true),
        |s| s.exact_fp32_scan = true,
        |s| s.identity_limits = Some(Default::default()),
        |s| s.widen_together = offer(0),
        |s| s.candidate_depth = Some(K - 1),
        |s| {
            s.collapse_parents = true;
            s.inline_identities = false;
        },
    ];
    for addr in [&shard.addr, &relay] {
        for (which, set) in set.iter().enumerate() {
            let mut start = start(0, offer(1_000));
            set(&mut start);
            let (tell, told) = mpsc::channel(1);
            let payload = Some(Told::Start(start));
            tell.send(StreamSearchRequest { payload }).await.unwrap();
            let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
            let refused = match client.stream_search(ReceiverStream::new(told)).await {
                Ok(answers) => answers.into_inner().message().await.unwrap_err(),
                Err(refused) => refused,
            };
            assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{which}");
        }
    }
}

pub(super) fn ask(q: u64, k: u32) -> SearchRequest {
    SearchRequest {
        request_id: format!("whole-{q}"),
        vector: far_query(q),
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k,
        ..Default::default()
    }
}

pub(super) async fn search(
    coordinator: &CoordinatorServiceImpl,
    ask: SearchRequest,
) -> SearchResponse {
    let answer = coordinator.search(Request::new(ask)).await;
    answer.unwrap().into_inner()
}

pub(super) fn rows_of(answer: &SearchResponse) -> Vec<(u64, u32)> {
    let hits = answer.hits.iter();
    hits.map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect()
}

/// The same answer whichever shard finishes last, and through relays; and
/// the shards widen less often than each alone would.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_has_one_answer_whichever_shard_is_last_and_through_relays() {
    let mut shards = Vec::new();
    for at in 0..3 {
        shards.push(shard("fleet", at, None).await);
    }
    let addrs: Vec<String> = shards.iter().map(|it| it.addr.clone()).collect();
    let relays = vec![relay(addrs[..2].to_vec()).await, addrs[2].clone()];
    let nested = vec![relay(relays.clone()).await];
    let direct = identified_coordinator(addrs.clone()).with_stream_search(true);
    let relayed = identified_coordinator(relays).with_stream_search(true);
    let nested = identified_coordinator(nested).with_stream_search(true);
    let (mut paused, mut widened, mut alone_widened) = (0, 0, 0);
    for (q, k) in (0..8).flat_map(|q| [(q, 1), (q, 10), (q, K), (q, 120)]) {
        let want = search(&direct, ask(q, k)).await;
        assert_eq!(want.hits.len(), k as usize);
        assert_eq!(want.widenings_skipped, 0);
        for (slow, coordinator) in [(0, &direct), (1, &direct), (2, &direct), (0, &relayed)] {
            shards[slow]
                .faults
                .slow_answer("StreamSearch", Duration::from_millis(20));
            let got = search(coordinator, ask(q, k)).await;
            shards[slow].faults.heal();
            assert_eq!(
                rows_of(&got),
                rows_of(&want),
                "q{q} k{k}, shard {slow} slow"
            );
            assert_eq!(got.beam_doublings, want.beam_doublings, "q{q} k{k}");
            assert_eq!(got.widenings_skipped, 0);
        }
        // A single relay is asked as a single shard, and widens as one.
        let one = search(&nested, ask(q, k)).await;
        assert_eq!(one.hits.len(), k as usize);
        widened += u32::from(want.beam_doublings > 0);
        let unary = identified_coordinator(addrs.clone()).with_stream_search(false);
        let unary = search(&unary, ask(q, k)).await;
        alone_widened += u32::from(unary.beam_doublings > 0);
        assert!(want.beam_doublings <= unary.beam_doublings, "q{q} k{k}");
        let alone = SearchRequest {
            widen_alone: true,
            ..ask(q, k)
        };
        for coordinator in [&direct, &relayed] {
            let got = search(coordinator, alone.clone()).await;
            assert_eq!(rows_of(&got), rows_of(&unary), "q{q} k{k} alone");
            assert_eq!(got.beam_doublings, unary.beam_doublings);
        }
        paused += 1;
    }
    println!("{paused} searches: {alone_widened} widen alone, {widened} together");
    assert!(widened > 0);
}

/// A relay pauses when its children have, with their best scores as its own,
/// and passes the bar on to them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_tells_its_parent_what_its_children_found_and_passes_the_bar_down() {
    let mut shards = Vec::new();
    for at in 0..2 {
        shards.push(shard("relay", at, None).await);
    }
    let addrs: Vec<String> = shards.iter().map(|it| it.addr.clone()).collect();
    let relay = relay(addrs.clone()).await;
    let q = widening_query(&addrs[0], 0).await;
    let start = || start(q, offer(60_000));
    let mut leaves = Vec::new();
    for addr in &addrs {
        let mut talk = Talk::open(addr, start()).await;
        let said = talk.next().await.unwrap();
        let (paused, scan) = match said {
            Said::Unsettled(paused) => (true, paused.scan.unwrap()),
            Said::Summary(summary) => (false, summary),
            other => panic!("{other:?}"),
        };
        if paused {
            talk.bar(None).await;
            talk.summary().await;
        }
        leaves.push((paused, scan, talk.rows));
    }
    let mut best: Vec<f32> = leaves
        .iter()
        .flat_map(|(_, scan, _)| scan.best_scores.clone())
        .collect();
    best.sort_unstable_by(|a, b| b.total_cmp(a));
    let waits = leaves.iter().filter(|(paused, ..)| *paused).count() as u32;

    // It goes on, stops where it is, or is left alone by its parent.
    for end in 0..3 {
        let mut talk = Talk::open(&relay, start()).await;
        let paused = talk.paused().await;
        assert_eq!(paused.best_scores, best[..2 * K as usize]);
        assert_eq!(paused.widening.unwrap().paused, waits);
        assert_eq!(paused.emitted, talk.rows.len() as u64);
        assert!(paused.certified());
        assert_eq!(paused.coverage.unwrap().shards_complete, 2);
        match end {
            0 => talk.bar(None).await,
            1 => talk.bar(Some(2.0)).await,
            _ => talk.tell = None,
        }
        let summary = talk.summary().await;
        assert!(summary.certified());
        assert_eq!(summary.emitted, talk.rows.len() as u64);
        assert_eq!(summary.coverage.unwrap().shards_complete, 2);
        let widening = summary.widening.unwrap();
        assert_eq!(widening.went_on, if end == 0 { waits } else { 0 });
        assert_eq!(widening.skipped(), if end == 2 { waits } else { 0 });
        if end == 0 {
            let whole: BTreeMap<u64, u32> =
                leaves.iter().flat_map(|(.., rows)| rows.clone()).collect();
            assert_eq!(talk.rows, whole);
        }
    }
    drop(shards);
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

/// How far each shard walked when its paused walks went on under `bar`.
async fn walked_under(addrs: &[String], q: u64, k: u32, bar: Bar) -> Vec<(u32, u32, u64)> {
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
    walked
}

#[derive(Clone, Copy)]
enum Bar {
    ByHand,
    Missing,
}

/// A whole search tells its paused shards the bar the rule puts, below 100
/// rows and from 100 on: each shard walks as far as it does when told that
/// bar by hand. A bar left out would have walked further.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_search_tells_its_shards_the_bar_the_rule_puts() {
    let mut shards = Vec::new();
    for at in 0..3 {
        shards.push(shard("bar_rule", at, None).await);
    }
    let addrs: Vec<String> = shards.iter().map(|it| it.addr.clone()).collect();
    let coordinator = identified_coordinator(addrs.clone()).with_stream_search(true);
    let filters = pipestream_search::coordinator::RequestFilters::default();
    let mut cut = [0, 0];
    for (q, k) in (0..8).flat_map(|q| [(q, 10), (q, 120)]) {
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
        let by_hand = walked_under(&addrs, q, k, Bar::ByHand).await;
        assert_eq!(walked, by_hand, "q{q} k{k}");
        let without = walked_under(&addrs, q, k, Bar::Missing).await;
        cut[usize::from(k >= 100)] += usize::from(without != by_hand);
    }
    assert!(
        cut[0] > 0 && cut[1] > 0,
        "the bar never cut a walk short: {cut:?}"
    );
    drop(shards);
}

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
