//! Which passes of a vector fan-out stand.

use super::*;
use crate::link::{NodeLink, NodeWay};
use crate::pb::ScoredHit;

/// A shard's answer: its rows, and how many of its graph walks ended at
/// the floor and on patience.
fn answered(
    shard: u32,
    scores: &[f32],
    (floor_pruned, patience_stopped): (u32, u32),
) -> (u32, Duration, hedge::ShardAnswered) {
    let hit = |(row, score): (usize, &f32)| ScoredHit {
        vector_id: u64::from(shard) * 100 + row as u64,
        score: *score,
        ..Default::default()
    };
    let done = SearchShardDone {
        status: crate::pb::QueryStatus::Success as i32,
        hits: scores.iter().enumerate().map(hit).collect(),
        stats: Some(ShardScanStats {
            floor_pruned,
            patience_stopped,
            ..Default::default()
        }),
        ..Default::default()
    };
    let answer = hedge::ShardAnswered {
        done,
        by_replica: false,
        other_error: None,
    };
    (shard, Duration::ZERO, answer)
}

#[test]
fn a_pass_stands_when_the_rows_it_keeps_all_outrank_the_lost_shards_floor() {
    let pass = [
        answered(0, &[0.9, 0.5], (0, 0)),
        answered(1, &[0.8, 0.3], (0, 0)),
    ];
    let never_raised = f32::NEG_INFINITY;
    assert!(stands_without_the_lost(&pass, never_raised, Some(5)));
    assert!(stands_without_the_lost(&pass, never_raised, None));
    assert!(stands_without_the_lost(&pass, 0.7, Some(2)), "0.9, 0.8");
    assert!(
        !stands_without_the_lost(&pass, 0.8, Some(2)),
        "a row at the floor is not above it"
    );
    assert!(
        !stands_without_the_lost(&pass, 0.2, Some(5)),
        "fewer rows than the caller keeps"
    );
    assert!(
        !stands_without_the_lost(&pass, 0.2, None),
        "the caller keeps groups"
    );
}

#[test]
fn a_pass_in_which_a_graph_walk_ended_at_the_floor_or_on_patience_does_not_stand() {
    for walks in [(1, 0), (0, 1)] {
        let pass = [
            answered(0, &[0.9, 0.5], (0, 0)),
            answered(1, &[0.8, 0.3], walks),
        ];
        assert!(!stands_without_the_lost(&pass, 0.7, Some(2)), "{walks:?}");
        assert!(stands_without_the_lost(&pass, f32::NEG_INFINITY, Some(2)));
    }
}

/// A pass over `N` shards whose terminal replies are `replies`, with the
/// raises its copies recorded.
fn pass<const N: usize>(replies: Vec<ShardReply>, raised: [Raised; N]) -> ShardDispatch {
    let (done_tx, done_rx) = mpsc::channel(replies.len().max(1));
    let active = replies.len();
    for reply in replies {
        done_tx.try_send(reply).expect("room for every reply");
    }
    ShardDispatch {
        done_rx,
        _workers: tokio::task::JoinSet::new(),
        raised: Arc::new(raised.into()),
        known: CoordinatorServiceImpl::filter_known(&RequestFilters::default(), None),
        colocation: crate::colocation::FleetColocation::new(N, None),
        active,
        hedges: Arc::default(),
        hedge_wins: Arc::default(),
        shard_hits: Vec::new(),
        shard_stats: Vec::new(),
        shard_wall_ms: Vec::new(),
        skipped: Vec::new(),
        under_other_copy: false,
        dropped: DroppedPasses::default(),
        answered_by: AnsweredBy::new(),
        stage: QueryStage::Dense,
        beams: vec![None; N],
    }
}

/// A tagged row takes its place beside the answer only where the request
/// bounded the work that finds one.
#[test]
fn an_opportunistic_row_nobody_asked_for_fails_the_query() {
    let tagged = ScoredHit {
        vector_id: 7,
        score: 0.7,
        opportunistic: true,
        ..Default::default()
    };
    let answers = || {
        let (shard, _, answer) = answered(0, &[0.9, 0.5], (0, 0));
        let mut done = answer.done;
        done.opportunistic_hits = vec![tagged.clone()];
        vec![(shard, 0.0, done)]
    };
    let scan = || pass(Vec::new(), [Raised::default()]);
    let unbounded = RequestFilters::default();
    let refused = best_rows(scan(), answers(), 2, &unbounded).err().unwrap();
    assert_eq!(refused.code(), tonic::Code::Internal);
    let bounded = RequestFilters {
        max_opportunistic_hops: Some(4),
        ..Default::default()
    };
    let answer = best_rows(scan(), answers(), 2, &bounded).unwrap();
    assert_eq!(answer.hits.len(), 2);
    assert_eq!(answer.opportunistic, [tagged]);
}

/// Shard 0 answers 0.9 and 0.5 through its primary. Shard 1's primary
/// raised the floor to `floor` and failed, and its replica answers 0.8 and
/// 0.3. Returns what the pass replies with when the caller keeps two rows,
/// and the shards it leaves to one copy.
async fn replica_answers_under_the_primarys_floor(
    floor: f32,
) -> (Option<Vec<ShardDone>>, AskedAlone) {
    let coordinator = CoordinatorServiceImpl::new(vec!["http://a".into(), "http://b".into()]);
    let (shard, elapsed, mut by_replica) = answered(1, &[0.8, 0.3], (0, 0));
    by_replica.by_replica = true;
    by_replica.other_error = Some(Status::unavailable("away"));
    let (first, _, by_primary) = answered(0, &[0.9, 0.5], (0, 0));
    let raised = [Raised::default(), Raised::default()];
    raised[1].note(Leg::Primary, floor);
    // A floor of the copy that answered is backed by that answer.
    raised[0].note(Leg::Primary, 0.95);
    raised[1].note(Leg::Replica, 0.95);
    let replies = vec![
        (first, elapsed, Ok(by_primary)),
        (shard, elapsed, Ok(by_replica)),
    ];
    let mut alone = AskedAlone::default();
    let mut pass = pass(replies, raised);
    let done = pass.replies(&coordinator, Some(2), &mut alone).await;
    (done.expect("no shard failed"), alone)
}

#[tokio::test]
async fn a_floor_of_the_copy_that_did_not_answer_is_judged_as_a_lost_shards_floor() {
    let (stands, alone) = replica_answers_under_the_primarys_floor(0.7).await;
    let stands = stands.expect("0.9 and 0.8 both outrank 0.7");
    assert_eq!(stands.len(), 2);
    assert!(alone.0.is_empty(), "no shard is asked again");

    let (dropped, alone) = replica_answers_under_the_primarys_floor(0.8).await;
    assert!(dropped.is_none(), "a row at the floor is not above it");
    let shards: Vec<u32> = alone.0.keys().copied().collect();
    assert_eq!(shards, vec![1], "the shard whose other copy raised");
    let (leg, primary_error) = &alone.0[&1];
    assert_eq!(*leg, Leg::Replica, "the copy that answered");
    let primary_error = primary_error.as_ref().expect("the primary's error");
    assert_eq!(primary_error.message(), "away");
}

#[tokio::test]
async fn a_shard_tied_to_one_copy_is_asked_through_that_copy_alone() {
    let node = || Arc::new(crate::node::NodeServiceImpl::new(None, Default::default()));
    let (primary, replica) = (node(), node());
    let links = || {
        let link = |node: &Arc<crate::node::NodeServiceImpl>| NodeLink::local(Arc::clone(node));
        (link(&primary), Some(link(&replica)))
    };
    let is =
        |link: &NodeLink, node| matches!(link.way(), NodeWay::Local(it) if Arc::ptr_eq(it, node));
    let mut alone = AskedAlone::default();
    // Shard 1's primary answered first in a hedge race: its replica was
    // only outrun, and has no error to weigh.
    alone.0.insert(1, (Leg::Primary, None));
    let (first, second) = links();
    let hedge::Copies::Alone(Leg::Primary, asked, None) =
        alone.copies((1, Leg::Primary), first, second)
    else {
        panic!("the primary alone, with no error of its replica");
    };
    assert!(is(&asked, &primary));
    alone
        .0
        .insert(1, (Leg::Replica, Some(Status::data_loss("torn"))));
    let (first, second) = links();
    let hedge::Copies::Alone(Leg::Replica, asked, Some(error)) =
        alone.copies((1, Leg::Primary), first, second)
    else {
        panic!("the replica alone, with its primary's error");
    };
    assert!(is(&asked, &replica));
    assert_eq!(error.code(), tonic::Code::DataLoss);
    let (first, second) = links();
    let copies = alone.copies((0, Leg::Primary), first, second);
    let hedge::Copies::Both(Leg::Primary, asked, Some(beside)) = copies else {
        panic!("a shard tied to no copy is asked through both");
    };
    assert!(is(&asked, &primary) && is(&beside, &replica));
    // The copy that answered an earlier pass goes first, and a shard with
    // one copy has only that one to ask.
    let (first, second) = links();
    let copies = alone.copies((0, Leg::Replica), first, second);
    let hedge::Copies::Both(Leg::Replica, asked, Some(beside)) = copies else {
        panic!("the replica first");
    };
    assert!(is(&asked, &replica) && is(&beside, &primary));
    let copies = alone.copies((0, Leg::Replica), links().0, None);
    assert!(matches!(copies, hedge::Copies::Both(Leg::Primary, _, None)));
}

#[tokio::test]
async fn the_passes_a_fan_out_drops_are_counted_into_the_one_that_stands() {
    let coordinator = CoordinatorServiceImpl::new(vec!["http://a".into(), "http://b".into()]);
    // Shard 1's replica answers 0.8 and 0.3 under a floor of 0.8 its
    // primary raised: two rows are kept, and 0.8 is not above that floor.
    let replies = || {
        let (first, elapsed, by_primary) = answered(0, &[0.9, 0.5], (0, 0));
        let (shard, _, mut by_replica) = answered(1, &[0.8, 0.3], (0, 0));
        by_replica.by_replica = true;
        vec![
            (first, elapsed, Ok(by_primary)),
            (shard, elapsed, Ok(by_replica)),
        ]
    };
    let raised = [Raised::default(), Raised::default()];
    raised[1].note(Leg::Primary, 0.8);
    let mut alone = AskedAlone::default();
    let totals = crate::metrics::dense_passes_dropped_totals();
    let mut dropped = DroppedPasses::default();
    let mut first = pass(replies(), raised);
    first.hedges.fetch_add(1, AtomicOrdering::Relaxed);
    first.hedge_wins.fetch_add(1, AtomicOrdering::Relaxed);
    let replied = first.replies(&coordinator, Some(2), &mut alone).await;
    assert!(replied.expect("no shard failed").is_none(), "dropped");
    dropped.note(&first);

    let unraised = [Raised::default(), Raised::default()];
    let mut standing = pass(replies(), unraised);
    let replied = standing.replies(&coordinator, Some(2), &mut alone).await;
    assert!(replied.expect("no shard failed").is_some(), "stands");
    dropped.carry_into(&mut standing);
    let counted = (standing.dropped.passes, standing.dropped.other_copy);
    assert_eq!(counted, (1, 1));
    let hedges = |counter: &AtomicU64| counter.load(AtomicOrdering::Relaxed);
    assert_eq!(hedges(&standing.hedges), 1, "the dropped pass's hedge");
    assert_eq!(hedges(&standing.hedge_wins), 1, "and its win");
    let (passes, other_copy) = crate::metrics::dense_passes_dropped_totals();
    assert!(passes > totals.0 && other_copy > totals.1, "on the page");
}

/// Shard 0 answers 0.9 and 0.5. Shard 1's replica answers 0.8 and 0.3
/// under `other`, a floor its primary raised. Shard 2 raised the floor to
/// 0.85 and is lost, so the pass, which keeps two rows, is dropped. Whether
/// it counts as dropped under the other copy.
async fn dropped_beside_a_lost_shard(other: f32) -> bool {
    let shards = ["http://a", "http://b", "http://c"].map(String::from);
    let lenient = crate::coordinator::request_policy::RequestAsks {
        allow_partial_results: Some(true),
        ..Default::default()
    };
    let coordinator = CoordinatorServiceImpl::new(shards.to_vec())
        .enter_request(lenient, None)
        .unwrap()
        .expect("a fresh coordinator serves no request yet");
    let (first, elapsed, by_primary) = answered(0, &[0.9, 0.5], (0, 0));
    let (shard, _, mut by_replica) = answered(1, &[0.8, 0.3], (0, 0));
    by_replica.by_replica = true;
    let raised = [Raised::default(), Raised::default(), Raised::default()];
    raised[1].note(Leg::Primary, other);
    raised[2].note(Leg::Primary, 0.85);
    let away = hedge::ShardFailed {
        error: Status::unavailable("away"),
        by_replica: false,
    };
    let replies = vec![
        (first, elapsed, Ok(by_primary)),
        (shard, elapsed, Ok(by_replica)),
        (2, elapsed, Err(away)),
    ];
    let mut alone = AskedAlone::default();
    let mut pass = pass(replies, raised);
    let replied = pass.replies(&coordinator, Some(2), &mut alone).await;
    let replied = replied.expect("a lenient request goes on without shard 2");
    assert!(replied.is_none(), "0.8 is not above 0.85");
    pass.under_other_copy
}

#[tokio::test]
async fn a_pass_counts_as_dropped_under_the_other_copy_only_when_its_floor_alone_drops_it() {
    let lost_only = dropped_beside_a_lost_shard(0.7).await;
    assert!(!lost_only, "0.9 and 0.8 both outrank 0.7");
    let both = dropped_beside_a_lost_shard(0.8).await;
    assert!(both, "0.8 is not above 0.8 either");
}
