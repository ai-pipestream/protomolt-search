//! Which passes of a vector fan-out stand.

use super::*;
use crate::link::NodeLink;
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

/// A pass over two shards whose terminal replies are `replies`, with the
/// raises its copies recorded.
fn pass(replies: Vec<ShardReply>, raised: [Raised; 2]) -> ShardDispatch {
    let (done_tx, done_rx) = mpsc::channel(replies.len());
    let active = replies.len();
    for reply in replies {
        done_tx.try_send(reply).expect("room for every reply");
    }
    ShardDispatch {
        done_rx,
        _workers: tokio::task::JoinSet::new(),
        raised: Arc::new(raised.into()),
        known: CoordinatorServiceImpl::filter_known(&RequestFilters::default(), None),
        colocation: crate::colocation::FleetColocation::new(2, None),
        active,
        hedges: Arc::default(),
        hedge_wins: Arc::default(),
        shard_hits: Vec::new(),
        shard_stats: Vec::new(),
        shard_wall_ms: Vec::new(),
        skipped: Vec::new(),
    }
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
    let is = |link: &NodeLink, node| matches!(link, NodeLink::Local(it) if Arc::ptr_eq(it, node));
    let mut alone = AskedAlone::default();
    // Shard 1's primary answered first in a hedge race: its replica was
    // only outrun, and has no error to weigh.
    alone.0.insert(1, (Leg::Primary, None));
    let (first, second) = links();
    let hedge::Copies::Alone(Leg::Primary, asked, None) = alone.copies(1, first, second) else {
        panic!("the primary alone, with no error of its replica");
    };
    assert!(is(&asked, &primary));
    alone
        .0
        .insert(1, (Leg::Replica, Some(Status::data_loss("torn"))));
    let (first, second) = links();
    let hedge::Copies::Alone(Leg::Replica, asked, Some(error)) = alone.copies(1, first, second)
    else {
        panic!("the replica alone, with its primary's error");
    };
    assert!(is(&asked, &replica));
    assert_eq!(error.code(), tonic::Code::DataLoss);
    let (first, second) = links();
    let hedge::Copies::Both(asked, Some(beside)) = alone.copies(0, first, second) else {
        panic!("a shard tied to no copy is asked through both");
    };
    assert!(is(&asked, &primary) && is(&beside, &replica));
}
