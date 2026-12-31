//! A copy that took over names the log it followed, up to where it stood there
//! (`LogPosition.took_in`). The plane then places a copy still in that log
//! against the new primary's own, and a second loss in a row needs no operator
//! while the copies wait for new images.

use crate::pb::{ClusterPlan, ForcePromoteReplicaRequest, LogEnd, LogPosition};
use crate::pb::{NodeLease, PlacementActionKind, ShardReplicaRole};

use super::compacted::primary_of;
use super::promotion::renew;
use super::*;

/// A position at `clock` of `log`, which took in `took_in`.
fn at(log: &str, clock: u64, took_in: &[(&str, u64)]) -> LogPosition {
    LogPosition {
        wal_generation: 1,
        clock,
        log_id: log.into(),
        made_from: None,
        earlier: Vec::new(),
        took_in: (took_in.iter())
            .map(|(log_id, end_clock)| LogEnd {
                log_id: (*log_id).into(),
                end_clock: *end_clock,
            })
            .collect(),
        quiet_since: None,
    }
}

fn plane() -> DurableControlPlane {
    DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 10_000,
        replication_factor: 3,
        ..Default::default()
    })
}

fn state(role: ShardReplicaRole, rows: u64, position: LogPosition) -> ShardReplicaState {
    ShardReplicaState {
        log_position: Some(position),
        ..replica_state("s0", role, rows, 1, 0..=u64::MAX)
    }
}

const PRIMARY: ShardReplicaRole = ShardReplicaRole::Primary;
const REPLICA: ShardReplicaRole = ShardReplicaRole::Replica;

fn refused(plan: &ClusterPlan) -> Option<String> {
    let wanted = PlacementActionKind::PromoteReplica as i32;
    let refused = plan.refused_actions.iter().find(|it| it.kind == wanted);
    refused.map(|it| it.reason.clone())
}

/// The primary on `a` reported clock 10 of log "x" and was lost; `c`, at the
/// same place, took over, and `d` at `d_was` stayed in "x".
struct FirstLoss {
    plane: DurableControlPlane,
    c: NodeLease,
    d: NodeLease,
}

fn first_loss(c_was: u64, d_was: u64) -> FirstLoss {
    let plane = plane();
    let a = register(&plane, "a", "http://a", "a", 100);
    report_replica(&plane, &a, state(PRIMARY, 10, at("x", 10, &[])), 100);
    let c = register(&plane, "c", "http://c", "c", 100);
    report_replica(&plane, &c, state(REPLICA, c_was, at("x", c_was, &[])), 100);
    let d = register(&plane, "d", "http://d", "d", 100);
    report_replica(&plane, &d, state(REPLICA, d_was, at("x", d_was, &[])), 100);
    renew(&plane, &c, 5_000);
    renew(&plane, &d, 5_000);
    FirstLoss { plane, c, d }
}

impl FirstLoss {
    /// `c` reports its own log "y" at clock 12, which took in "x" up to `took`,
    /// and `b` comes with a new image of it at the same place. `d` states `d_now`
    /// in "x". Then `c` is lost.
    fn second_loss(self, took: u64, d_now: u64) -> ClusterPlan {
        let FirstLoss { plane, c, d } = self;
        let y = || at("y", 12, &[("x", took)]);
        report_replica(&plane, &c, state(PRIMARY, 12, y()), 10_200);
        report_replica(
            &plane,
            &d,
            state(REPLICA, d_now, at("x", d_now, &[])),
            10_200,
        );
        let b = register(&plane, "b", "http://b", "b", 10_200);
        report_replica(&plane, &b, state(REPLICA, 12, at("y", 12, &[])), 10_200);
        renew(&plane, &b, 14_000);
        renew(&plane, &d, 14_000);
        plane.reconcile(false, 20_301).unwrap().0
    }
}

/// The window: one copy has its new image, the other still waits for one, and
/// the new primary is lost. The one with the image takes over, because the
/// new primary's log names "x" up to where the waiting one stands.
#[test]
fn a_second_loss_while_a_copy_waits_for_its_image_promotes_the_one_with_it() {
    let lost = first_loss(10, 10);
    let (plan, _) = lost.plane.reconcile(false, 10_101).unwrap();
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("c"),
        "{:?}",
        refused(&plan)
    );
    let plan = lost.second_loss(10, 10);
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("b"),
        "{:?}",
        refused(&plan)
    );
}

/// Without the name the waiting copy is not placed, and none is promoted: the
/// strict rule, as before the new primary names the log it followed.
#[test]
fn a_new_primary_that_names_no_log_before_leaves_the_waiting_copy_unplaced() {
    let lost = first_loss(10, 10);
    lost.plane.reconcile(false, 10_101).unwrap();
    let FirstLoss { plane, c, d } = lost;
    report_replica(&plane, &c, state(PRIMARY, 12, at("y", 12, &[])), 10_200);
    let b = register(&plane, "b", "http://b", "b", 10_200);
    report_replica(&plane, &b, state(REPLICA, 12, at("y", 12, &[])), 10_200);
    renew(&plane, &b, 14_000);
    renew(&plane, &d, 14_000);
    let plan = plane.reconcile(false, 20_301).unwrap().0;
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
    assert!(why.contains("does not place"), "{why}");
}

/// A copy that states a place in "x" past where the new primary took it in can
/// hold a record the new primary lacks: none is promoted.
#[test]
fn a_copy_past_the_clock_of_the_log_taken_in_is_not_chosen_over() {
    let lost = first_loss(10, 10);
    lost.plane.reconcile(false, 10_101).unwrap();
    let plan = lost.second_loss(10, 11);
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
    assert!(why.contains("does not place"), "{why}");
}

/// An operator forced `c`, which had "x" up to clock 5, over `d` at 8. The log
/// of `c` names "x" up to 5 only, so after a second loss `d` is not placed, and
/// the plane promotes none.
#[test]
fn after_a_forced_promotion_the_log_names_only_what_the_forced_copy_had() {
    let lost = first_loss(5, 8);
    let (plan, _) = lost.plane.reconcile(false, 10_101).unwrap();
    assert!(refused(&plan).is_some(), "no copy has all: {plan:?}");
    let forced = ForcePromoteReplicaRequest {
        collection: String::new(),
        shard_id: "s0".into(),
        node_id: "c".into(),
        accept_record_loss: true,
    };
    lost.plane.force_promote(forced, 10_150).unwrap();
    let plan = lost.second_loss(5, 8);
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
    assert!(why.contains("does not place"), "{why}");
}

/// `c` was promoted and lost before it reported its own log: it took no row of
/// a client before that report (`NodeAgent::lead_reported`), so the plane's
/// record of it, its place in "x", still says what it has. `d` at the same
/// place takes over.
#[test]
fn a_new_primary_lost_before_its_first_report_is_placed_by_its_place_before() {
    let lost = first_loss(10, 10);
    lost.plane.reconcile(false, 10_101).unwrap();
    let FirstLoss { plane, d, .. } = lost;
    renew(&plane, &d, 14_000);
    let plan = plane.reconcile(false, 15_101).unwrap().0;
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("d"),
        "{:?}",
        refused(&plan)
    );
}

/// The primary on `a` compacted twice while `d` was away: its log "z" took in
/// "x" up to 20 and "y" up to 25. `b` stands where `a` last reported, and `d`
/// comes back still in "x" at 20 and reports, then `a` reports and is lost: `b` takes over, since the
/// report places `d` behind it.
#[test]
fn a_copy_from_before_two_compactions_is_placed_behind_the_primary() {
    let plane = plane();
    let [a, b, d] = ["a", "b", "d"].map(|id| register(&plane, id, &format!("http://{id}"), id, 0));
    // The plane keeps of a report's names those that a copy stands in, so `d`
    // reports first, as when its node comes back before the primary's report.
    report_replica(&plane, &d, state(REPLICA, 20, at("x", 20, &[])), 0);
    let z = at("z", 29, &[("x", 20), ("y", 25)]);
    report_replica(&plane, &a, state(PRIMARY, 14, z.clone()), 0);
    report_replica(&plane, &b, state(REPLICA, 14, z), 0);
    renew(&plane, &b, 5_000);
    renew(&plane, &d, 5_000);
    let (plan, _) = plane.reconcile(false, 10_101).unwrap();
    assert_eq!(primary_of(&plan).as_deref(), Some("b"));
    assert_eq!(refused(&plan), None);
}
