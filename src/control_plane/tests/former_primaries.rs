//! A node that had the primary copy is back with the rows that it had, and another one
//! has taken more since. The old copy doesn't answer for the new one, and doesn't lead
//! again in its place.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::control_plane::state::{replica_key, ActionSpec};
use crate::pb::{ClusterPlan, LogPosition, PlacementAction};
use PlacementActionKind::{CopyReplica, DropReplica, PromoteReplica};
use ShardReplicaRole::{Primary, Replica};

/// The first lease of the first node has ended.
const BACK: u64 = 10_500;
/// The leases of `BACK` have ended, too.
const LATER: u64 = 21_000;

/// `b` has 150 rows of `s0`. The node named by `first` had its primary copy once, and
/// has 100 of them. `c` is free.
struct Cluster {
    dir: std::path::PathBuf,
    plane: DurableControlPlane,
    first: NodeLease,
    b: NodeLease,
    c: NodeLease,
    /// The log that `b` writes.
    log: Option<&'static str>,
    /// The rows of `b`: 100 of them from the first node, and those it took since.
    rows: u64,
}

fn policy() -> ControlPolicy {
    ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    }
}

fn join(plane: &DurableControlPlane, id: &str, now: u64) -> NodeLease {
    register(plane, id, &format!("http://{id}"), id, now)
}

/// A copy at the end of `log`, or one that does not say where it stands.
fn copy_of(role: ShardReplicaRole, rows: u64, log: Option<&str>) -> ShardReplicaState {
    let mut copy = replica_state("s0", role, rows, 1, 0..=u64::MAX);
    let position = copy.log_position.take().unwrap();
    copy.log_position = log.map(|log| LogPosition {
        log_id: log.into(),
        ..position
    });
    copy.slot_limit = Some(1 << 20);
    copy
}

/// `copy` as `b` reports it once it leads in a log of its own: it has taken in
/// `log-a` through clock 100, where it took over.
fn took_in_log_a(mut copy: ShardReplicaState) -> ShardReplicaState {
    if let Some(position) = copy.log_position.as_mut().filter(|it| it.log_id != "log-a") {
        position.took_in = vec![crate::pb::LogEnd {
            log_id: "log-a".into(),
            end_clock: 100,
        }];
    }
    copy
}

fn drain(plane: &DurableControlPlane, node: &NodeLease) {
    let request = DrainNodeRequest {
        collection: String::new(),
        node_id: node.node_id.clone(),
        lease_token: node.lease_token,
    };
    plane.drain(request, BACK).unwrap();
}

/// Where searches go: to the primary, or to the replica when that is slow or gone.
fn route(plan: &ClusterPlan) -> (&str, &str) {
    let [route] = &plan.topology[..] else {
        panic!("{:?}", plan.topology);
    };
    (node_at(&route.addr), node_at(&route.replica))
}

fn node_at(addr: &str) -> &str {
    addr.strip_prefix("http://").unwrap_or(addr)
}

fn primary(plan: &ClusterPlan) -> (&str, u64) {
    let mut copies = plan.replicas.iter();
    let primary = copies.find(|copy| copy.role() == Primary).unwrap();
    (&primary.node_id, primary.rows)
}

fn action(plan: &ClusterPlan, kind: PlacementActionKind) -> PlacementAction {
    let mut actions = plan.actions.iter();
    let action = actions.find(|action| action.kind() == kind);
    action.unwrap_or_else(|| panic!("{plan:?}")).clone()
}

impl Cluster {
    /// The first node says that its copy stands in the log `old`, if that is one.
    fn new(first: &str, log: Option<&'static str>, old: Option<&str>) -> Self {
        Self::with_rows(first, log, old, 150)
    }

    /// `b` has `rows` rows when the first node is back.
    fn with_rows(first: &str, log: Option<&'static str>, old: Option<&str>, rows: u64) -> Self {
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        let count = COUNT.fetch_add(1, Ordering::Relaxed);
        let name = format!("control-former-{}-{count}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let plane = DurableControlPlane::open(dir.join("control.json"), policy()).unwrap();
        let [a, b] = [first, "b"].map(|id| join(&plane, id, 0));
        report_replica(&plane, &a, copy_of(Primary, 100, Some("log-a")), 1);
        report_replica(&plane, &b, copy_of(Replica, 100, Some("log-a")), 1);
        assert_eq!(route(&plane.reconcile(false, 2).unwrap().0), (first, "b"));
        renew(&plane, &b, 9_000);
        let taken_over = plane.reconcile(false, BACK).unwrap().0;
        assert_eq!(primary(&taken_over), ("b", 100));
        report_replica(&plane, &b, took_in_log_a(copy_of(Primary, rows, log)), BACK);
        let first = join(&plane, first, BACK);
        report_replica(&plane, &first, copy_of(Replica, 100, old), BACK);
        let c = join(&plane, "c", BACK);
        Self {
            dir,
            plane,
            first,
            b,
            c,
            log,
            rows,
        }
    }

    fn plan(&self, now: u64) -> ClusterPlan {
        self.plane.reconcile(false, now).unwrap().0
    }

    /// The target of `copy` has made it, with every row of `b`.
    fn copied(&self, copy: &PlacementAction, now: u64) {
        let nodes = [&self.first, &self.b, &self.c];
        let target = nodes.into_iter();
        let mut target = target.filter(|node| node.node_id == copy.target_node_id);
        let made = vec![copy_of(Replica, self.rows, self.log)];
        let target = target.next().unwrap();
        complete(&self.plane, target, copy.action_id, made, now).unwrap();
    }

    /// `kind` is ordered for the primary's copy, as an older plan can have done.
    fn ordered(
        &self,
        kind: PlacementActionKind,
        target: &str,
        why: &'static str,
    ) -> PlacementAction {
        let mut state = self.plane.lock_state().unwrap();
        let held = state.replicas[&replica_key("s0", "b")].clone();
        let spec = ActionSpec {
            kind,
            peer_shard_id: String::new(),
            peer_source_generation: 0,
            target_node_id: target.into(),
            target_generation: held.generation,
            reason: why,
            child_slot_ranges: Vec::new(),
        };
        DurableControlPlane::push_action(&mut state, &held, spec).unwrap();
        drop(state);
        action(&self.plan(BACK), kind)
    }

    /// `b` is lost. The leases of the others go on.
    fn lose_b(&self) -> ClusterPlan {
        for node in [&self.first, &self.c] {
            renew(&self.plane, node, 20_000);
        }
        self.plan(LATER)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn renew(plane: &DurableControlPlane, node: &NodeLease, now: u64) {
    let request = RenewNodeLeaseRequest {
        node_id: node.node_id.clone(),
        lease_token: node.lease_token,
        lease_ms: 10_000,
        ..Default::default()
    };
    plane.renew(request, now).unwrap();
}

/// Why a copy is made when there are too few.
const MISSING: &str = "replication deficit";
/// Why one is made when the shard moves.
const MOVES: &str = "capacity rebalance";

/// The first node names no place in a log, as it does since it led, or that of its own
/// log. Its name comes before or after those of the others.
const CASES: [(&str, Option<&str>); 4] = [
    ("a", None),
    ("z", None),
    ("a", Some("log-a")),
    ("z", Some("log-a")),
];

/// `c` has a copy of `b`, so it has every row.
#[test]
fn the_copy_that_has_every_row_takes_over() {
    for (first, old) in CASES {
        let it = Cluster::new(first, Some("log-b"), old);
        it.copied(&it.ordered(CopyReplica, "c", MISSING), BACK);
        assert_eq!(route(&it.plan(BACK)), ("b", "c"), "{first}, {old:?}");
        let plan = it.lose_b();
        assert_eq!(primary(&plan), ("c", 150), "{first}, {old:?}");
        assert_eq!(route(&plan), ("c", ""), "{first}, {old:?}");
    }
}

/// Only the old copy is left, or nobody says how far the copies are. The plane chooses
/// none, and says so.
#[test]
fn the_old_copy_does_not_lead_again_by_itself() {
    let logs = CASES.map(|(first, old)| (first, old, Some("log-b"), false));
    let unknown = [("a", None, None, true), ("z", None, None, true)];
    for (first, old, log, has_c) in logs.into_iter().chain(unknown) {
        let it = Cluster::new(first, log, old);
        if has_c {
            it.copied(&it.ordered(CopyReplica, "c", MISSING), BACK);
        }
        let plan = it.lose_b();
        assert_eq!(primary(&plan), ("b", 150), "{first}, {old:?}, {log:?}");
        let mut refused = plan.refused_actions.iter();
        let is_told = refused.any(|it| it.shard_id == "s0" && it.kind() == PromoteReplica);
        assert!(is_told, "{first}, {old:?}: {:?}", plan.refused_actions);
    }
}

/// `b` is to be emptied. It leads until another node has a new copy of it, whichever
/// node that is, and then that one leads with every row.
#[test]
fn a_node_that_is_emptied_hands_every_row_over() {
    for (first, old) in CASES {
        let it = Cluster::new(first, Some("log-b"), old);
        drain(&it.plane, &it.b);
        let plan = it.plan(BACK);
        assert_eq!(primary(&plan), ("b", 150), "{first}, {old:?}");
        assert_eq!(route(&plan), ("b", ""), "{first}, {old:?}");
        let copy = action(&plan, CopyReplica);
        assert_eq!(copy.source_node_id, "b", "{first}, {old:?}");
        assert!(copy.hands_over, "{first}, {old:?}");
        stops_writes(&it.plane, "b", copy.action_id);
        it.copied(&copy, BACK);
        let plan = it.plan(BACK);
        assert_eq!(primary(&plan), (&*copy.target_node_id, 150), "{first}");
        assert_eq!(route(&plan), (&*copy.target_node_id, ""), "{first}");
        assert_eq!(action(&plan, DropReplica).target_node_id, "b", "{first}");
    }
}

/// The plane starts again from its file.
#[test]
fn the_plane_knows_the_old_copy_after_a_restart() {
    let mut it = Cluster::new("a", Some("log-b"), None);
    assert_eq!(route(&it.plan(BACK)), ("b", ""));
    it.plane = DurableControlPlane::in_memory(policy());
    it.plane = DurableControlPlane::open(it.dir.join("control.json"), policy()).unwrap();
    assert_eq!(route(&it.plan(BACK)), ("b", ""));
    let old = copy_of(Replica, 100, None);
    report_replica(&it.plane, &it.first, old, BACK);
    assert_eq!(route(&it.plan(BACK)), ("b", ""));
}

/// `b` leads with a whole copy on `c`, and another node becomes the primary because the
/// shard moves there, or because a node was told to take over. `c` does not follow that
/// one, so it answers no search in its place.
#[test]
fn every_way_to_a_new_primary_leaves_old_copies_behind() {
    let it = Cluster::new("a", Some("log-b"), None);
    it.copied(&it.ordered(CopyReplica, "c", MISSING), BACK);
    assert_eq!(route(&it.plan(BACK)), ("b", "c"));
    let promotion = it.ordered(PromoteReplica, "a", "by hand");
    complete(&it.plane, &it.first, promotion.action_id, vec![], BACK).unwrap();
    assert_eq!(route(&it.plan(BACK)), ("a", ""));

    // The move goes to a copy that `b` has every record of: no image goes over one
    // that can have records of its own.
    let it = Cluster::new("a", Some("log-b"), Some("log-a"));
    it.copied(&it.ordered(CopyReplica, "c", MISSING), BACK);
    assert_eq!(route(&it.plan(BACK)), ("b", "c"));
    let copy = it.ordered(CopyReplica, "a", MOVES);
    stops_writes(&it.plane, "b", copy.action_id);
    it.copied(&copy, BACK);
    assert_eq!(route(&it.plan(BACK)), ("a", ""));
}

fn copies_planned(plan: &ClusterPlan) -> Vec<PlacementAction> {
    let mut copies = plan.actions.clone();
    copies.retain(|action| action.kind() == CopyReplica);
    copies
}

/// The old copy takes no rows of `b` before it has an image, so it is no copy of `b`:
/// the shard is short of one from the start, and gets one, on the old copy's node or
/// on `c`. Once that one is made, no other is planned.
#[test]
fn a_copy_of_an_earlier_primary_does_not_count_as_one() {
    for (first, old) in CASES {
        let it = Cluster::new(first, Some("log-b"), old);
        let plan = it.plan(BACK);
        let copy = action(&plan, CopyReplica);
        let made = (&*copy.source_node_id, &*copy.reason);
        assert_eq!(made, ("b", MISSING), "{first}, {old:?}");
        // Only a copy that `b` is shown to have every record of takes an image.
        let target = if first == "a" && old.is_some() {
            "a"
        } else {
            "c"
        };
        assert_eq!(copy.target_node_id, target, "{first}, {old:?}");
        assert!(
            plan.refused_actions.is_empty(),
            "{:?}",
            plan.refused_actions
        );
        it.copied(&copy, BACK);
        let plan = it.plan(BACK);
        assert_eq!(route(&plan), ("b", &*copy.target_node_id), "{first}");
        assert!(copies_planned(&plan).is_empty(), "{first}: {plan:?}");
    }
}

/// `b` is lost before the new copy is made, with rows taken since the takeover or with
/// none. The old copy is still asked for by the rules of a takeover: no log tells that
/// it has every row of `b`, so it does not lead, and the plan names it.
#[test]
fn an_old_copy_still_stands_for_a_takeover_while_the_new_one_is_made() {
    for (first, old) in CASES {
        for rows in [100, 150] {
            let it = Cluster::with_rows(first, Some("log-b"), old, rows);
            assert_eq!(copies_planned(&it.plan(BACK)).len(), 1, "{first}, {rows}");
            let plan = it.lose_b();
            assert_eq!(primary(&plan), ("b", rows), "{first}, {old:?}, {rows}");
            let mut refused = plan.refused_actions.iter();
            let refusal = refused.find(|it| it.shard_id == "s0" && it.kind() == PromoteReplica);
            let refusal = refusal.unwrap_or_else(|| panic!("{:?}", plan.refused_actions));
            let named = format!("node {first:?}");
            assert!(refusal.reason.contains(&named), "{}", refusal.reason);
        }
    }
}

/// The old copy is in its node's configuration, so it takes no image: the new copy is
/// made on `c`. With `c` to be emptied, the shard keeps one copy, and the plan says so,
/// with the reason and the way out.
#[test]
fn a_configured_copy_of_an_earlier_primary_is_named_when_no_node_takes_one() {
    for (first, old) in CASES {
        for has_c in [true, false] {
            let it = Cluster::new(first, Some("log-b"), old);
            let mut configured = copy_of(Replica, 100, old);
            configured.configured = true;
            report_replica(&it.plane, &it.first, configured, BACK);
            if !has_c {
                drain(&it.plane, &it.c);
            }
            let plan = it.plan(BACK);
            let targets: Vec<_> = copies_planned(&plan)
                .into_iter()
                .map(|it| it.target_node_id)
                .collect();
            let wanted: &[&str] = if has_c { &["c"] } else { &[] };
            assert_eq!(targets, wanted, "{first}, {old:?}");
            let mut refused = plan.refused_actions.iter();
            let refusal = refused.find(|it| it.kind() == CopyReplica);
            assert_eq!(refusal.is_some(), !has_c, "{:?}", plan.refused_actions);
            let Some(refusal) = refusal else { continue };
            let why = format!("node {first:?} is in its configuration and was made before");
            assert!(refusal.reason.contains(&why), "{}", refusal.reason);
            assert!(
                refusal.reason.contains("another active node"),
                "{}",
                refusal.reason
            );
        }
    }
}

/// The old copy names no place in a log, as one that led does until it has an image, so
/// it can have records that `b` lacks: no image replaces it. The new copy is made on `c`,
/// and without `c` the plan names the old copy and what an operator can do.
#[test]
fn an_old_copy_that_can_have_records_of_its_own_is_not_replaced() {
    for first in ["a", "z"] {
        for has_c in [true, false] {
            let it = Cluster::new(first, Some("log-b"), None);
            if !has_c {
                drain(&it.plane, &it.c);
            }
            let plan = it.plan(BACK);
            let targets: Vec<_> = copies_planned(&plan)
                .into_iter()
                .map(|it| it.target_node_id)
                .collect();
            let wanted: &[&str] = if has_c { &["c"] } else { &[] };
            assert_eq!(targets, wanted, "{first}");
            let mut refused = plan.refused_actions.iter();
            let refusal = refused.find(|it| it.kind() == CopyReplica);
            assert_eq!(refusal.is_some(), !has_c, "{:?}", plan.refused_actions);
            let Some(refusal) = refusal else { continue };
            let why = format!("node {first:?} was made before the primary took over");
            assert!(refusal.reason.contains(&why), "{}", refusal.reason);
            assert!(
                refusal.reason.contains("give-up-copy"),
                "{}",
                refusal.reason
            );
        }
    }
}

/// The node that is to make the new copy is lost before it has made it. That copy no
/// longer fills the place, so another node gets one.
#[test]
fn a_copy_whose_node_is_lost_does_not_hold_the_next_one_off() {
    let it = Cluster::new("z", Some("log-b"), Some("log-a"));
    let copy = action(&it.plan(BACK), CopyReplica);
    assert_eq!(copy.target_node_id, "c");
    for node in [&it.first, &it.b] {
        renew(&it.plane, node, 15_000);
    }
    let plan = it.plan(LATER);
    let targets: Vec<_> = copies_planned(&plan)
        .into_iter()
        .map(|it| it.target_node_id)
        .collect();
    assert!(targets.iter().any(|it| it == "z"), "{targets:?}");
}

/// The old copy's node signs on again and has not reported since: what it stated
/// before says nothing of what it has now, so it takes no image (first review of
/// PR 412, case 1).
#[test]
fn an_old_copy_signed_on_again_before_its_report_is_not_replaced() {
    let it = Cluster::new("a", Some("log-b"), Some("log-a"));
    join(&it.plane, "a", BACK);
    let targets: Vec<_> = copies_planned(&it.plan(BACK))
        .into_iter()
        .map(|it| it.target_node_id)
        .collect();
    assert_eq!(targets, ["c"]);
}

/// The new primary is away for longer than its lease: an old copy that can have
/// records of its own takes no image for it either (first review of PR 412, case 2).
#[test]
fn an_old_copy_is_not_replaced_while_the_new_primary_is_away() {
    for first in ["a", "z"] {
        for has_c in [true, false] {
            let it = Cluster::new(first, Some("log-b"), None);
            if !has_c {
                drain(&it.plane, &it.c);
            }
            let plan = it.lose_b();
            let onto_first = copies_planned(&plan)
                .into_iter()
                .any(|it| it.target_node_id == first);
            assert!(!onto_first, "{first}, {has_c}: {:?}", plan.actions);
        }
    }
}

/// `a` leads in `log-a`, `b` and `c` follow; `a` is lost and `b` takes over, having
/// taken in `log-a` through clock 100. `c` signs on again and reports clock 110 of
/// `log-a`: it followed `a` further than `b` did, so it has records that `b` lacks.
/// `d` is free.
fn c_has_more_than_b(plane: &DurableControlPlane) -> NodeLease {
    let b = c_has_more_than_b_and_no_node_is_free(plane);
    join(plane, "d", BACK + 1);
    b
}

/// [`c_has_more_than_b`] without `d`.
fn c_has_more_than_b_and_no_node_is_free(plane: &DurableControlPlane) -> NodeLease {
    let [a, b, c] = ["a", "b", "c"].map(|id| join(plane, id, 0));
    report_replica(plane, &a, copy_of(Primary, 100, Some("log-a")), 1);
    report_replica(plane, &b, copy_of(Replica, 100, Some("log-a")), 1);
    report_replica(plane, &c, copy_of(Replica, 90, Some("log-a")), 1);
    renew(plane, &b, 9_000);
    assert_eq!(
        primary(&plane.reconcile(false, BACK).unwrap().0),
        ("b", 100)
    );
    let b_leads = took_in_log_a(copy_of(Primary, 150, Some("log-b")));
    report_replica(plane, &b, b_leads, BACK);
    let c = join(plane, "c", BACK);
    report_replica(plane, &c, copy_of(Replica, 110, Some("log-a")), BACK + 1);
    b
}

/// A copy of `b` is made on `d`, never on `c`, whether `b` is emptied or short of a
/// copy, round after round (second review of PR 412: a drain chose `c` every round).
#[test]
fn the_copy_goes_to_a_free_node_before_an_old_copy_with_records_of_its_own() {
    for drains in [true, false] {
        let plane = DurableControlPlane::in_memory(policy());
        let b = c_has_more_than_b(&plane);
        if drains {
            drain(&plane, &b);
        }
        for round in 0..3 {
            let plan = plane.reconcile(false, BACK + 2 + round).unwrap().0;
            let targets: Vec<_> = copies_planned(&plan)
                .into_iter()
                .map(|it| it.target_node_id)
                .collect();
            assert_eq!(targets, ["d"], "{drains}, round {round}");
        }
    }
}

/// `b` is emptied and no other node is free: the drain waits for an operator rather
/// than lay an image over `c`, whose node would turn it down, and the plan names `c`
/// and the way out.
#[test]
fn a_drain_lays_no_image_over_an_old_copy_with_records_of_its_own() {
    let plane = DurableControlPlane::in_memory(policy());
    let b = c_has_more_than_b_and_no_node_is_free(&plane);
    drain(&plane, &b);
    for round in 0..2 {
        let plan = plane.reconcile(false, BACK + 2 + round).unwrap().0;
        assert!(copies_planned(&plan).is_empty(), "round {round}: {plan:?}");
        let mut refused = plan.refused_actions.iter();
        let names_c = refused
            .any(|it| it.reason.contains("node \"c\"") && it.reason.contains("give-up-copy"));
        assert!(names_c, "round {round}: {:?}", plan.refused_actions);
    }
}

/// A copy planned on `c` by an older report of `c` is called off once `c` says that it
/// has records of its own, and `d` takes it (second review of PR 412).
#[test]
fn a_copy_planned_on_an_old_report_is_called_off() {
    let plane = DurableControlPlane::in_memory(policy());
    let [a, b, c] = ["a", "b", "c"].map(|id| join(&plane, id, 0));
    report_replica(&plane, &a, copy_of(Primary, 100, Some("log-a")), 1);
    report_replica(&plane, &b, copy_of(Replica, 100, Some("log-a")), 1);
    report_replica(&plane, &c, copy_of(Replica, 100, Some("log-a")), 1);
    renew(&plane, &b, 9_000);
    renew(&plane, &c, 9_000);
    plane.reconcile(false, BACK).unwrap();
    let b_leads = took_in_log_a(copy_of(Primary, 150, Some("log-b")));
    report_replica(&plane, &b, b_leads, BACK);
    let plan = plane.reconcile(false, BACK).unwrap().0;
    assert_eq!(action(&plan, CopyReplica).target_node_id, "c");
    report_replica(&plane, &c, copy_of(Replica, 110, Some("log-a")), BACK + 1);
    join(&plane, "d", BACK + 1);
    let plan = plane.reconcile(false, BACK + 2).unwrap().0;
    let targets: Vec<_> = copies_planned(&plan)
        .into_iter()
        .map(|it| it.target_node_id)
        .collect();
    assert_eq!(targets, ["d"]);
}

/// `b` hands its copy over and is to remove it, and the only other copy on record is
/// one made before `b` took over: the removal waits, since that copy lacks the rows
/// taken since (second review of PR 412, a random cluster lost 5 rows so).
#[test]
fn a_removal_does_not_count_on_a_copy_of_an_earlier_primary() {
    let it = Cluster::new("a", Some("log-b"), Some("log-a"));
    let mut state = it.plane.lock_state().unwrap();
    let held = state.replicas[&replica_key("s0", "b")].clone();
    let spec = ActionSpec {
        kind: DropReplica,
        peer_shard_id: String::new(),
        peer_source_generation: 0,
        target_node_id: "b".into(),
        target_generation: held.generation,
        reason: "capacity rebalance",
        child_slot_ranges: Vec::new(),
    };
    DurableControlPlane::push_action(&mut state, &held, spec).unwrap();
    let listed = state.actions.last().unwrap().clone();
    assert!(DurableControlPlane::drops_the_last_copy(&state, &listed));
}

/// `b` was restored from an older image and goes on in a log of its own, while `c`
/// stands further on in the log before: neither has all of the other. `c` is no copy of
/// `b`, takes no image, and with no other node the plan names it and the way out.
#[test]
fn a_copy_in_a_log_apart_from_the_primary_is_neither_counted_nor_replaced() {
    for has_d in [true, false] {
        let plane = DurableControlPlane::in_memory(policy());
        let [b, c] = ["b", "c"].map(|id| join(&plane, id, 0));
        report_replica(&plane, &b, copy_of(Primary, 100, Some("log-a")), 1);
        report_replica(&plane, &c, copy_of(Replica, 100, Some("log-a")), 1);
        plane.reconcile(false, 2).unwrap();
        // `log-r` went on from `log-a` at record 100.
        let mut restored = copy_of(Primary, 80, Some("log-r"));
        restored.log_position.as_mut().unwrap().earlier = vec![crate::pb::LogEnd {
            log_id: "log-a".into(),
            end_clock: 100,
        }];
        report_replica(&plane, &b, restored, 3);
        report_replica(&plane, &c, copy_of(Replica, 110, Some("log-a")), 3);
        if has_d {
            join(&plane, "d", 3);
        }
        for round in 0..2 {
            let plan = plane.reconcile(false, 4 + round).unwrap().0;
            let targets: Vec<_> = copies_planned(&plan)
                .into_iter()
                .map(|it| it.target_node_id)
                .collect();
            let wanted: &[&str] = if has_d { &["d"] } else { &[] };
            assert_eq!(targets, wanted, "{has_d}, round {round}");
            let mut refused = plan.refused_actions.iter();
            let refusal = refused.find(|it| it.kind() == CopyReplica);
            assert_eq!(refusal.is_some(), !has_d, "{:?}", plan.refused_actions);
            if let Some(refusal) = refusal {
                assert!(refusal.reason.contains("older image"), "{}", refusal.reason);
                assert!(
                    refusal.reason.contains("give-up-copy"),
                    "{}",
                    refusal.reason
                );
            }
        }
    }
}

/// The copy on `c`, made before `b` took over, comes back at the start of a log that
/// names no record. With no row it has nothing of its own and takes an image; with
/// rows (files of an older version, or a lost state file) it is kept like any old copy
/// that `b` is not shown to have every record of: no image is planned over it, and
/// the plan names it.
#[test]
fn a_copy_at_the_start_of_a_log_is_empty_only_without_rows() {
    for rows in [0, 80] {
        let plane = DurableControlPlane::in_memory(policy());
        c_has_more_than_b_and_no_node_is_free(&plane);
        let c = join(&plane, "c", BACK + 1);
        let mut start = copy_of(Replica, rows, Some("log-new"));
        start.log_position.as_mut().unwrap().clock = 0;
        report_replica(&plane, &c, start, BACK + 1);
        let plan = plane.reconcile(false, BACK + 2).unwrap().0;
        let targets: Vec<_> = copies_planned(&plan)
            .into_iter()
            .map(|it| it.target_node_id)
            .collect();
        let wanted: &[&str] = if rows == 0 { &["c"] } else { &[] };
        assert_eq!(targets, wanted, "{rows} rows: {plan:?}");
        let mut refused = plan.refused_actions.iter();
        let names_c = refused.any(|it| it.reason.contains("node \"c\""));
        assert_eq!(names_c, rows > 0, "{rows} rows: {:?}", plan.refused_actions);
    }
}
