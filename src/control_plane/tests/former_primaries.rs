//! A node that had the primary copy is back with the rows that it had, and another one
//! has taken more since. The old copy doesn't answer for the new one, and doesn't lead
//! again in its place.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::control_plane::state::{replica_key, ActionSpec};
use crate::pb::{ClusterPlan, ForcePromoteReplicaRequest, LogPosition, PlacementAction};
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

    /// `b` says twice more where it stands, surely after what the first node said.
    fn b_speaks(&self) {
        for _ in 0..2 {
            let of_b = took_in_log_a(copy_of(Primary, self.rows, self.log));
            report_replica(&self.plane, &self.b, of_b, BACK);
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

/// The copies say how many rows they have past their place. That never makes up for a
/// record that one lacks: not for those that `c` has from `b`, and not for those that the
/// old copy has and `b` never had. Then nobody takes over.
#[test]
fn rows_past_a_place_do_not_stand_for_records() {
    for first in ["a", "z"] {
        for (old_clock, old_past, past_of_c, best) in [
            (100, 9, 0, "c"),
            (100, 0, 9, "c"),
            (130, 0, 9, "b"),
            (130, 9, 0, "b"),
        ] {
            let it = Cluster::new(first, Some("log-b"), Some("log-a"));
            it.copied(&it.ordered(CopyReplica, "c", MISSING), BACK);
            let mut old = copy_of(Replica, old_clock, Some("log-a"));
            old.rows_past_position = old_past;
            report_replica(&it.plane, &it.first, old, BACK);
            let mut copy = copy_of(Replica, 150, Some("log-b"));
            copy.rows_past_position = past_of_c;
            report_replica(&it.plane, &it.c, copy, BACK);
            let plan = it.lose_b();
            let what = format!("{first} at {old_clock}, {old_past} and {past_of_c} rows past");
            assert_eq!(primary(&plan), (best, 150), "{what}");
        }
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

    let it = Cluster::new("a", Some("log-b"), None);
    it.copied(&it.ordered(CopyReplica, "c", MISSING), BACK);
    assert_eq!(route(&it.plan(BACK)), ("b", "c"));
    // `c` lacks the last rows, so nobody takes over without an operator.
    let more = took_in_log_a(copy_of(Primary, 160, it.log));
    report_replica(&it.plane, &it.b, more, BACK);
    assert_eq!(primary(&it.lose_b()), ("b", 160));
    let by_an_operator = ForcePromoteReplicaRequest {
        shard_id: "s0".into(),
        node_id: "a".into(),
        accept_record_loss: true,
        ..Default::default()
    };
    it.plane.force_promote(by_an_operator, LATER).unwrap();
    assert_eq!(route(&it.plan(LATER)), ("a", ""));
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
        it.b_speaks();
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

mod apart;
mod left_behind;
