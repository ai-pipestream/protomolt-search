//! A copy that a forced promotion replaced, still in the log whose records the
//! force gave up. Its tip shows all that the next primary has and more, but the
//! more is what the operator gave up: it neither takes over by itself nor holds a
//! takeover back until an image replaces it.

use crate::pb::{ClusterPlan, ForcePromoteReplicaRequest, LogEnd, LogPosition};

use super::promotion::renew;
use super::*;

fn plane() -> DurableControlPlane {
    DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 10_000,
        replication_factor: 2,
        ..Default::default()
    })
}

/// Report `lease`'s copy of s0 with `rows` rows at `clock` of `log`, which took
/// in `log-a` through clock 10 when it is another log.
fn report(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    role: ShardReplicaRole,
    (rows, log, clock): (u64, &str, u64),
    now: u64,
) {
    let mut replica = replica_state("s0", role, rows, 1, 0..=u64::MAX);
    let took_in = (log != "log-a").then(|| LogEnd {
        log_id: "log-a".into(),
        end_clock: 10,
    });
    replica.log_position = Some(LogPosition {
        wal_generation: 1,
        clock,
        log_id: log.into(),
        took_in: took_in.into_iter().collect(),
        ..Default::default()
    });
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: lease.node_id.clone(),
        lease_token: lease.lease_token,
        replica: Some(replica),
        number: next_number(),
    };
    plane.report(request, now).unwrap();
}

fn primary_of(plan: &ClusterPlan) -> &str {
    let mut copies = plan.replicas.iter();
    let primary = copies.find(|it| it.role() == ShardReplicaRole::Primary);
    &primary.unwrap().node_id
}

/// `a` leads and is lost; `c` takes over and takes two rows in a log of its own,
/// and is lost; an operator forces `d`, which gives those rows up. `c` signs on
/// again with them, `e` follows `d`, and `d` is lost.
#[test]
fn a_copy_replaced_by_a_force_neither_takes_over_nor_holds_a_takeover_back() {
    use ShardReplicaRole::{Primary, Replica};
    let plane = plane();
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c, d, e) = (join("a"), join("c"), join("d"), join("e"));
    report(&plane, &a, Primary, (10, "log-a", 10), 100);
    for copy in [&c, &d, &e] {
        report(&plane, copy, Replica, (10, "log-a", 10), 100);
    }
    plane.reconcile(false, 100).unwrap();
    for copy in [&c, &d, &e] {
        renew(&plane, copy, 5_000);
    }
    let (plan, _) = plane.reconcile(false, 10_101).unwrap();
    assert_eq!(primary_of(&plan), "c", "{:?}", plan.refused_actions);
    report(&plane, &c, Primary, (12, "log-c", 2), 10_200);
    renew(&plane, &d, 14_000);
    renew(&plane, &e, 14_000);
    let force = ForcePromoteReplicaRequest {
        collection: String::new(),
        shard_id: "s0".into(),
        node_id: "d".into(),
        accept_record_loss: true,
    };
    // No copy has the rows that `c` took, so none takes over by itself.
    let (plan, _) = plane.reconcile(false, 15_100).unwrap();
    assert_eq!(primary_of(&plan), "c");
    plane.force_promote(force, 15_100).unwrap();
    let c = register(&plane, "c", "http://c", "c", 16_000);
    report(&plane, &c, Replica, (12, "log-c", 2), 16_000);
    report(&plane, &d, Primary, (10, "log-a", 10), 16_000);
    report(&plane, &e, Replica, (10, "log-a", 10), 16_000);
    renew(&plane, &c, 20_000);
    renew(&plane, &e, 20_000);
    let (plan, _) = plane.reconcile(false, 24_001).unwrap();
    assert_eq!(primary_of(&plan), "e", "{:?}", plan.refused_actions);
}
