//! A copy that takes a shard over and writes no client record reports since
//! which clock of its own log nothing changed (`LogPosition.quiet_since`). At its
//! first report as primary the plane keeps what it held then (`took_over`): the
//! log it followed, up to the end it took in. When that primary is lost in turn, a
//! copy that has the followed log to there has every row, and takes over without
//! a person. Without the proof, or once a record came after it, the shard waits
//! and the refusal names the copies.

use crate::pb::{ClusterPlan, LogEnd, LogOrigin, LogPosition, NodeLease};
use crate::pb::{PlacementActionKind, ShardReplicaRole};

use super::compacted::primary_of;
use super::promotion::renew;
use super::*;

const PRIMARY: ShardReplicaRole = ShardReplicaRole::Primary;
const REPLICA: ShardReplicaRole = ShardReplicaRole::Replica;

fn policy() -> ControlPolicy {
    ControlPolicy {
        lease_ms: 10_000,
        replication_factor: 3,
        ..Default::default()
    }
}

/// A position at `clock` of `log`, which took in `took_in`, quiet since `quiet`.
fn at(log: &str, clock: u64, took_in: &[(&str, u64)], quiet: Option<u64>) -> LogPosition {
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
        quiet_since: quiet,
    }
}

fn state(role: ShardReplicaRole, rows: u64, position: LogPosition) -> ShardReplicaState {
    ShardReplicaState {
        log_position: Some(position),
        ..replica_state("s0", role, rows, 1, 0..=u64::MAX)
    }
}

fn refused(plan: &ClusterPlan) -> Option<String> {
    let wanted = PlacementActionKind::PromoteReplica as i32;
    let refused = plan.refused_actions.iter().find(|it| it.kind == wanted);
    refused.map(|it| it.reason.clone())
}

/// The primary on `a` reported clock 10 of log "x" with 10 rows and was lost; `c`
/// and `d` both reported "x" at `c_was` and `d_was`, and `c` took over.
struct Lost {
    plane: DurableControlPlane,
    c: NodeLease,
    d: NodeLease,
}

fn first_loss(plane: DurableControlPlane, c_was: u64, d_was: u64) -> Lost {
    let a = register(&plane, "a", "http://a", "a", 100);
    report_replica(&plane, &a, state(PRIMARY, 10, at("x", 10, &[], None)), 100);
    let c = register(&plane, "c", "http://c", "c", 100);
    let c_at = at("x", c_was, &[], None);
    report_replica(&plane, &c, state(REPLICA, c_was, c_at), 100);
    let d = register(&plane, "d", "http://d", "d", 100);
    let d_at = at("x", d_was, &[], None);
    report_replica(&plane, &d, state(REPLICA, d_was, d_at), 100);
    renew(&plane, &c, 5_000);
    renew(&plane, &d, 5_000);
    let (plan, _) = plane.reconcile(false, 10_101).unwrap();
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("c"),
        "{:?}",
        refused(&plan)
    );
    Lost { plane, c, d }
}

impl Lost {
    /// `c` reports `position` as primary with 10 rows, `d` stays where it was, and
    /// then `c` is lost.
    fn second_loss(self, reports: &[LogPosition]) -> ClusterPlan {
        let Lost { plane, c, d } = self;
        for position in reports {
            report_replica(&plane, &c, state(PRIMARY, 10, position.clone()), 10_200);
        }
        renew(&plane, &d, 14_000);
        plane.reconcile(false, 20_301).unwrap().0
    }
}

fn in_memory() -> DurableControlPlane {
    DurableControlPlane::in_memory(policy())
}

/// The log of `c` after its takeover: it took "x" in up to 10 at its clock 1 and
/// wrote nothing since.
fn quiet() -> LogPosition {
    at("y", 1, &[("x", 10)], Some(1))
}

#[test]
fn a_copy_in_the_followed_log_takes_over_from_a_primary_that_wrote_nothing() {
    let plan = first_loss(in_memory(), 10, 10).second_loss(&[quiet()]);
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("d"),
        "{:?}",
        refused(&plan)
    );
}

/// A client record after the quiet report ends the proof: `d` lacks it, and the
/// plane waits and names `d`.
#[test]
fn a_client_write_after_the_quiet_report_holds_the_shard_back() {
    let wrote = at("y", 2, &[("x", 10)], None);
    let plan = first_loss(in_memory(), 10, 10).second_loss(&[quiet(), wrote]);
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
    assert!(why.contains(r#"node "d""#), "{why}");
}

/// A node that reports as primary with a quiet log but whose copy the plane never
/// confirmed in "x" before shows nothing of what it held: no proof is kept.
#[test]
fn a_takeover_from_a_copy_the_plane_never_placed_keeps_no_proof() {
    let plane = in_memory();
    let lost = first_loss(plane, 10, 10);
    let Lost { plane, c, d } = lost;
    // `c` comes back under a new lease: its record is of an earlier sign-on.
    let c = register(&plane, &c.node_id, "http://c", "c", 10_150);
    let lost = Lost { plane, c, d };
    let plan = lost.second_loss(&[quiet()]);
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
}

/// The proof goes on through a compaction of the new primary's log made while it
/// was quiet, and `d` takes over.
#[test]
fn the_proof_goes_on_through_a_compaction_made_while_quiet() {
    let compacted = LogPosition {
        made_from: Some(LogOrigin {
            wal_generation: 1,
            log_id: "y".into(),
            end_clock: Some(1),
            clock: Some(0),
            earlier: Vec::new(),
            quiet_since: Some(1),
        }),
        ..at("z", 0, &[("x", 10)], Some(0))
    };
    let plan = first_loss(in_memory(), 10, 10).second_loss(&[quiet(), compacted]);
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("d"),
        "{:?}",
        refused(&plan)
    );
}

/// `d` stands in "x" at 8, behind the end 10 that `c` took in: it lacks rows
/// of the new primary, and the plane waits and names it.
#[test]
fn a_copy_behind_the_end_the_new_primary_took_in_is_named_and_not_chosen() {
    let plan = first_loss(in_memory(), 10, 8).second_loss(&[quiet()]);
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
    assert!(why.contains(r#"node "d""#), "{why}");
}

/// The plane that kept the proof goes away right after, and the one that opens its
/// stored state in its place promotes `d` as the first would have.
#[test]
fn the_proof_survives_a_new_plane_opening_the_stored_state() {
    let root = std::env::temp_dir().join(format!(
        "control-took-over-{}-{}",
        std::process::id(),
        super::super::clock::time_of_day_ms()
    ));
    std::fs::create_dir(&root).unwrap();
    let path = root.join("state.json");
    let plane = DurableControlPlane::open(&path, policy()).unwrap();
    let Lost { plane, c, d } = first_loss(plane, 10, 10);
    report_replica(&plane, &c, state(PRIMARY, 10, quiet()), 10_200);
    drop(plane);
    let plane = DurableControlPlane::open_existing(&path, policy()).unwrap();
    // The new plane gives each node a whole lease from its opening.
    let opened = super::super::clock::time_of_day_ms();
    renew(&plane, &d, opened + 5_000);
    let plan = plane.reconcile(false, opened + 11_000).unwrap().0;
    drop(plane);
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("d"),
        "{:?}",
        refused(&plan)
    );
}

/// The quiet report that `c` sent before its first client write comes again
/// after the report that says the log takes records: the plane goes by the
/// numbers, not by when a report arrives, so it refuses the late one and the
/// shard waits for the row that `d` lacks.
#[test]
fn a_quiet_report_that_comes_again_after_the_write_is_refused() {
    let Lost { plane, c, d } = first_loss(in_memory(), 10, 10);
    let sent = |number: u64, position: LogPosition| {
        let request = ReportShardRequest {
            collection: String::new(),
            node_id: c.node_id.clone(),
            lease_token: c.lease_token,
            number,
            replica: Some(state(PRIMARY, 10, position)),
        };
        plane.report(request, 10_200)
    };
    let number = next_number();
    sent(number, quiet()).unwrap();
    sent(number + 1, at("y", 1, &[("x", 10)], None)).unwrap();
    let late = sent(number, quiet()).unwrap_err();
    assert_eq!(late.code(), tonic::Code::Aborted, "{late}");
    renew(&plane, &d, 14_000);
    let plan = plane.reconcile(false, 20_301).unwrap().0;
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
}

/// A primary that compacts its own log names that log among those it took in,
/// and its new log is quiet there, as after a takeover. It took nothing over:
/// the plane keeps no proof, and the copies go by its last report alone.
#[test]
fn a_primary_that_compacts_its_own_log_keeps_no_proof() {
    let plane = in_memory();
    let a = register(&plane, "a", "http://a", "a", 100);
    report_replica(&plane, &a, state(PRIMARY, 10, at("x", 10, &[], None)), 100);
    let compacted = LogPosition {
        made_from: Some(LogOrigin {
            wal_generation: 1,
            log_id: "x".into(),
            end_clock: Some(10),
            clock: Some(0),
            earlier: Vec::new(),
            quiet_since: None,
        }),
        ..at("x2", 0, &[("x", 10)], Some(0))
    };
    report_replica(&plane, &a, state(PRIMARY, 10, compacted), 200);
    let state = plane.lock_state().unwrap();
    let copy = state
        .replicas
        .values()
        .find(|it| it.node_id == "a")
        .unwrap();
    assert!(copy.took_over.is_none(), "{:?}", copy.took_over);
}

/// A compaction of a log under a name the plane did not hear of: the log after a
/// restart, or a compaction before this one. One whose log before was not quiet is
/// no takeover, whatever the new log says of itself and whatever it names; nor is
/// one whose log before was the primary's own under an earlier name.
#[test]
fn a_compaction_of_a_log_that_was_not_quiet_keeps_no_proof() {
    let cases = [
        ("x after a restart", vec![("x", 10)], None),
        ("x2", vec![], None),
        ("x after a restart", vec![("x", 10)], Some(15)),
    ];
    for (unheard, earlier, was_quiet) in cases {
        let plane = in_memory();
        let a = register(&plane, "a", "http://a", "a", 100);
        report_replica(&plane, &a, state(PRIMARY, 10, at("x", 10, &[], None)), 100);
        let compacted = LogPosition {
            made_from: Some(LogOrigin {
                wal_generation: 1,
                log_id: unheard.into(),
                end_clock: Some(15),
                clock: Some(15),
                earlier: (earlier.iter())
                    .map(|(log_id, end_clock)| crate::pb::LogEnd {
                        log_id: log_id.to_string(),
                        end_clock: *end_clock,
                    })
                    .collect(),
                quiet_since: was_quiet,
            }),
            ..at("x3", 15, &[("x", 15), (unheard, 15)], Some(15))
        };
        report_replica(&plane, &a, state(PRIMARY, 12, compacted), 200);
        let state = plane.lock_state().unwrap();
        let copy = (state.replicas.values())
            .find(|it| it.node_id == "a")
            .unwrap();
        assert!(
            copy.took_over.is_none(),
            "{unheard} {was_quiet:?}: {:?}",
            copy.took_over
        );
    }
}

/// `a` reported "x" at 8, and `c` and `d` stood there; `c` had read on to 10, the
/// records `a` wrote after its last report, and took "x" in up to 10. The proof
/// reaches to that end: `d` at 8 lacks two records of the new primary and is not
/// chosen.
#[test]
fn the_proof_reaches_to_the_end_the_new_primary_took_in() {
    let plane = in_memory();
    let a = register(&plane, "a", "http://a", "a", 100);
    report_replica(&plane, &a, state(PRIMARY, 8, at("x", 8, &[], None)), 100);
    let c = register(&plane, "c", "http://c", "c", 100);
    report_replica(&plane, &c, state(REPLICA, 8, at("x", 8, &[], None)), 100);
    let d = register(&plane, "d", "http://d", "d", 100);
    report_replica(&plane, &d, state(REPLICA, 8, at("x", 8, &[], None)), 100);
    renew(&plane, &c, 5_000);
    renew(&plane, &d, 5_000);
    let (plan, _) = plane.reconcile(false, 10_101).unwrap();
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("c"),
        "{:?}",
        refused(&plan)
    );
    let lost = Lost { plane, c, d };
    let plan = lost.second_loss(&[quiet()]);
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
}

/// After a compaction made while quiet, a write to the new log ends the proof.
#[test]
fn a_write_after_a_compaction_made_while_quiet_ends_the_proof() {
    let from = LogOrigin {
        wal_generation: 1,
        log_id: "y".into(),
        end_clock: Some(1),
        clock: Some(0),
        earlier: Vec::new(),
        quiet_since: Some(1),
    };
    let compacted = LogPosition {
        made_from: Some(from.clone()),
        ..at("z", 0, &[("x", 10)], Some(0))
    };
    let written = LogPosition {
        made_from: Some(from),
        ..at("z", 1, &[("x", 10)], None)
    };
    let plan = first_loss(in_memory(), 10, 10).second_loss(&[quiet(), compacted, written]);
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
}

/// A node of a version before the log rule (a log is not quiet where the copy had
/// records past its noted place): `c` reported a delete past its place as it
/// followed, took over and calls its log quiet. The plane alone keeps no proof.
#[test]
fn a_copy_with_records_past_its_place_keeps_no_proof() {
    let plane = in_memory();
    let a = register(&plane, "a", "http://a", "a", 100);
    report_replica(&plane, &a, state(PRIMARY, 10, at("x", 10, &[], None)), 100);
    let c = register(&plane, "c", "http://c", "c", 100);
    let past = ShardReplicaState {
        parts_past_position: 1,
        ..state(REPLICA, 10, at("x", 10, &[], None))
    };
    report_replica(&plane, &c, past, 100);
    let d = register(&plane, "d", "http://d", "d", 100);
    report_replica(&plane, &d, state(REPLICA, 10, at("x", 10, &[], None)), 100);
    renew(&plane, &c, 5_000);
    renew(&plane, &d, 5_000);
    let (plan, _) = plane.reconcile(false, 10_101).unwrap();
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("c"),
        "{:?}",
        refused(&plan)
    );
    let lost = Lost { plane, c, d };
    let plan = lost.second_loss(&[quiet()]);
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("c"), "{why}");
}

#[path = "took_over_rules.rs"]
mod rules;
