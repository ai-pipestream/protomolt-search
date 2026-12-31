//! Which copies take over from a primary whose log went on under a new
//! identity after a restart.

use crate::pb::{LogEnd, LogPosition, PlacementActionKind};

use super::compacted::{lost_primary, primary_of};

/// A position in log `log_id` at `clock`, which wrote under `earlier` before.
fn at(log_id: &str, clock: u64, earlier: &[(&str, u64)]) -> LogPosition {
    LogPosition {
        wal_generation: 1,
        clock,
        log_id: log_id.into(),
        made_from: None,
        earlier: (earlier.iter())
            .map(|(log_id, end_clock)| LogEnd {
                log_id: (*log_id).into(),
                end_clock: *end_clock,
            })
            .collect(),
        took_in: Vec::new(),
        quiet_since: None,
    }
}

/// The refusal of the promotion in `plan`, if one was refused.
fn refused(plan: &crate::pb::ClusterPlan) -> Option<String> {
    let wanted = PlacementActionKind::PromoteReplica as i32;
    let refused = plan.refused_actions.iter().find(|it| it.kind == wanted);
    refused.map(|it| it.reason.clone())
}

/// `a` reported clock 10 of log "old", restarted, and wrote one record under
/// "new". The copy that read it takes over from the one still at the end of
/// "old", in either place.
#[test]
fn the_copy_past_a_restart_takes_over_from_one_at_its_end() {
    let past = || at("new", 11, &[("old", 10)]);
    let plan = lost_primary(
        at("old", 10, &[]),
        [("c", past()), ("d", at("old", 10, &[]))],
        &[],
    );
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("c"),
        "{:?}",
        refused(&plan)
    );
    let plan = lost_primary(
        at("old", 10, &[]),
        [("c", at("old", 10, &[])), ("d", past())],
        &[],
    );
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("d"),
        "{:?}",
        refused(&plan)
    );
}

/// The old identity ended at clock 10, and `d` has a record of it at 11: one the
/// primary wrote before its crash and lost. `c` lacks it, and `d` lacks what
/// `c` read in "new": neither takes over.
#[test]
fn a_record_of_the_old_identity_past_its_end_is_not_in_the_new_one() {
    let plan = lost_primary(
        at("old", 10, &[]),
        [
            ("c", at("new", 12, &[("old", 10)])),
            ("d", at("old", 11, &[])),
        ],
        &[],
    );
    let why = refused(&plan).expect("a refused promotion");
    assert_eq!(primary_of(&plan).as_deref(), Some("a"), "{why}");
    assert!(why.contains("neither has all"), "{why}");
}

/// A copy in "new" that states no identity before it is not compared with one
/// in "old", unless the primary's last report places "new" after "old".
#[test]
fn the_last_report_of_the_primary_gives_its_log_the_identities_before() {
    let copies = || [("c", at("new", 12, &[])), ("d", at("old", 10, &[]))];
    let plan = lost_primary(at("old", 10, &[]), copies(), &[]);
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("a"),
        "{:?}",
        refused(&plan)
    );
    let plan = lost_primary(at("new", 11, &[("old", 10)]), copies(), &[]);
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("c"),
        "{:?}",
        refused(&plan)
    );
}

/// A position in "compacted", which a compaction made at clock 11 of "new",
/// and "new" names "old" up to clock 10 when `lineage`.
fn compacted(lineage: bool) -> LogPosition {
    let earlier = match lineage {
        true => at("new", 11, &[("old", 10)]).earlier,
        false => Vec::new(),
    };
    LogPosition {
        wal_generation: 1,
        clock: 1,
        log_id: "compacted".into(),
        made_from: Some(crate::pb::LogOrigin {
            wal_generation: 1,
            log_id: "new".into(),
            end_clock: Some(11),
            clock: Some(1),
            earlier,
            quiet_since: None,
        }),
        earlier: Vec::new(),
        took_in: Vec::new(),
        quiet_since: None,
    }
}

/// `a` reported clock 10 of "old", restarted, wrote clock 11 under "new", and
/// compacted that log before its next report. The copy made from the compacted
/// log takes over from the one at the end of "old", in either place.
#[test]
fn the_copy_past_a_restart_and_a_compaction_takes_over() {
    let old = || at("old", 10, &[]);
    let plan = lost_primary(old(), [("c", compacted(true)), ("d", old())], &[]);
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("c"),
        "{:?}",
        refused(&plan)
    );
    let plan = lost_primary(old(), [("c", old()), ("d", compacted(true))], &[]);
    assert_eq!(
        primary_of(&plan).as_deref(),
        Some("d"),
        "{:?}",
        refused(&plan)
    );
}

/// The same, with a note of the compaction that does not name "old": the plane
/// cannot place the compacted copy, and chooses neither.
#[test]
fn a_copy_the_plane_cannot_place_is_chosen_over_by_none() {
    let old = || at("old", 10, &[]);
    for copies in [
        [("c", compacted(false)), ("d", old())],
        [("c", old()), ("d", compacted(false))],
    ] {
        let plan = lost_primary(old(), copies, &[]);
        let why = refused(&plan).expect("a refused promotion");
        assert_eq!(primary_of(&plan).as_deref(), Some("a"), "{why}");
        assert!(why.contains("does not place"), "{why}");
    }
}

/// `c` is at clock 11 of "old", one past the end of "old" that the compacted
/// log of `d` names, though not past the clock the compaction ended at in
/// "new": the record at 11 of "old" is not the one at 11 of "new", so the
/// compaction does not have it, and `d` does not lead over `c`, whichever
/// node reports which.
#[test]
fn a_copy_past_the_end_that_a_compaction_names_is_not_led_over() {
    let old = |clock| at("old", clock, &[]);
    for copies in [
        [("c", old(11)), ("d", compacted(true))],
        [("c", compacted(true)), ("d", old(11))],
    ] {
        let short = if copies[0].1.log_id == "old" {
            "d"
        } else {
            "c"
        };
        let plan = lost_primary(old(10), copies, &[]);
        assert_ne!(
            primary_of(&plan).as_deref(),
            Some(short),
            "{:?}",
            refused(&plan)
        );
    }
}

/// Which two positions the plan relates as of one shard, so that a copy made before
/// the names takes the name of the other (`are_of_one_shard`). A log that went on
/// from a restored copy of an identity is not related to a copy past the end of it.
#[test]
fn positions_of_one_shard_and_of_two() {
    let of = |log: &str, generation, clock, earlier: &[(&str, u64)], took_in: &[(&str, u64)]| {
        let ends = |it: &[(&str, u64)]| {
            let end = |(log_id, end_clock): &(&str, u64)| LogEnd {
                log_id: (*log_id).into(),
                end_clock: *end_clock,
            };
            it.iter().map(end).collect::<Vec<_>>()
        };
        LogPosition {
            wal_generation: generation,
            clock,
            log_id: log.into(),
            made_from: None,
            earlier: ends(earlier),
            took_in: ends(took_in),
            quiet_since: None,
        }
    };
    let cases = [
        (
            "past a restart",
            of("x2", 0, 21, &[("x", 20)], &[]),
            of("x", 0, 20, &[], &[]),
            true,
        ),
        (
            "before a restart",
            of("x", 0, 20, &[], &[]),
            of("x2", 0, 21, &[("x", 20)], &[]),
            true,
        ),
        (
            "before two compactions",
            of("x", 0, 20, &[], &[]),
            of("z", 2, 29, &[], &[("x", 20), ("y", 25)]),
            true,
        ),
        (
            "before a takeover",
            of("x", 0, 20, &[], &[]),
            of("c", 0, 3, &[], &[("x", 20)]),
            true,
        ),
        (
            "past a restore",
            of("x", 0, 15, &[], &[]),
            of("x3", 0, 11, &[("x", 10)], &[]),
            false,
        ),
        (
            "two from one restore",
            of("x2", 0, 25, &[("x", 20)], &[]),
            of("x3", 0, 11, &[("x", 10)], &[]),
            false,
        ),
        (
            "another shard",
            of("q", 0, 5, &[], &[]),
            of("z", 2, 29, &[("w", 9)], &[("x", 20)]),
            false,
        ),
    ];
    for (what, one, other, right) in cases {
        let are = crate::control_plane::are_of_one_shard(&one, &other);
        assert_eq!(are, right, "{what}");
        assert_eq!(
            crate::control_plane::are_of_one_shard(&other, &one),
            right,
            "{what}"
        );
    }
}
