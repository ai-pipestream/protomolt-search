//! Health targets that answer, but not as the shard they are listed as.

use std::ops::Range;

use crate::pb::{HealthResponse, HealthStatus, ShardHealth};

/// Give every answering target that cannot be the shard it is listed as an
/// `error` that says why, and grade it CRITICAL: a node of another
/// collection than `collection`, a replica whose ids do not start where its
/// primary's do, and shards that hold the same ids. A target named by one
/// rule is left out of the next, since its ids say nothing about the shard.
pub(super) fn name_misplaced(collection: &str, targets: &mut [ShardHealth]) {
    for rule in [other_collection, other_base_than_primary, shared_ids] {
        for (target, error) in rule(collection, targets) {
            targets[target].error = error;
            targets[target].status = HealthStatus::Critical as i32;
        }
    }
}

/// The targets a rule names, by position, each with its error.
type Named = Vec<(usize, String)>;

/// The targets that answered and are not named yet, each with its position
/// and report.
fn answering(
    targets: &[ShardHealth],
) -> impl Iterator<Item = (usize, &ShardHealth, &HealthResponse)> {
    targets
        .iter()
        .enumerate()
        .filter(|(_, target)| target.error.is_empty())
        .filter_map(|(at, target)| Some((at, target, target.health.as_ref()?)))
}

fn other_collection(collection: &str, targets: &[ShardHealth]) -> Named {
    answering(targets)
        .filter(|(_, _, health)| health.collection != collection)
        .map(|(at, _, health)| {
            let error = format!(
                "node serves collection {:?}, but this coordinator is {collection:?}",
                health.collection
            );
            (at, error)
        })
        .collect()
}

fn other_base_than_primary(_: &str, targets: &[ShardHealth]) -> Named {
    let primary_of = |shard: u32| {
        answering(targets).find(|(_, target, _)| target.shard == shard && !target.is_replica)
    };
    answering(targets)
        .filter(|(_, target, _)| target.is_replica)
        .filter_map(|(at, target, health)| {
            let (_, primary, its) = primary_of(target.shard)?;
            (health.slot_offset != its.slot_offset).then(|| {
                let error = format!(
                    "replica's ids start at {}, but those of its primary at {} start at {}; one \
                     of the two is a node of another shard",
                    health.slot_offset, primary.addr, its.slot_offset
                );
                (at, error)
            })
        })
        .collect()
}

fn shared_ids(_: &str, targets: &[ShardHealth]) -> Named {
    let holding: Vec<(usize, &ShardHealth, Range<u64>)> = answering(targets)
        .map(|(at, target, health)| (at, target, held_ids(health)))
        .filter(|(_, _, ids)| !ids.is_empty())
        .collect();
    holding
        .iter()
        .filter_map(|(at, target, ids)| {
            let (_, other, theirs) = holding.iter().find(|(_, other, theirs)| {
                other.shard != target.shard && theirs.start < ids.end && ids.start < theirs.end
            })?;
            let error = format!(
                "holds ids {}..{}, and shard {} at {} holds ids {}..{}; no two shards share an \
                 id, so one of the two has a wrong address or a wrong id range",
                ids.start, ids.end, other.shard, other.addr, theirs.start, theirs.end
            );
            Some((*at, error))
        })
        .collect()
}

/// The ids a node has given out: empty for a node without rows.
fn held_ids(health: &HealthResponse) -> Range<u64> {
    let rows = health
        .num_vectors
        .max(health.bm25_docs)
        .max(health.document_slots);
    health.slot_offset..health.slot_offset.saturating_add(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(shard: u32, is_replica: bool, ids: Range<u64>) -> ShardHealth {
        ShardHealth {
            shard,
            addr: format!("{}{shard}", if is_replica { "r" } else { "p" }),
            is_replica,
            reachable: true,
            health: Some(HealthResponse {
                slot_offset: ids.start,
                document_slots: ids.end - ids.start,
                ..Default::default()
            }),
            status: HealthStatus::Ok as i32,
            ..Default::default()
        }
    }

    /// The addresses named, after checking that exactly those are CRITICAL.
    fn named(mut targets: Vec<ShardHealth>) -> Vec<String> {
        name_misplaced("", &mut targets);
        for target in &targets {
            let critical = target.status == HealthStatus::Critical as i32;
            assert_eq!(critical, !target.error.is_empty(), "{target:?}");
        }
        let named = targets.iter().filter(|t| !t.error.is_empty());
        named.map(|t| t.addr.clone()).collect()
    }

    #[test]
    fn shards_side_by_side_with_their_replicas_are_not_named() {
        let fleet = vec![
            target(0, false, 0..10),
            target(1, false, 10..20),
            target(2, false, 50..60),
            // A replica that has caught up only in part.
            target(0, true, 0..4),
            target(1, true, 10..20),
        ];
        assert!(named(fleet).is_empty());
    }

    /// Nodes that were never given a range all start at 0. A node shares no
    /// id with another before it has rows.
    #[test]
    fn shards_without_rows_are_not_named() {
        let fleet = vec![
            target(0, false, 0..0),
            target(1, false, 0..0),
            target(2, false, 0..10),
            target(3, false, 5..5),
        ];
        assert!(named(fleet).is_empty());
    }

    #[test]
    fn shards_that_share_one_id_are_both_named() {
        let fleet = vec![
            target(0, false, 0..11),
            target(1, false, 10..20),
            target(2, false, 20..30),
        ];
        assert_eq!(named(fleet), ["p0", "p1"]);
    }

    /// The replica is at fault, not the shard whose ids it holds.
    #[test]
    fn a_replica_of_another_shard_is_named_alone() {
        let fleet = vec![
            target(0, false, 0..10),
            target(1, false, 10..20),
            target(1, true, 0..10),
        ];
        assert_eq!(named(fleet), ["r1"]);
    }

    /// With its primary down there is nothing to compare a replica with but
    /// the other shards.
    #[test]
    fn a_replica_of_another_shard_is_named_while_its_primary_is_down() {
        let mut down = target(1, false, 10..20);
        down.health = None;
        down.reachable = false;
        down.error = "connection refused".into();
        down.status = HealthStatus::Critical as i32;
        let fleet = vec![target(0, false, 0..10), down, target(1, true, 0..10)];
        assert_eq!(named(fleet), ["p0", "p1", "r1"]);
    }

    /// The answer of another shard's node does not count as a clean probe of
    /// this one, and an issue that stands does not soften the grade.
    #[test]
    fn a_named_target_stays_critical_and_clears_no_standing_issue() {
        use crate::pb::QueryIssueReason::ShardTimeout;
        let coordinator = crate::coordinator::CoordinatorServiceImpl::new(vec!["p0".into()]);
        coordinator.health.issue("p0", ShardTimeout);
        coordinator.health.query_ok("p0");
        let mut wrong = [target(0, false, 0..10)];
        name_misplaced("b", &mut wrong);
        coordinator.grade_targets(&mut wrong);
        assert_eq!(wrong[0].status, HealthStatus::Critical as i32);
        assert_eq!(wrong[0].standing_issue, ShardTimeout as i32);

        let mut right = [target(0, false, 0..10)];
        coordinator.grade_targets(&mut right);
        assert_eq!(right[0].status, HealthStatus::Ok as i32);
        assert_eq!(right[0].standing_issue, 0);
    }

    /// The ids of a node of another collection say nothing about this one's
    /// shards.
    #[test]
    fn a_node_of_another_collection_is_named_for_that_alone() {
        let mut foreign = target(1, false, 0..10);
        foreign.health.as_mut().unwrap().collection = "b".into();
        let mut fleet = vec![target(0, false, 0..10), foreign];
        name_misplaced("", &mut fleet);
        assert_eq!(fleet[0].error, "");
        assert!(
            fleet[1].error.contains("collection \"b\""),
            "{}",
            fleet[1].error
        );
    }
}
