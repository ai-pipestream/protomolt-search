//! A shard's global id range: `slot_offset` up to an exclusive
//! `slot_limit`. Ingest, startup, the control plane and split
//! planning share these checks, so two shards never hand out the same id.

/// The row count a shard reports: the larger of its vector and document
/// tips (aligned shards have one number). `bm25_docs` is no such tip: a
/// document behind a vector without one leaves a row empty, which it does not
/// count.
pub fn rows_of(health: &crate::pb::HealthResponse) -> u64 {
    health.num_vectors.max(health.document_slots)
}

/// `shard` names the shard in the error, as the caller knows it (for
/// example `shard "s3-0"` or `the shard at slot offset 1048576`).
///
/// Fail a shard whose stated limit cannot hold the ids it reports: a
/// limit at or below the offset, or below `offset + rows`.
pub fn check_reported(
    shard: &str,
    slot_offset: u64,
    slot_limit: Option<u64>,
    rows: u64,
) -> Result<(), String> {
    let Some(limit) = slot_limit else {
        return Ok(());
    };
    if limit <= slot_offset {
        return Err(format!(
            "{shard}: slot limit {limit} is not above its slot offset {slot_offset}"
        ));
    }
    let top = slot_offset.saturating_add(rows);
    if top > limit {
        return Err(format!(
            "{shard}: it holds ids {slot_offset}..{top}, past its slot limit {limit}"
        ));
    }
    Ok(())
}

/// Fail an append of `count` ids that starts at local id `first_local`
/// when its last id would reach the shard's limit.
pub fn check_room(
    shard: &str,
    slot_offset: u64,
    slot_limit: Option<u64>,
    first_local: u64,
    count: u64,
) -> Result<(), String> {
    let Some(limit) = slot_limit else {
        return Ok(());
    };
    let first = slot_offset.saturating_add(first_local);
    let end = first.saturating_add(count);
    if end > limit {
        return Err(format!(
            "{shard} is full: appending {count} id(s) from {first} would reach its \
             slot limit {limit}; split the shard to give it room"
        ));
    }
    Ok(())
}

/// One shard's stated range for [`check_disjoint`]: the name the error
/// gives it, its offset, and its limit. Entries with the same name are
/// copies of one shard and share its range.
pub struct StatedRange<'a> {
    pub shard: &'a str,
    pub slot_offset: u64,
    pub slot_limit: Option<u64>,
}

/// Fail two different shards whose ranges overlap: a shard that states a
/// limit owns `slot_offset..slot_limit`, and no other shard may start
/// inside it. A shard without a limit states no end, so only its offset
/// is checked.
pub fn check_disjoint(ranges: &[StatedRange<'_>]) -> Result<(), String> {
    for owner in ranges {
        let Some(limit) = owner.slot_limit else {
            continue;
        };
        if limit <= owner.slot_offset {
            return Err(format!(
                "{}: slot limit {limit} is not above its slot offset {}",
                owner.shard, owner.slot_offset
            ));
        }
        let inside = ranges.iter().find(|other| {
            other.shard != owner.shard
                && other.slot_offset >= owner.slot_offset
                && other.slot_offset < limit
        });
        if let Some(other) = inside {
            return Err(format!(
                "{} starts at id {}, inside the range {}..{limit} of {}; two shards would \
                 hand out the same ids",
                other.shard, other.slot_offset, owner.slot_offset, owner.shard
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_limit_accepts_any_range() {
        assert!(check_reported("shard a", 10, None, u64::MAX).is_ok());
        assert!(check_room("shard a", 10, None, 1 << 40, 1 << 40).is_ok());
    }

    #[test]
    fn a_limit_at_or_below_the_offset_fails() {
        let err = check_reported("shard a", 10, Some(10), 0).unwrap_err();
        assert!(
            err.contains("slot limit 10 is not above its slot offset 10"),
            "{err}"
        );
        assert!(check_reported("shard a", 10, Some(9), 0).is_err());
    }

    #[test]
    fn a_limit_below_the_held_ids_fails() {
        assert!(check_reported("shard a", 10, Some(15), 5).is_ok());
        let err = check_reported("shard a", 10, Some(15), 6).unwrap_err();
        assert!(
            err.contains("holds ids 10..16, past its slot limit 15"),
            "{err}"
        );
    }

    #[test]
    fn an_append_up_to_the_limit_passes_and_one_more_fails() {
        assert!(check_room("shard a", 10, Some(15), 3, 2).is_ok());
        let err = check_room("shard a", 10, Some(15), 3, 3).unwrap_err();
        assert!(
            err.contains("appending 3 id(s) from 13 would reach its slot limit 15"),
            "{err}"
        );
        assert!(check_room("shard a", 10, Some(15), 5, 1).is_err());
    }

    fn range(shard: &str, slot_offset: u64, slot_limit: Option<u64>) -> StatedRange<'_> {
        StatedRange {
            shard,
            slot_offset,
            slot_limit,
        }
    }

    #[test]
    fn stated_ranges_must_not_overlap() {
        let adjacent = [range("a", 0, Some(100)), range("b", 100, Some(200))];
        assert_eq!(check_disjoint(&adjacent), Ok(()));
        let copies = [range("a", 0, Some(100)), range("a", 0, Some(100))];
        assert_eq!(check_disjoint(&copies), Ok(()));
        let unstated = [range("a", 0, None), range("b", 0, None)];
        assert_eq!(check_disjoint(&unstated), Ok(()));

        let inside = [range("b", 50, None), range("a", 0, Some(100))];
        assert_eq!(
            check_disjoint(&inside).unwrap_err(),
            "b starts at id 50, inside the range 0..100 of a; two shards would hand out \
             the same ids"
        );
        let same_start = [range("a", 0, Some(100)), range("b", 0, Some(100))];
        assert!(check_disjoint(&same_start).is_err());
        let inverted = [range("a", 10, Some(10))];
        assert_eq!(
            check_disjoint(&inverted).unwrap_err(),
            "a: slot limit 10 is not above its slot offset 10"
        );
    }
}
