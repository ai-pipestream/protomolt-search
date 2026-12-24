//! A shard's global id range: `slot_offset` up to an exclusive
//! `slot_limit`. Ingest, startup, the control plane and split
//! planning share these checks, so two shards never hand out the same id.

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
}
