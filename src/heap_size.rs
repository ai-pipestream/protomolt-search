//! What values take in the heap, as the allocator hands it out.

/// The bytes an allocation of `bytes` takes from the heap: glibc keeps an
/// 8-byte header and hands out multiples of 16, at least 32. Many small
/// allocations, which postings are made of, take far more than their
/// contents.
pub(crate) fn allocated(bytes: usize) -> u64 {
    match bytes {
        0 => 0,
        _ => (bytes as u64).saturating_add(8 + 15).max(32) & !15,
    }
}

/// The bytes the buffer of a vector with room for `capacity` values takes.
pub(crate) fn buffer<T>(capacity: usize) -> u64 {
    allocated(capacity.saturating_mul(size_of::<T>()))
}

/// The bytes a vector's buffer takes.
pub(crate) fn vec_bytes<T>(values: &Vec<T>) -> u64 {
    buffer::<T>(values.capacity())
}

/// One entry of a `BTreeMap` with `entry` bytes of key and value: nodes hold
/// up to 11 entries and settle at about two thirds of that.
pub(crate) const fn tree_entry(entry: usize) -> u64 {
    (entry as u64) * 3 / 2 + 10
}

/// One entry of a `HashMap` with `entry` bytes of key and value: the table
/// doubles at seven eighths, and keeps the old one while it moves.
pub(crate) const fn hash_entry(entry: usize) -> u64 {
    (entry as u64 + 1) * 3 / 2
}
