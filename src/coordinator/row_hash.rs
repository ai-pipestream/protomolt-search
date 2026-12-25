//! Hashing for the rows a collector holds. A deep streamed search looks up
//! tens of thousands of rows while the shards wait for its next floor, and
//! the standard library's keyed hash is most of what that costs. Rows are
//! numbered by the shards, not by a caller, so no key is needed.

use std::hash::{BuildHasherDefault, Hasher};

/// A set of `(shard, vector_id)`.
pub(super) type RowSet = std::collections::HashSet<(u32, u64), BuildHasherDefault<RowHasher>>;

/// Mixes each word in with one wide multiplication, whose halves folded
/// together spread every input bit over the whole hash.
#[derive(Default)]
pub(super) struct RowHasher(u64);

impl Hasher for RowHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.write_u64(u64::from_le_bytes(word));
        }
    }

    fn write_u32(&mut self, word: u32) {
        self.write_u64(u64::from(word));
    }

    fn write_u64(&mut self, word: u64) {
        let mixed = u128::from(self.0 ^ word ^ 0xA076_1D64_78BD_642F) * 0xE703_7ED1_A0B4_28DB;
        self.0 = (mixed as u64) ^ ((mixed >> 64) as u64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::{BuildHasher, Hash};

    /// The table takes a bucket from the low bits of a hash and tells the
    /// rows in it apart by the top seven. Rows are numbered in a row, so
    /// both must spread for neighbouring numbers.
    #[test]
    fn neighbouring_rows_spread_over_buckets_and_tags() {
        let build = BuildHasherDefault::<RowHasher>::default();
        let (mut buckets, mut tags) = (vec![0u32; 1024], vec![0u32; 128]);
        for shard in 0..4u32 {
            for row in 0..16_384u64 {
                let hash = build.hash_one((shard, u64::from(shard) * 100_000 + row));
                buckets[(hash & 1023) as usize] += 1;
                tags[(hash >> 57) as usize] += 1;
            }
        }
        // 64 rows a bucket and 512 a tag, give or take six deviations.
        assert!(buckets.iter().all(|&rows| (16..=112).contains(&rows)));
        assert!(tags.iter().all(|&rows| (376..=648).contains(&rows)));
    }

    #[test]
    fn bytes_hash_whole() {
        let hash = |bytes: &[u8]| {
            let mut hasher = RowHasher::default();
            bytes.hash(&mut hasher);
            hasher.finish()
        };
        assert_ne!(hash(b"123456789"), hash(b"123456780"));
        assert_ne!(hash(b"1"), hash(b"1\0"));
    }
}
