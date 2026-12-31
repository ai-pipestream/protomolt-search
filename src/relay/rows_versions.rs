//! The children's `rows_version`s, or their `data_version`s, as the one value
//! their relay answers.

use std::collections::BTreeMap;

use turbo_sha256::Sha256;

/// Per child that answered, the version it gave.
#[derive(Default)]
pub(super) struct RowsVersions(BTreeMap<usize, Vec<u8>>);

impl RowsVersions {
    pub(super) fn answer(&mut self, child: usize, version: Vec<u8>) {
        self.0.insert(child, version);
    }

    /// The combined version: equal in two answers only when the same
    /// children gave equal ones to both. Empty, which proves nothing, when
    /// any child was `left_out` or gave none.
    pub(super) fn combined(&self, left_out: &[bool]) -> Vec<u8> {
        if left_out.contains(&true) {
            return Vec::new();
        }
        self.of_those_that_answered()
    }

    /// As [`Self::combined`], whichever children did not answer: two answers
    /// without the same ones can be equal.
    pub(super) fn of_those_that_answered(&self) -> Vec<u8> {
        if self.0.values().any(Vec::is_empty) {
            return Vec::new();
        }
        let mut digest = Sha256::new();
        for (child, version) in &self.0 {
            digest.update(&(*child as u64).to_le_bytes());
            digest.update(&(version.len() as u64).to_le_bytes());
            digest.update(version);
        }
        digest.finish().0.to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(children: &[(usize, &[u8])]) -> RowsVersions {
        let mut versions = RowsVersions::default();
        for (child, version) in children {
            versions.answer(*child, version.to_vec());
        }
        versions
    }

    #[test]
    fn a_combined_version_moves_with_any_child() {
        let all = [false; 3];
        let base = of(&[(0, b"a"), (1, b"b")]).combined(&all);
        assert!(!base.is_empty());
        // Arrival order says nothing.
        assert_eq!(of(&[(1, b"b"), (0, b"a")]).combined(&all), base);
        for other in [
            of(&[(0, b"a"), (1, b"c")]),
            of(&[(0, b"b"), (1, b"a")]),
            of(&[(0, b"a"), (2, b"b")]),
            of(&[(0, b"a")]),
            of(&[(0, b"a"), (1, b"b"), (2, b"c")]),
        ] {
            assert_ne!(other.combined(&all), base);
            assert_ne!(other.of_those_that_answered(), base);
        }
    }

    #[test]
    fn a_child_without_a_version_leaves_the_relay_without_one() {
        assert!(of(&[(0, b"a"), (1, b"")]).combined(&[false; 2]).is_empty());
        let without_one = of(&[(0, b"a")]);
        assert!(without_one.combined(&[false, true]).is_empty());
        assert!(!without_one.of_those_that_answered().is_empty());
    }
}
