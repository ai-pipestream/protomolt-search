//! The children's `rows_version`s, or their `data_version`s, as the one value
//! their relay answers, and the rows their earlier versions held that have
//! gone since.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use prost::Message;
use turbo_sha256::Sha256;

use crate::coordinator::RowsSince;
use crate::pb::{relay_rows_version::Child, RelayRowsVersion, RowsRetired};

/// The version each child gave to the answer whose `rows_version` was
/// `since`. A value this relay cannot read names no child, and the answer
/// then accounts for nothing.
pub(super) fn by_child(since: &[u8]) -> RowsSince {
    let versions = RelayRowsVersion::decode(since).unwrap_or_default();
    let children = versions.children.into_iter();
    Arc::new(
        children
            .map(|child| (child.child, child.rows_version))
            .collect(),
    )
}

/// What each child that answered said of its rows.
pub(super) struct RowsVersions {
    /// How many children the relay has.
    children: u32,
    /// The answer the start asked to account for, when it named one.
    since: Option<RelayRowsVersion>,
    answered: BTreeMap<u32, (Vec<u8>, Option<RowsRetired>)>,
}

impl RowsVersions {
    /// Before any of `children` answered a start that named `since`.
    pub(super) fn new(children: usize, since: &[u8]) -> Self {
        let since = (!since.is_empty()).then(|| RelayRowsVersion::decode(since).ok());
        Self {
            children: children as u32,
            since: since.flatten(),
            answered: BTreeMap::new(),
        }
    }

    pub(super) fn answer(&mut self, child: usize, version: Vec<u8>, retired: Option<RowsRetired>) {
        self.answered.insert(child as u32, (version, retired));
    }

    /// The relay's own `rows_version`, without the children `left_out`.
    /// Empty when a child that answered gave none.
    pub(super) fn version(&self, left_out: &[bool]) -> Vec<u8> {
        let mut children = Vec::new();
        for (child, (version, _)) in self.kept(left_out) {
            if version.is_empty() {
                return Vec::new();
            }
            children.push(Child {
                child: *child,
                rows_version: version.clone(),
            });
        }
        let children_total = self.children;
        RelayRowsVersion {
            children_total,
            children,
        }
        .encode_to_vec()
    }

    /// The relay's own `rows_retired`: every child's, when the children that
    /// answer now are the ones that answered then and each accounts for its
    /// rows.
    pub(super) fn retired(&self, left_out: &[bool]) -> Option<RowsRetired> {
        let since = self.since.as_ref()?;
        let then: BTreeSet<u32> = since.children.iter().map(|child| child.child).collect();
        let now: BTreeSet<u32> = self.kept(left_out).map(|(child, _)| *child).collect();
        if since.children_total != self.children || then != now {
            return None;
        }
        let mut vector_ids = Vec::new();
        for (_, (_, retired)) in self.kept(left_out) {
            vector_ids.extend_from_slice(&retired.as_ref()?.vector_ids);
        }
        Some(RowsRetired { vector_ids })
    }

    fn kept<'a>(
        &'a self,
        left_out: &'a [bool],
    ) -> impl Iterator<Item = (&'a u32, &'a (Vec<u8>, Option<RowsRetired>))> {
        let answered = self.answered.iter();
        answered.filter(|(child, _)| !left_out[**child as usize])
    }
}

/// Per child that answered, the `data_version` it gave.
#[derive(Default)]
pub(super) struct DataVersions(BTreeMap<usize, Vec<u8>>);

impl DataVersions {
    pub(super) fn answer(&mut self, child: usize, version: Vec<u8>) {
        self.0.insert(child, version);
    }

    /// The combined version of the children that answered: equal in two
    /// answers only when the same children gave equal ones to both. A child
    /// that did not answer is not in it, and one that gave none leaves it
    /// empty, which proves nothing.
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

    const ALL: [bool; 3] = [false; 3];

    fn gone(vector_ids: &[u64]) -> Option<RowsRetired> {
        Some(RowsRetired {
            vector_ids: vector_ids.to_vec(),
        })
    }

    fn of(since: &[u8], children: &[(usize, &[u8], Option<RowsRetired>)]) -> RowsVersions {
        let mut versions = RowsVersions::new(3, since);
        for (child, version, retired) in children {
            versions.answer(*child, version.to_vec(), retired.clone());
        }
        versions
    }

    fn version(children: &[(usize, &[u8])]) -> Vec<u8> {
        let children: Vec<_> = children.iter().map(|(c, v)| (*c, *v, None)).collect();
        of(b"", &children).version(&ALL)
    }

    #[test]
    fn a_version_moves_with_any_child_and_gives_each_its_own_back() {
        let base = version(&[(0, b"a"), (1, b"b")]);
        // Arrival order says nothing.
        assert_eq!(version(&[(1, b"b"), (0, b"a")]), base);
        for other in [
            version(&[(0, b"a"), (1, b"c")]),
            version(&[(0, b"b"), (1, b"a")]),
            version(&[(0, b"a"), (2, b"b")]),
            version(&[(0, b"a")]),
            version(&[(0, b"a"), (1, b"b"), (2, b"c")]),
        ] {
            assert_ne!(other, base);
        }
        let given: Vec<_> = by_child(&base)
            .iter()
            .map(|(c, v)| (*c, v.clone()))
            .collect();
        assert_eq!(given, [(0, b"a".to_vec()), (1, b"b".to_vec())]);
        assert!(by_child(b"").is_empty());
        assert!(by_child(b"\xff\xff").is_empty(), "not a relay's version");
    }

    #[test]
    fn a_child_without_a_version_leaves_the_relay_without_one() {
        assert!(version(&[(0, b"a"), (1, b"")]).is_empty());
        // One left out is not part of what the relay answers.
        let versions = of(b"", &[(0, b"a", None), (1, b"", None)]);
        assert_eq!(
            versions.version(&[false, true, false]),
            version(&[(0, b"a")])
        );
        assert!(!version(&[]).is_empty(), "no child had to be asked");
    }

    #[test]
    fn rows_are_accounted_for_only_by_the_same_children() {
        let since = version(&[(0, b"a"), (1, b"b")]);
        let both = of(&since, &[(0, b"a", gone(&[])), (1, b"c", gone(&[7, 9]))]);
        assert_eq!(both.retired(&ALL), gone(&[7, 9]));
        assert_eq!(both.retired(&[false, true, false]), None, "one was lost");
        let one = of(&since, &[(0, b"a", gone(&[]))]);
        assert_eq!(one.retired(&ALL), None);
        let more = [
            (0, &b"a"[..], gone(&[])),
            (1, b"b", gone(&[])),
            (2, b"c", gone(&[])),
        ];
        assert_eq!(of(&since, &more).retired(&ALL), None, "one came back");
        let silent = of(&since, &[(0, b"a", gone(&[])), (1, b"c", None)]);
        assert_eq!(silent.retired(&ALL), None);
        for not_asked in [&b""[..], b"\xff\xff"] {
            let versions = of(not_asked, &[(0, b"a", gone(&[]))]);
            assert_eq!(versions.retired(&ALL), None);
        }
        let none = of(&version(&[]), &[]);
        assert_eq!(none.retired(&ALL), gone(&[]));
    }

    /// Children are known by their place. After one came or went, a place can
    /// be another child's, also when as many answer as before.
    #[test]
    fn a_relay_with_other_children_accounts_for_no_rows() {
        let since = version(&[(0, b"a"), (1, b"b")]);
        for children in [2, 4] {
            let mut versions = RowsVersions::new(children, &since);
            versions.answer(0, b"a".to_vec(), gone(&[]));
            versions.answer(1, b"b".to_vec(), gone(&[]));
            assert_eq!(versions.retired(&[false; 4]), None, "{children} children");
        }
    }
}

#[cfg(test)]
mod data_version_tests {
    use super::*;

    fn of(children: &[(usize, &[u8])]) -> DataVersions {
        let mut versions = DataVersions::default();
        for (child, version) in children {
            versions.answer(*child, version.to_vec());
        }
        versions
    }

    #[test]
    fn a_combined_version_moves_with_any_child() {
        let base = of(&[(0, b"a"), (1, b"b")]).of_those_that_answered();
        assert!(!base.is_empty());
        // Arrival order says nothing.
        assert_eq!(of(&[(1, b"b"), (0, b"a")]).of_those_that_answered(), base);
        for other in [
            of(&[(0, b"a"), (1, b"c")]),
            of(&[(0, b"b"), (1, b"a")]),
            of(&[(0, b"a"), (2, b"b")]),
            of(&[(0, b"a")]),
            of(&[(0, b"a"), (1, b"b"), (2, b"c")]),
        ] {
            assert_ne!(other.of_those_that_answered(), base);
        }
    }

    #[test]
    fn a_child_without_a_version_leaves_the_relay_without_one() {
        assert!(of(&[(0, b"a"), (1, b"")])
            .of_those_that_answered()
            .is_empty());
        assert!(!of(&[(0, b"a")]).of_those_that_answered().is_empty());
    }
}
