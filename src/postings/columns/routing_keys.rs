//! The routing key of each row: the bytes a split hashes to choose the shard a
//! row goes to. Rows that follow one another with the same key, as the pieces
//! of one document do, share one copy of it.

use std::io::{self, Write};

use super::super::format::{write_u32, write_u64};
use crate::heap_size::vec_bytes;

/// Bytes of the section before its rows: the two counts.
const HEAD: usize = 8;

/// The routing keys of a store that is still being written.
#[derive(Debug, Default)]
pub(in crate::postings) struct RoutingKeyStore {
    /// Per row the number of its key, counted from 1; 0 for a row without
    /// one. May be shorter than the store: the rows behind have none.
    rows: Vec<u32>,
    /// Per key where it ends in `bytes`.
    ends: Vec<u64>,
    bytes: Vec<u8>,
}

impl RoutingKeyStore {
    pub(in crate::postings) fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    pub(in crate::postings) fn get(&self, row: u32) -> Option<&[u8]> {
        let number = self.rows.get(row as usize)?.checked_sub(1)? as usize;
        Some(self.key(number))
    }

    fn key(&self, number: usize) -> &[u8] {
        let start = number.checked_sub(1).map_or(0, |before| self.ends[before]);
        &self.bytes[start as usize..self.ends[number] as usize]
    }

    /// Record `row`'s key. The document and the vector of a row both bring
    /// it, so the same key again changes nothing; another one is refused.
    pub(in crate::postings) fn set(&mut self, row: u32, key: &[u8]) -> Result<(), String> {
        if key.is_empty() {
            return Err(format!("row {row}: a routing key cannot be empty"));
        }
        match self.get(row) {
            Some(held) if held == key => return Ok(()),
            Some(_) => return Err(format!("row {row} already has another routing key")),
            None => {}
        }
        let shared = self.ends.len().checked_sub(1);
        if shared.is_none_or(|last| self.key(last) != key) {
            self.bytes.extend_from_slice(key);
            self.ends.push(self.bytes.len() as u64);
        }
        let number = u32::try_from(self.ends.len())
            .map_err(|_| "a store has more routing keys than u32 can count".to_string())?;
        let at = row as usize;
        if self.rows.len() <= at {
            self.rows.resize(at + 1, 0);
        }
        self.rows[at] = number;
        Ok(())
    }

    /// The rows the section covers in a store of `n_slots` rows. A store
    /// whose rows have vectors alone has no slots, but its rows have keys.
    fn covered(&self, n_slots: u64) -> u64 {
        n_slots.max(self.rows.len() as u64)
    }

    pub(in crate::postings) fn encoded_len(&self, n_slots: u64) -> u64 {
        HEAD as u64
            + 4 * self.covered(n_slots)
            + 8 * self.ends.len() as u64
            + self.bytes.len() as u64
    }

    /// Write `u32 rows | u32 keys | rows x u32 number | keys x u64 end |
    /// bytes`.
    pub(in crate::postings) fn write(&self, w: &mut impl Write, n_slots: u64) -> io::Result<()> {
        let covered = self.covered(n_slots);
        let count = |n: u64| u32::try_from(n).map_err(|_| invalid("more rows than u32 can count"));
        write_u32(w, count(covered)?)?;
        write_u32(w, count(self.ends.len() as u64)?)?;
        for row in 0..covered as usize {
            write_u32(w, self.rows.get(row).copied().unwrap_or(0))?;
        }
        for &end in &self.ends {
            write_u64(w, end)?;
        }
        w.write_all(&self.bytes)
    }

    /// Read a section back. `section` has passed [`RoutingKeySection::check`].
    pub(in crate::postings) fn read(section: RoutingKeySection<'_>) -> Self {
        let words = section.rows.as_chunks::<4>().0;
        let ends = section.ends.as_chunks::<8>().0;
        Self {
            rows: words.iter().map(|word| u32::from_le_bytes(*word)).collect(),
            ends: ends.iter().map(|end| u64::from_le_bytes(*end)).collect(),
            bytes: section.bytes.to_vec(),
        }
    }

    pub(in crate::postings) fn heap_bytes(&self) -> u64 {
        vec_bytes(&self.rows) + vec_bytes(&self.ends) + vec_bytes(&self.bytes)
    }
}

/// The routing keys of a finished file, read where they lie.
#[derive(Clone, Copy)]
pub(in crate::postings) struct RoutingKeySection<'a> {
    rows: &'a [u8],
    ends: &'a [u8],
    bytes: &'a [u8],
}

impl<'a> RoutingKeySection<'a> {
    /// The parts of `section`; `None` when its counts do not fit its length.
    pub(in crate::postings) fn open(section: &'a [u8]) -> Option<Self> {
        let head = section.get(..HEAD)?;
        let rows = 4 * u64::from(u32_at(&head[..4]));
        let ends = 8 * u64::from(u32_at(&head[4..]));
        let (rows, rest) = section[HEAD..].split_at_checked(usize::try_from(rows).ok()?)?;
        let (ends, bytes) = rest.split_at_checked(usize::try_from(ends).ok()?)?;
        Some(Self { rows, ends, bytes })
    }

    /// How many rows the section covers.
    pub(in crate::postings) fn covered(&self) -> u64 {
        self.rows.len() as u64 / 4
    }

    fn end(&self, number: usize) -> u64 {
        u64_at(&self.ends[8 * number..8 * number + 8])
    }

    pub(in crate::postings) fn get(&self, row: u32) -> Option<&'a [u8]> {
        let at = 4 * row as usize;
        let number = u32_at(self.rows.get(at..at + 4)?).checked_sub(1)? as usize;
        let start = number.checked_sub(1).map_or(0, |before| self.end(before));
        self.bytes.get(start as usize..self.end(number) as usize)
    }

    /// Check a file's section in a store of `n_slots` rows: it covers every
    /// one of them, holds at least one key and none that is empty, its keys
    /// fill its bytes, and each row names a key that is there.
    pub(in crate::postings) fn check(&self, n_slots: u64) -> io::Result<()> {
        if self.covered() < n_slots {
            return Err(invalid("covers fewer rows than the file has"));
        }
        let keys = self.ends.len() / 8;
        if keys == 0 {
            return Err(invalid("has no key"));
        }
        let mut start = 0;
        for number in 0..keys {
            let end = self.end(number);
            if end <= start {
                return Err(invalid(
                    "has an empty key or one that ends before it starts",
                ));
            }
            start = end;
        }
        if start != self.bytes.len() as u64 {
            return Err(invalid("has keys that do not fill its bytes"));
        }
        let words = self.rows.as_chunks::<4>().0;
        if words
            .iter()
            .any(|word| u32::from_le_bytes(*word) as usize > keys)
        {
            return Err(invalid("has a row whose key is not there"));
        }
        Ok(())
    }
}

fn u32_at(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("4 bytes"))
}

fn u64_at(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("8 bytes"))
}

fn invalid(what: &str) -> io::Error {
    let message = format!("the routing-key section {what}");
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(store: &RoutingKeyStore, n_slots: u64) -> Vec<u8> {
        let mut section = Vec::new();
        store.write(&mut section, n_slots).unwrap();
        assert_eq!(section.len() as u64, store.encoded_len(n_slots));
        section
    }

    /// Rows with their own keys, with the key of the row before, with none, and
    /// keys that come out of order read back as they were set, in heap and
    /// from the section; the pieces of one document share one copy.
    #[test]
    fn keys_read_back_row_for_row() {
        let mut store = RoutingKeyStore::default();
        let rows: [(u32, &[u8]); 6] = [
            (1, b"a"),
            (2, b"a"),
            (3, b"a"),
            (6, b"long key"),
            (5, b"\0"),
            (8, b"a"),
        ];
        for (row, key) in rows {
            store.set(row, key).unwrap();
            store.set(row, key).unwrap();
        }
        assert_eq!(store.ends.len(), 4, "rows 1 to 3 share a key");
        for n_slots in [0, 9, 12] {
            let section = written(&store, n_slots);
            let section = RoutingKeySection::open(&section).unwrap();
            section.check(n_slots).unwrap();
            assert_eq!(section.covered(), n_slots.max(9));
            let again = RoutingKeyStore::read(section);
            for row in 0..20 {
                let set = rows.iter().find(|it| it.0 == row).map(|it| it.1);
                assert_eq!(store.get(row), set, "row {row}");
                assert_eq!(section.get(row), set, "row {row} of the section");
                assert_eq!(again.get(row), set, "row {row} read back");
            }
        }
    }

    /// A row keeps its first key, and an empty one is never stored.
    #[test]
    fn a_second_key_and_an_empty_one_are_refused() {
        let mut store = RoutingKeyStore::default();
        assert!(store.set(0, b"").unwrap_err().contains("cannot be empty"));
        assert!(store.is_empty());
        store.set(0, b"a").unwrap();
        let refused = store.set(0, b"b").unwrap_err();
        assert!(refused.contains("row 0 already has another"), "{refused}");
        assert_eq!(store.get(0), Some(&b"a"[..]));
    }

    /// Damage in each part of the section is refused, not read as a key.
    #[test]
    fn a_damaged_section_is_refused() {
        let mut store = RoutingKeyStore::default();
        store.set(0, b"ab").unwrap();
        store.set(1, b"cd").unwrap();
        let whole = written(&store, 2);
        let refusal = |section: &[u8], n_slots| {
            let section = RoutingKeySection::open(section)?;
            Some(section.check(n_slots).unwrap_err().to_string())
        };
        let with = |at: usize, value: u8| {
            let mut section = whole.clone();
            section[at] = value;
            section
        };
        assert!(refusal(&whole, 3).unwrap().contains("fewer rows"));
        // The counts, the second row's number, the ends of the two keys.
        assert_eq!(refusal(&with(3, 1), 2), None);
        assert_eq!(refusal(&with(7, 1), 2), None);
        assert!(refusal(&with(4, 0), 2).unwrap().contains("no key"));
        assert!(refusal(&with(12, 3), 2).unwrap().contains("not there"));
        assert!(refusal(&with(16, 0), 2).unwrap().contains("empty key"));
        assert!(refusal(&with(16, 9), 2).unwrap().contains("ends before"));
        assert!(refusal(&with(24, 3), 2).unwrap().contains("do not fill"));
        assert_eq!(refusal(&whole[..7], 2), None);
        assert!(refusal(&whole[..whole.len() - 1], 2)
            .unwrap()
            .contains("do not fill"));
    }
}
