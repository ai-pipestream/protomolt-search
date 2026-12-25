//! Chunks a run leaves out on purpose.
//!
//! A skip list is a file with one `<chunk_id> <reason>` line per chunk, for
//! chunks that have no usable vector and whose text is no use to keyword
//! search either. The re-embed leaves them out of the embeddings file and
//! saves the list's count and SHA-256 in the model record; the ingest leaves
//! the same chunks out of the index and refuses a list that is not the one the
//! record names. A listed id the source does not hold stops a full walk, so a
//! list for another corpus cannot pass silently.

use std::collections::{BTreeMap, BTreeSet};
use std::io::BufRead;
use std::path::Path;

use serde::Deserialize;

use super::Provenance;

/// What the model record says about the chunks left out of an embeddings
/// file: how many, and the SHA-256 of the skip list that named them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Skipped {
    pub count: u64,
    /// Lowercase hex SHA-256 of the skip list file.
    pub sha256: String,
}

/// The chunks to leave out, each with its reason.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkipList {
    reasons: BTreeMap<u64, String>,
    sha256: String,
}

impl SkipList {
    /// Parse a skip list. Every non-empty line is `<chunk_id> <reason>`; an
    /// id may appear once, every reason must say something, and a list that
    /// names no chunk is refused.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut reasons = BTreeMap::new();
        for (number, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let at = || format!("skip list line {}", number + 1);
            let (id, reason) = line
                .split_once(char::is_whitespace)
                .ok_or_else(|| format!("{}: {line:?} is not `<chunk_id> <reason>`", at()))?;
            let id: u64 = id
                .parse()
                .map_err(|e| format!("{}: chunk id {id:?}: {e}", at()))?;
            let reason = reason.trim();
            if reason.is_empty() {
                return Err(format!("{}: chunk {id} has no reason", at()));
            }
            if reasons.insert(id, reason.to_string()).is_some() {
                return Err(format!("{}: chunk {id} is listed twice", at()));
            }
        }
        if reasons.is_empty() {
            return Err("the skip list names no chunk".to_string());
        }
        Ok(Self {
            reasons,
            sha256: turbo_sha256::sha256(text.as_bytes()).to_hex(),
        })
    }

    pub fn read(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        Self::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    pub fn len(&self) -> usize {
        self.reasons.len()
    }

    pub fn is_empty(&self) -> bool {
        self.reasons.is_empty()
    }

    pub fn contains(&self, chunk_id: u64) -> bool {
        self.reasons.contains_key(&chunk_id)
    }

    /// The listed chunks in id order, each with its reason.
    pub fn entries(&self) -> impl Iterator<Item = (u64, &str)> {
        self.reasons.iter().map(|(id, why)| (*id, why.as_str()))
    }

    /// What the model record saves about this list.
    pub fn skipped(&self) -> Skipped {
        Skipped {
            count: self.reasons.len() as u64,
            sha256: self.sha256.clone(),
        }
    }

    /// A tally for one walk over the whole source.
    pub fn tally(&self) -> SkipTally<'_> {
        SkipTally {
            list: self,
            seen: BTreeSet::new(),
        }
    }
}

/// The listed chunks one walk over the source has met.
pub struct SkipTally<'a> {
    list: &'a SkipList,
    seen: BTreeSet<u64>,
}

impl SkipTally<'_> {
    /// Whether `chunk_id` is left out; a listed one is counted.
    pub fn leave_out(&mut self, chunk_id: u64) -> bool {
        let listed = self.list.contains(chunk_id);
        if listed {
            self.seen.insert(chunk_id);
        }
        listed
    }

    /// The listed chunks met so far.
    pub fn left_out(&self) -> u64 {
        self.seen.len() as u64
    }

    /// The number of chunks left out, once the walk has read the whole
    /// source. A listed chunk the source does not hold is an error.
    pub fn finish(self) -> Result<u64, String> {
        let absent: Vec<u64> = self
            .list
            .entries()
            .map(|(id, _)| id)
            .filter(|id| !self.seen.contains(id))
            .collect();
        match absent.first() {
            None => Ok(self.seen.len() as u64),
            Some(first) => Err(format!(
                "{} chunk(s) on the skip list are not in the source, first chunk {first}",
                absent.len()
            )),
        }
    }
}

/// A chunks file's lines without the chunks `list` leaves out: what every
/// row position of a run counts.
pub fn kept_lines<'a, R: BufRead + 'a>(
    reader: R,
    list: Option<&'a SkipList>,
) -> impl Iterator<Item = Result<String, String>> + 'a {
    reader
        .lines()
        .map(|line| line.map_err(|e| e.to_string()))
        .filter_map(move |line| {
            let Some(list) = list else {
                return Some(line);
            };
            match line.and_then(|l| chunk_id_of(&l).map(|id| (id, l))) {
                Ok((id, _)) if list.contains(id) => None,
                Ok((_, l)) => Some(Ok(l)),
                Err(e) => Some(Err(e)),
            }
        })
}

/// The `chunk_id` of one chunks file line, without building its text.
pub fn chunk_id_of(line: &str) -> Result<u64, String> {
    #[derive(Deserialize)]
    struct Id {
        chunk_id: u64,
    }
    serde_json::from_str::<Id>(line)
        .map(|id| id.chunk_id)
        .map_err(|e| format!("chunk line: {e}"))
}

/// The skip list a run was given must be the one the model record names:
/// the same count and SHA-256, or no list on either side.
pub fn check_skips(record: Option<&Provenance>, list: Option<&SkipList>) -> Result<(), String> {
    let recorded = record.and_then(|r| r.skipped.as_ref());
    match (recorded, list) {
        (None, None) => Ok(()),
        (Some(saved), None) => Err(format!(
            "the embeddings leave out {} chunks named by a skip list with SHA-256 {}; \
             pass that list as --skip-list",
            saved.count, saved.sha256
        )),
        (None, Some(_)) if record.is_none() => Err(
            "a skip list needs the embeddings file's model record to be checked against"
                .to_string(),
        ),
        (None, Some(_)) => {
            Err("the embeddings leave out no chunk, but a skip list was given".to_string())
        }
        (Some(saved), Some(list)) if *saved != list.skipped() => Err(format!(
            "the embeddings leave out {} chunks named by a skip list with SHA-256 {}, \
             but the list given names {} with SHA-256 {}",
            saved.count,
            saved.sha256,
            list.len(),
            list.skipped().sha256
        )),
        (Some(_), Some(_)) => Ok(()),
    }
}
