//! The parent of every row of a shard, kept from one collapse to the next.

use std::sync::{Mutex, PoisonError};

use crate::node::*;

/// Set on the parent of a row that names none: its own id.
const SELF_PARENT_TAG: u64 = 1 << 63;

/// The parent of each row, for the rows a shard held at one moment. Appends
/// change none of those that had their document by then.
#[derive(Clone)]
pub(crate) struct ParentMap {
    lifetime: Vec<u8>,
    revision: u64,
    /// The document rows whose lineage was read.
    documents: usize,
    pub(in crate::node) rows: Arc<Vec<u64>>,
}

/// The longest parents built so far. A scan builds and keeps them under the
/// read guard it scans under, so no scan waits for another to end.
#[derive(Default)]
pub(crate) struct KeptParents(Mutex<Option<ParentMap>>);

impl ShardState {
    /// The parents of the shard's first `n` rows. Of the kept ones, only
    /// those of rows added since are read.
    pub(in crate::node) fn parent_map(
        &self,
        slot_offset: u64,
        n: usize,
    ) -> Result<ParentMap, Status> {
        let lifetime = self.stats_incarnation.bytes()?;
        let revision = self.rows_history.revision();
        let store = self.bm25.as_ref().map(Bm25Shard::as_index);
        let documents = self.document_rows() as usize;
        let mut kept = (self.parents.0.lock()).unwrap_or_else(PoisonError::into_inner);
        let usable = kept
            .as_ref()
            .filter(|kept| kept.lifetime == lifetime && kept.revision == revision);
        if let Some(same) = usable {
            if same.documents == documents && same.rows.len() == n {
                return Ok(same.clone());
            }
        }
        let known = usable.map_or(&[][..], |kept| {
            &kept.rows[..kept.documents.min(kept.rows.len()).min(n)]
        });
        let mut rows = Vec::with_capacity(n);
        rows.extend_from_slice(known);
        rows.extend((known.len()..n).map(|slot| {
            store
                .and_then(|store| store.lineage(slot as u32))
                .map_or(SELF_PARENT_TAG | (slot_offset + slot as u64), |line| {
                    line.parent_id
                })
        }));
        let built = ParentMap {
            lifetime,
            revision,
            documents,
            rows: Arc::new(rows),
        };
        if usable.is_none_or(|kept| kept.rows.len() <= n) {
            *kept = Some(built.clone());
        }
        Ok(built)
    }
}
