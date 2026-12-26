//! The last rows of a shard that have only one of their two parts.

use super::seal::{stops_inside_a_row, takes_vectors};
use crate::node::*;
use crate::pb::OpenRows;

impl ShardState {
    /// The rows at the end of the shard that still lack a part which can come.
    /// `slot_offset` is the shard's first id.
    pub(in crate::node) fn open_rows(&self, slot_offset: u64) -> Option<OpenRows> {
        let Some(Bm25Shard::Segmented(shard)) = self.bm25.as_ref() else {
            return None;
        };
        let provider = self.index.as_ref().and_then(VectorIndex::as_segmented);
        let docs = shard.tail().next_doc_id() as usize;
        let vectors = provider.map_or(0, |provider| provider.tail().len());
        if !stops_inside_a_row(provider.is_some_and(takes_vectors), docs, vectors) {
            return None;
        }
        let awaited = match docs > vectors {
            true => crate::pb::RowPart::Vector,
            false => crate::pb::RowPart::Document,
        };
        // Everything in front of the tail is in segments, or on its way there.
        let tail_from = u64::from(self.bm25.as_ref()?.next_doc_id()) - docs as u64;
        Some(OpenRows {
            first_id: slot_offset + tail_from + docs.min(vectors) as u64,
            rows: docs.abs_diff(vectors) as u64,
            awaited: awaited.into(),
        })
    }
}

impl NodeServiceImpl {
    /// See [`ShardState::open_rows`].
    pub(crate) fn open_rows(&self) -> Option<OpenRows> {
        read_shard(&self.state).open_rows(self.config.slot_offset)
    }

    /// What the shard's last row still waits for, if it has only its document
    /// or only its vector.
    pub(crate) fn awaited_part(&self) -> Option<RowPart> {
        Some(match self.open_rows()?.awaited() {
            crate::pb::RowPart::Document => RowPart::Document,
            _ => RowPart::Vector,
        })
    }
}

/// What the rows `open` of `shard` wait for, in words: `shard` with its article.
#[cfg(feature = "net")]
pub(crate) fn told(open: &OpenRows, shard: &str) -> String {
    let (there, awaited) = match open.awaited() {
        crate::pb::RowPart::Document => ("vector", "document"),
        _ => ("document", "vector"),
    };
    let which = match open.rows {
        1 => format!("row {}", open.first_id),
        rows => format!("rows {} to {}", open.first_id, open.first_id + rows - 1),
    };
    format!("a {there} of {shard} has no {awaited} yet ({which})")
}
