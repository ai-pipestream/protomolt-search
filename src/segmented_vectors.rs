//! The vector side of a segmented shard:
//! one [`VectorProvider`] over the sealed segments' images plus a tail
//! image the node adds rows to. Rows are one positional space, the
//! same one the segmented BM25 shard uses: segment `i` covers
//! `[base_i, base_i + rows_i)`, a documents-only segment covers rows
//! without vectors, and the tail follows the last segment.
//!
//! A search is the union of the parts' searches under the caller's
//! allowlist sliced per part; a streaming search runs the parts in row
//! order, carrying every raised floor into the next part and remapping
//! each batch's slots. Nothing is approximated: every part is scanned
//! exhaustively under the same options.

mod opportunistic;
mod pausing;
mod search;

use std::path::Path;
use std::sync::Arc;

use crate::segments::OpenedSegmentSet;
use crate::vector::{
    VectorBackendConfig, VectorBackendDescriptor, VectorError, VectorIndex, VectorProvider,
    VectorSearchOptions, VectorSearchResults, VectorStreamBatch, VectorStreamControl,
    VectorStreamSummary,
};
pub(crate) use pausing::{FirstPass, PausedScan};
use search::{collect_part_hits, segment_options, stream_segmented_parts, UnaryAccum};

/// One sealed part's rows, with its image when it has vectors.
struct Part {
    base: usize,
    rows: usize,
    has_vectors: bool,
}

/// The former tail image a seal in flight is writing out: read-only,
/// shared with the seal, and searched as one more part until the
/// catalog publishes it.
struct FrozenImage {
    base: usize,
    rows: usize,
    image: Arc<VectorIndex>,
}

pub struct SegmentedProvider {
    set: Arc<OpenedSegmentSet>,
    parts: Vec<Part>,
    frozen: Option<FrozenImage>,
    tail: VectorIndex,
    tail_base: usize,
}

impl SegmentedProvider {
    /// Wrap the catalog snapshot with `tail` as the mutable image. The
    /// tail must be empty and share the sealed images' backend and
    /// scoring fingerprint; a mismatch refuses by name.
    pub fn open(set: Arc<OpenedSegmentSet>, tail: VectorIndex) -> Result<Self, VectorError> {
        if !tail.is_empty() {
            return Err(VectorError::new("a segmented tail image must start empty"));
        }
        let (parts, next) = Self::parts_of(&set, &tail)?;
        Ok(SegmentedProvider {
            set,
            parts,
            frozen: None,
            tail,
            tail_base: next,
        })
    }

    /// The sealed parts of `set` in row order and the row they end at,
    /// checked against the tail's provider state.
    fn parts_of(
        set: &Arc<OpenedSegmentSet>,
        tail: &VectorIndex,
    ) -> Result<(Vec<Part>, usize), VectorError> {
        let mut parts = Vec::with_capacity(set.len());
        let mut next = 0usize;
        for i in 0..set.len() {
            let m = set.metadata(i);
            let base = usize::try_from(m.base_label)
                .map_err(|_| VectorError::new("segment base does not fit usize"))?;
            let rows = usize::try_from(m.rows)
                .map_err(|_| VectorError::new("segment rows do not fit usize"))?;
            if base != next {
                return Err(VectorError::new(format!(
                    "segment {:?} starts at row {base}, not at the previous part's end {next}",
                    m.segment_id
                )));
            }
            if let Some(image) = set.vector(i) {
                let held = image.descriptor();
                let tail_desc = tail.descriptor();
                if held.scoring_fingerprint != tail_desc.scoring_fingerprint
                    || held.backend_kind != tail_desc.backend_kind
                {
                    return Err(VectorError::new(format!(
                        "segment {:?} scores under {}/{} but the tail image is {}/{}; a segmented \
                         shard scores every row under one provider state",
                        m.segment_id,
                        held.backend_kind,
                        held.scoring_fingerprint,
                        tail_desc.backend_kind,
                        tail_desc.scoring_fingerprint
                    )));
                }
            }
            parts.push(Part {
                base,
                rows,
                has_vectors: set.vector(i).is_some(),
            });
            next += rows;
        }
        Ok((parts, next))
    }

    /// Wrap a catalog snapshot around an image that already holds rows:
    /// the index a shard created before its first document (a
    /// calibration, or vectors ingested first). Those rows are the tail
    /// of a catalog that has none yet; a catalog with sealed rows cannot
    /// adopt such an image, because its rows would overlap the sealed
    /// ones, and refuses by name.
    pub fn adopt(set: Arc<OpenedSegmentSet>, tail: VectorIndex) -> Result<Self, VectorError> {
        if tail.is_empty() {
            return Self::open(set, tail);
        }
        let (parts, next) = Self::parts_of(&set, &tail)?;
        if next != 0 {
            return Err(VectorError::new(format!(
                "the segment catalog already covers {next} rows; a vector index with {} rows \
                 created outside the segmented layout cannot become its tail",
                tail.len()
            )));
        }
        Ok(SegmentedProvider {
            set,
            parts,
            frozen: None,
            tail,
            tail_base: 0,
        })
    }

    pub fn tail(&self) -> &VectorIndex {
        &self.tail
    }

    pub fn tail_base(&self) -> usize {
        self.tail_base
    }

    pub fn snapshot(&self) -> &Arc<OpenedSegmentSet> {
        &self.set
    }

    /// Freeze the tail image for a seal covering `rows` rows of the
    /// shard (the tail image holds either all of them or none, for a
    /// documents-only tail): the image becomes a read-only part, `fresh`
    /// becomes the tail after those rows, and the frozen image is
    /// returned shared so the seal can write it with no lock held.
    pub fn freeze_tail(
        &mut self,
        fresh: VectorIndex,
        rows: usize,
    ) -> Result<Arc<VectorIndex>, VectorError> {
        if self.frozen.is_some() {
            return Err(VectorError::new(
                "a seal is already in flight on this shard",
            ));
        }
        if !fresh.is_empty() {
            return Err(VectorError::new("a fresh tail image must start empty"));
        }
        let held = self.tail.len();
        if held != 0 && held != rows {
            return Err(VectorError::new(format!(
                "the tail image holds {held} vectors but the seal covers {rows} rows"
            )));
        }
        let image = Arc::new(std::mem::replace(&mut self.tail, fresh));
        self.frozen = Some(FrozenImage {
            base: self.tail_base,
            rows: held,
            image: Arc::clone(&image),
        });
        self.tail_base += rows;
        Ok(image)
    }

    /// The frozen image, when a seal is in flight: `(base, rows, image)`.
    pub fn frozen(&self) -> Option<(usize, usize, &Arc<VectorIndex>)> {
        self.frozen.as_ref().map(|f| (f.base, f.rows, &f.image))
    }

    /// Adopt the catalog snapshot that now contains the frozen rows as a
    /// sealed segment; the tail stays. The set's rows must end where the
    /// tail begins, or the snapshot is refused and nothing changes.
    pub fn republish(&mut self, set: Arc<OpenedSegmentSet>) -> Result<(), VectorError> {
        let (parts, next) = Self::parts_of(&set, &self.tail)?;
        if next != self.tail_base {
            return Err(VectorError::new(format!(
                "the published set covers {next} rows but the tail image starts at {}; a \
                 republish must seal exactly the frozen rows",
                self.tail_base
            )));
        }
        self.set = set;
        self.parts = parts;
        self.frozen = None;
        Ok(())
    }

    /// Every part with an image, in row order — sealed parts, the frozen
    /// image when a seal is in flight, then the tail: `(base, rows, image)`.
    fn images(&self) -> Vec<(usize, usize, &VectorIndex)> {
        let mut out: Vec<(usize, usize, &VectorIndex)> = self
            .parts
            .iter()
            .enumerate()
            .filter(|(_, p)| p.has_vectors)
            .map(|(i, p)| {
                (
                    p.base,
                    p.rows,
                    self.set.vector(i).expect("part has vectors"),
                )
            })
            .collect();
        if let Some(f) = self.frozen.as_ref().filter(|f| f.rows > 0) {
            out.push((f.base, f.rows, &*f.image));
        }
        if !self.tail.is_empty() {
            out.push((self.tail_base, self.tail.len(), &self.tail));
        }
        out
    }

    /// Parts ordered for search: graph-linked images first (in row order),
    /// then unlinked images (sealed segments below `MIN_GRAPH_ROWS`, a frozen
    /// tail in flight, and the live tail) so the `k`-th score found by fast
    /// graph walks prunes exact enumeration of unlinked parts. On scan
    /// providers every part reports `is_graph_linked() == true`, preserving
    /// strict row order.
    fn search_images(&self) -> Vec<(usize, usize, &VectorIndex)> {
        let all = self.images();
        let mut out = Vec::with_capacity(all.len());
        for &(base, rows, image) in &all {
            if image.is_graph_linked() {
                out.push((base, rows, image));
            }
        }
        for &(base, rows, image) in &all {
            if !image.is_graph_linked() {
                out.push((base, rows, image));
            }
        }
        out
    }

    /// The image of the part at `base`, shared, when it is a graph that no
    /// write changes: a sealed one, or the frozen one. A walk may then go on
    /// in it long after the shard's lock is let go.
    fn shared_graph(&self, base: usize, image: &VectorIndex) -> Option<Arc<VectorIndex>> {
        if !image.is_graph_linked() || image.as_hnsw().is_none() {
            return None;
        }
        let frozen = self
            .frozen
            .as_ref()
            .filter(|f| f.base == base && f.rows > 0);
        if let Some(frozen) = frozen {
            return Some(Arc::clone(&frozen.image));
        }
        let sealed = self.parts.iter().position(|part| part.base == base)?;
        self.set.vector_arc(sealed).cloned()
    }

    /// The row ranges that hold vectors, `(base, rows)` in row order: the
    /// parts with an image, the frozen image, and the tail. A sealed
    /// document-only segment's rows are not in the list, and neither are
    /// the tail's documents whose vectors have not arrived.
    pub fn vector_rows(&self) -> Vec<(usize, usize)> {
        self.images()
            .into_iter()
            .map(|(base, rows, _)| (base, rows))
            .collect()
    }
}

impl VectorProvider for SegmentedProvider {
    fn descriptor(&self) -> VectorBackendDescriptor {
        let mut desc = self.tail.descriptor();
        let images = self.images();
        let all_staged = !images.is_empty()
            && images.iter().all(|(_, _, img)| {
                img.descriptor()
                    .capabilities
                    .contains(&crate::vector::VectorCapability::StagedTopK)
            });
        if !all_staged {
            desc.capabilities
                .retain(|c| *c != crate::vector::VectorCapability::StagedTopK);
        }
        desc
    }

    fn backend_config(&self) -> Result<VectorBackendConfig, VectorError> {
        self.tail.backend_config()
    }

    /// The tail's, and the frozen image's until its segment is published.
    fn unsealed_bytes(&self) -> u64 {
        let frozen = self.frozen.as_ref().map_or(0, |f| f.image.unsealed_bytes());
        self.tail.unsealed_bytes() + frozen
    }

    fn len(&self) -> usize {
        self.tail_base + self.tail.len()
    }

    fn dimension(&self) -> Option<usize> {
        self.tail.dim_opt()
    }

    fn add(&mut self, vectors: &[f32], dimension: usize) -> Result<(), VectorError> {
        self.tail.add(vectors, dimension)
    }

    fn prepare(&mut self) -> Result<(), VectorError> {
        self.tail.prepare()
    }

    fn write(&self, path: &Path) -> Result<(), VectorError> {
        Err(VectorError::new(format!(
            "a segmented vector index is sealed segment by segment into its catalog, not written \
             as one image ({})",
            path.display()
        )))
    }

    fn search(
        &self,
        queries: &[f32],
        k: usize,
        options: VectorSearchOptions<'_>,
    ) -> Result<VectorSearchResults, VectorError> {
        let dim = self
            .dimension()
            .ok_or_else(|| VectorError::new("segmented index has no dimension yet"))?;
        let nq = queries.len().checked_div(dim).unwrap_or(0);
        // A tie-complete scan asks for `usize::MAX` rows; no query can
        // return more than every row, and the embedded image clamps the
        // same way, so the result shape is bounded by the shard.
        let k = k.min(self.len());
        let mut per_query: Vec<Vec<(f32, i64)>> = vec![Vec::new(); nq];
        let mut acc = UnaryAccum::default();
        // Parts see only the deterministic floor, so the local k-th that
        // steers later parts never depends on when a live floor arrived;
        // the live floor filters once, at the end.
        let mut running_floor = options.prune_floor;
        let shard_eligible = if options.floor_prune.is_some() {
            options.allow.map_or_else(|| self.len(), |m| m.count())
        } else {
            0
        };
        for (base, rows, image) in self.search_images() {
            let allow = match options.allow {
                Some(allow) => match allow.slice(base, base + rows) {
                    Some(part) => Some(part),
                    None => {
                        acc.note_skipped();
                        continue;
                    }
                },
                None => None,
            };
            let part_options = segment_options(
                &options,
                allow.as_ref().map(|part| part.as_mask()),
                (None, running_floor),
                rows,
                shard_eligible,
            );
            let results = image.try_search(queries, k.min(rows), part_options)?;
            acc.absorb(&results);
            acc.absorb_opportunistic(&results, base);
            collect_part_hits(&results, base, k, &mut running_floor, &mut per_query);
        }
        Ok(acc.finish(per_query, k, options.minimum_score))
    }

    fn search_streaming_controlled(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        stream_segmented_parts((self, None), queries, options, None, sink, control)
    }

    fn search_streaming_chunked_controlled(
        &self,
        queries: &[f32],
        options: VectorSearchOptions<'_>,
        chunk_rows: usize,
        sink: &mut dyn FnMut(&VectorStreamBatch<'_>) -> VectorStreamControl,
        control: &mut dyn FnMut() -> VectorStreamControl,
    ) -> Result<VectorStreamSummary, VectorError> {
        let how = (self, Some(chunk_rows));
        stream_segmented_parts(how, queries, options, None, sink, control)
    }

    fn as_segmented_mut(&mut self) -> Option<&mut SegmentedProvider> {
        Some(self)
    }

    /// Each image answers for the rows it holds, in row order; a row without
    /// a vector (a documents-only part, or a tail row whose vector has not
    /// arrived) refuses.
    fn row_transcripts(
        &self,
        rows: std::ops::Range<usize>,
        sink: &mut dyn FnMut(usize, &[u8]),
    ) -> Result<(), VectorError> {
        if rows.start > rows.end || rows.end > self.len() {
            return Err(VectorError::new(
                "segmented row transcript range is outside stored rows",
            ));
        }
        let mut next = rows.start;
        for (base, count, image) in self.images() {
            if next >= rows.end {
                break;
            }
            let lo = next.max(base);
            let hi = rows.end.min(base + count);
            if lo >= hi {
                continue;
            }
            if lo != next {
                return Err(VectorError::new(format!("row {next} holds no vector")));
            }
            image.row_transcripts(lo - base..hi - base, &mut |row, transcript| {
                sink(row + base, transcript)
            })?;
            next = hi;
        }
        if next < rows.end {
            return Err(VectorError::new(format!("row {next} holds no vector")));
        }
        Ok(())
    }

    /// `Some(true)` if any image holds a materialized copy, `Some(false)` if
    /// every image that reports the state reports none, `None` if no image
    /// reports it.
    fn representation_materialized(&self) -> Option<bool> {
        self.images()
            .into_iter()
            .filter_map(|(_, _, image)| image.representation_materialized())
            .reduce(|a, b| a || b)
    }

    fn as_segmented(&self) -> Option<&SegmentedProvider> {
        Some(self)
    }
}
