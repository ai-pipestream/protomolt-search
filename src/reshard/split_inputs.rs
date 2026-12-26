//! The input generations of a split: checked, replayed, and routed into
//! one replay per child.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::postings::{StoredBinding, StoredDerived};
use crate::wal::{self, WalManifest};

use super::child_build::{manifest_derived, ChildSchema};
use super::child_catalog::sealed;
use super::replay::{
    read_gen_manifest, read_gens_binding, replay_buckets_through, require_backend_config,
    require_complete_history, same_backend_config, Replay,
};
use super::segment_sources::sealed_rows_beside;
use super::{ChildImage, ColumnTables, ReshardOutput, WalCutoff};

/// The checked inputs of a split: the first input's manifest (the
/// children's provider state), the highest input generation, and the
/// binding, declaration and tables every child keeps.
pub(super) struct SplitInputs {
    pub(super) manifest: WalManifest,
    pub(super) top_generation: u64,
    pub(super) binding: Option<StoredBinding>,
    pub(super) derived: Option<StoredDerived>,
    /// The BM25 field table and column tables the log's manifest records,
    /// so a child declares exactly what its source shard served.
    tables: Option<(Vec<String>, ColumnTables)>,
}

impl SplitInputs {
    /// Every input must be full history under the first input's provider
    /// configuration and, with `same_geometry`, its bucket count. `what`
    /// names the split in the refusal of an empty input list.
    pub(super) fn check(gens: &[PathBuf], what: &str, same_geometry: bool) -> Result<Self, String> {
        let (manifest, top_generation) = check_manifests(gens, what, same_geometry)?;
        Ok(Self {
            derived: manifest_derived(&manifest)?,
            tables: manifest
                .columns
                .as_ref()
                .filter(|table| !table.fields.is_empty())
                .map(|table| (table.fields.clone(), ColumnTables::of_wal(table))),
            manifest,
            top_generation,
            binding: read_gens_binding(gens)?,
        })
    }

    /// The schema a split's children are written under: the given BM25
    /// field table (else the log's), the inputs' binding, and the
    /// declaration and column tables the log's manifest records.
    pub(super) fn schema<'a>(&'a self, bm25_fields: Option<&'a [String]>) -> ChildSchema<'a> {
        ChildSchema {
            bm25_fields: bm25_fields.or(self.tables.as_ref().map(|(fields, _)| fields.as_slice())),
            binding: self.binding.as_ref(),
            derived: self.derived.as_ref(),
            columns: self.tables.as_ref().map(|(_, columns)| columns),
            ..ChildSchema::default()
        }
    }

    /// The built children as sealed catalogs, bound like the inputs unless
    /// the replay left the documents behind.
    pub(super) fn seal(
        &self,
        children: Vec<ChildImage>,
        vectors_only: bool,
    ) -> Result<ReshardOutput, String> {
        let binding = self.binding.as_ref().filter(|_| !vectors_only);
        sealed(&self.manifest, binding, self.next_generation()?, children)
    }

    /// One past the highest input generation.
    pub(super) fn next_generation(&self) -> Result<u64, String> {
        self.top_generation
            .checked_add(1)
            .ok_or_else(|| "reshard generation overflow".to_string())
    }
}

/// The first input's manifest and the highest generation, once every
/// input is checked.
pub(super) fn check_manifests(
    gens: &[PathBuf],
    what: &str,
    same_geometry: bool,
) -> Result<(WalManifest, u64), String> {
    let Some(first_gen) = gens.first() else {
        return Err(format!("{what} requires at least one input generation"));
    };
    let manifest = read_gen_manifest(first_gen)?;
    let mut top_generation = manifest.generation;
    for gen in gens {
        let current = read_gen_manifest(gen)?;
        require_backend_config(&current, gen)?;
        require_complete_history(&current, gen)?;
        if !same_backend_config(&manifest, &current) {
            return Err(format!(
                "{}: vector backend configuration differs from the first input; split/merge \
                 requires one scoring configuration",
                gen.display()
            ));
        }
        if same_geometry && current.bucket_count != manifest.bucket_count {
            return Err(format!(
                "{}: bucket count {} differs from the first input's {}; split inputs must share \
                 one bucket geometry",
                gen.display(),
                current.bucket_count,
                manifest.bucket_count
            ));
        }
        top_generation = top_generation.max(current.generation);
    }
    Ok((manifest, top_generation))
}

/// The children of a split that a live move finishes begin at ids that no
/// source begins at. Source and children serve side by side until the
/// cutover, and a call tells them apart by the first id.
pub(super) fn check_children_ids(gens: &[PathBuf], slot_offsets: &[u64]) -> Result<(), String> {
    for gen in gens {
        let source = read_gen_manifest(gen)?.slot_offset;
        if let Some(child) = slot_offsets.iter().position(|first_id| *first_id == source) {
            return Err(format!(
                "child {child} would start at id {source}, where the shard of {} starts; the \
                 child runs beside that shard until the cutover and needs a first id of its own",
                gen.display()
            ));
        }
    }
    Ok(())
}

/// Create a split's output directory.
pub(super) fn create_out_dir(out_dir: &Path) -> Result<(), String> {
    std::fs::create_dir_all(out_dir)
        .map_err(|error| format!("mkdir {}: {error}", out_dir.display()))
}

#[cfg(test)]
thread_local! {
    /// Runs once on this thread, right before its next replay fixes the
    /// clock of an input.
    pub(super) static BEFORE_CUTOFF: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// Runs once on this thread, when its next replay has the clock of an
    /// input and is about to read that input's rows.
    pub(super) static AFTER_CUTOFF: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// The last clock the log of `gen` holds: the cutoff of a split that
/// nothing follows, so it takes every row or none.
pub(super) fn reached_clock(gen: &Path, _: &WalManifest) -> Result<u64, String> {
    let clocked = wal::read_clocked_records(gen, 0)
        .map_err(|error| format!("clocked replay {}: {error}", gen.display()))?;
    Ok(clocked.last().map_or(0, |record| record.clock))
}

/// Where the shard of `gen` would go on if it opened now: the cutoff of a
/// split that a live tail follows. Every row up to it is sealed, so it is
/// whole, or has all it will ever have, and no restart of the source gives
/// its clock to another row. Of the rows past it some files of the log can
/// hold more than others, and a document can lack the vector that comes
/// next: the tail brings those once the source has them on disk.
pub(super) fn durable_clock(gen: &Path, manifest: &WalManifest) -> Result<u64, String> {
    let sealed_rows = sealed_rows_beside(gen)?;
    wal::durable_clock(gen, manifest, sealed_rows)
        .map_err(|error| format!("durable point of {}: {error}", gen.display()))
}

/// A split's choice of the clock up to which it takes the rows of a log.
type Cutoff = fn(&Path, &WalManifest) -> Result<u64, String>;

/// Every input replayed into one replay up to its `cutoff`, and those
/// clocks: a live catch-up resumes strictly after them, so a row the
/// source takes meanwhile is the catch-up's to bring.
/// The source can also bind after `inputs` was checked, so `inputs` takes
/// the binding again once the cutoffs are fixed.
pub(super) fn replay_clocked(
    inputs: &mut SplitInputs,
    gens: &[PathBuf],
    vectors_only: bool,
    cutoff: Cutoff,
) -> Result<(Replay, Vec<WalCutoff>), String> {
    let mut cutoffs = Vec::with_capacity(gens.len());
    let mut replay = Replay::default();
    for gen in gens {
        let current = read_gen_manifest(gen)?;
        #[cfg(test)]
        if let Some(step) = BEFORE_CUTOFF.take() {
            step();
        }
        let high_watermark = cutoff(gen, &current)?;
        cutoffs.push(WalCutoff {
            generation: current.generation,
            high_watermark,
            // Read after the clock: a source that takes its first write since a
            // restart changes its identity, and the new one covers the old clocks.
            log_id: read_gen_manifest(gen)?.log_id,
        });
        #[cfg(test)]
        if let Some(step) = AFTER_CUTOFF.take() {
            step();
        }
        replay_buckets_through(
            gen,
            0..current.bucket_count,
            current.bucket_count as usize,
            current.dim as usize,
            vectors_only,
            high_watermark,
            &mut replay,
        )?;
    }
    replay.compact();
    inputs.binding = read_gens_binding(gens)?;
    Ok((replay, cutoffs))
}

/// Refuse a live row without a routed stable key: a stable split routes
/// by key, and legacy explicitly addressed rows have none.
pub(super) fn require_stable_keys(replay: &Replay) -> Result<(), String> {
    for id in replay.vectors.keys().chain(replay.documents.keys()) {
        if replay.stable_keys.get(id).is_none_or(|key| key.is_empty()) {
            return Err(format!(
                "stable split requires a routed stable key for live source id {id}; rebuild \
                 legacy explicitly addressed rows before a live split"
            ));
        }
    }
    Ok(())
}

/// Route every live row of `replay` to one of `n` children by `route`,
/// which sees the row's id and stable key; the row's vector, retained
/// payload, document, and key move with it.
pub(super) fn distribute(
    mut replay: Replay,
    n: usize,
    mut route: impl FnMut(u64, Option<&Vec<u8>>) -> Result<usize, String>,
) -> Result<Vec<Replay>, String> {
    let keys: BTreeMap<u64, Vec<u8>> = std::mem::take(&mut replay.stable_keys);
    let mut children: Vec<Replay> = (0..n).map(|_| Replay::default()).collect();
    for (id, vector) in replay.vectors {
        let key = keys.get(&id);
        let child = &mut children[route(id, key)?];
        child.vectors.insert(id, vector);
        if let Some(row) = replay.retained.remove(&id) {
            child.retained.insert(id, row);
        }
        if let Some(span) = replay.spans.remove(&id) {
            child.spans.insert(id, span);
        }
        if let Some(key) = key {
            child.stable_keys.insert(id, key.clone());
        }
    }
    for (id, document) in replay.documents {
        let key = keys.get(&id);
        let child = &mut children[route(id, key)?];
        child.documents.insert(id, document);
        if let Some(key) = key {
            child.stable_keys.insert(id, key.clone());
        }
    }
    Ok(children)
}

/// The inclusive hash range of child `i` of a `n`-way power-of-two split.
pub(super) fn hash_range(i: usize, n: usize) -> (u64, u64) {
    if n == 1 {
        return (0, u64::MAX);
    }
    let shift = 64 - n.trailing_zeros();
    let lo = (i as u64) << shift;
    let hi = if i + 1 == n {
        u64::MAX
    } else {
        ((i as u64 + 1) << shift) - 1
    };
    (lo, hi)
}
