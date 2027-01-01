//! What a split or a merge makes of the binding of its inputs.

use crate::harness::TEST_MODEL;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use super::split_inputs::{
    durable_clock, replay_clocked, SplitInputs, AFTER_CUTOFF, BEFORE_CUTOFF,
};
use super::*;
use crate::pb::wal::wal_record::Op;
use crate::pb::wal::{FlushMarker, LoggedAddVectors, LoggedBinding};
use crate::pb::AddVectorsRequest;
use crate::placement::{PlacementNodeConfig, PlacementTreeConfig};
use crate::postings::StoredBinding;
use crate::segments::SegmentCatalog;
use crate::wal::WalWriter;

/// A directory of one test's own, removed with it.
struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "reshard-binding-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    /// A shard's log holding `records`, named and numbered by `shard`.
    fn log(&self, shard: u64, records: Vec<Op>) -> WalWriter {
        let config = crate::node::NodeConfig {
            slot_offset: 100 * shard,
            vector_embedding: crate::harness::test_embedding(8),
            ..Default::default()
        };
        let mut manifest = crate::node::wal_manifest(None, &config, 0, (0, 0));
        manifest.dim = 8;
        let backend = crate::vector::embedded_turbovec_config(4, &[0.0; 8], &[1.0; 8]).unwrap();
        manifest.set_backend_config(backend);
        let mut log = WalWriter::create(&self.0.join(format!("log-{shard}")), manifest).unwrap();
        for record in records {
            log.append(record).unwrap();
        }
        log.flush().unwrap();
        log
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn binding() -> StoredBinding {
    StoredBinding {
        plan_fingerprint: "plan".into(),
        body_path: "body".into(),
        ..Default::default()
    }
}

/// The record a shard bound to [`binding`] holds.
fn bind() -> Op {
    Op::Bind(LoggedBinding {
        plan_fingerprint: "plan".into(),
        body_path: "body".into(),
        ..Default::default()
    })
}

/// Row 0 as its vector alone, under a stable key.
fn vector() -> Op {
    Op::AddVectors(LoggedAddVectors {
        first_id: 0,
        batch: Some(AddVectorsRequest::vectors_only(vec![0.5; 8], 8, TEST_MODEL)),
        stable_routing_keys: vec![b"row".to_vec()],
    })
}

/// The first ids of the two children of a split.
const CHILD_IDS: [u64; 2] = [5_000, 6_000];
/// The marker of a flush that sealed the shard's `rows`.
fn flushed(rows: u64) -> Op {
    Op::Flush(FlushMarker { sealed_rows: rows })
}

/// Two children from each of the splits that replay the log into images.
fn flat_splits(
    gens: &[PathBuf],
    out: &Path,
    vectors_only: bool,
) -> Vec<(&'static str, Vec<ChildImage>)> {
    let analyze: &mut Analyzer = &mut |_| Err("these logs hold no document".to_string());
    let (hash_dir, stable_dir) = (out.join("hash"), out.join("stable"));
    let request = |out_dir| {
        SplitRequest::new(gens, 2, out_dir)
            .slot_base(CHILD_IDS[0])
            .slot_stride(CHILD_IDS[1] - CHILD_IDS[0])
            .vectors_only(vectors_only)
    };
    let hash = split_logs_with(&request(&hash_dir), analyze).unwrap();
    let stable = split_stable_logs_with(&request(&stable_dir), analyze).unwrap();
    let halves = [(0, u64::MAX / 2), (u64::MAX / 2 + 1, u64::MAX)];
    let ranged_dir = out.join("ranged");
    let ranged = split_stable_logs_ranged(
        gens,
        &halves,
        &ranged_dir,
        &CHILD_IDS,
        vectors_only,
        None,
        analyze,
    )
    .unwrap();
    let leaves = [1, 2].map(|code| PlacementChild { lo: code, hi: code });
    let placement_dir = out.join("placement");
    let placement = PlacementSplitRequest::new(gens, "leaf", &leaves, &placement_dir, &CHILD_IDS)
        .default_child(Some(1))
        .vectors_only(vectors_only);
    let placement = split_placement_logs_with(&placement, analyze).unwrap();
    vec![
        ("hash", hash.children),
        ("stable key", stable.images.children),
        ("ranged", ranged.images.children),
        ("placement", placement.images.children),
    ]
}

/// The two leaves of a placement tree.
fn tree_split(gens: &[PathBuf], out: &Path) -> Vec<ChildImage> {
    let leaf = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.into(),
        cel: cel.map(str::to_string),
        shards: 1,
        ..Default::default()
    };
    let tree = PlacementTreeConfig {
        column: "leaf".into(),
        level_bits: 4,
        nodes: vec![leaf("recent", Some("year >= 2000")), leaf("old", None)],
    };
    let analyze: &mut Analyzer = &mut |_| Err("these logs hold no document".to_string());
    let options = TreeSplitOptions::default();
    split_placement_tree_logs(gens, &tree, out, &[0, 100], None, options, analyze)
        .unwrap()
        .images
        .children
}

fn merged(gens: &[PathBuf], out: &Path, vectors_only: bool) -> Vec<ChildImage> {
    let analyze: &mut Analyzer = &mut |_| Err("these logs hold no document".to_string());
    merge(gens, out, None, vectors_only, None, analyze)
        .unwrap()
        .children
}

/// The binding in the catalog each child serves.
fn bindings(children: &[ChildImage]) -> Vec<Option<StoredBinding>> {
    children
        .iter()
        .map(|child| {
            let catalog = SegmentCatalog::open(&child.exact_vector_path).unwrap();
            catalog.snapshot().binding().cloned()
        })
        .collect()
}

#[test]
fn every_child_of_bound_inputs_without_rows_is_bound() {
    let dir = Directory::new();
    let gens = [0, 1].map(|shard| dir.log(shard, vec![bind()]).dir().to_path_buf());
    let mut outputs = flat_splits(&gens[..1], &dir.0, false);
    outputs.push((
        "placement tree",
        tree_split(&gens[..1], &dir.0.join("tree")),
    ));
    for (split, children) in outputs {
        let bound = vec![Some(binding()); 2];
        assert_eq!(bindings(&children), bound, "{split}");
    }
    let children = merged(&gens, &dir.0.join("merged"), false);
    assert_eq!(bindings(&children), vec![Some(binding())]);
}

/// The child with the vector is unbound: no store came along to carry the
/// binding. Its sibling must take the same documents afterwards.
#[test]
fn the_children_of_a_split_without_the_documents_are_all_unbound() {
    let dir = Directory::new();
    let records = vec![bind(), vector(), flushed(1)];
    let gens = [dir.log(0, records).dir().to_path_buf()];
    for (split, children) in flat_splits(&gens, &dir.0, true) {
        let mut rows: Vec<u64> = children.iter().map(|child| child.num_vectors).collect();
        rows.sort_unstable();
        assert_eq!(rows, vec![0, 1], "{split}");
        assert_eq!(bindings(&children), vec![None, None], "{split}");
    }
    let gens = [2, 3].map(|shard| dir.log(shard, vec![bind()]).dir().to_path_buf());
    let children = merged(&gens, &dir.0.join("merged"), true);
    assert_eq!(bindings(&children), vec![None]);
}

/// A live move could not tell such a child from its source. It is refused
/// before the log is replayed, which takes hours for a large shard.
#[test]
fn a_child_that_would_start_where_a_source_starts_is_refused_before_the_replay() {
    let dir = Directory::new();
    let gens = [1, 2].map(|shard| dir.log(shard, vec![bind(), vector()]).dir().to_path_buf());
    let halves = [(0, u64::MAX / 2), (u64::MAX / 2 + 1, u64::MAX)];
    let analyze: &mut Analyzer = &mut |_| panic!("the log is not replayed");
    BEFORE_CUTOFF.set(Some(Box::new(|| panic!("the log is not replayed"))));
    for (child, first_ids, source, log) in [(0, [100, 150], 100, 0), (1, [150, 200], 200, 1)] {
        let out = dir.0.join("refused");
        let request = SplitRequest::new(&gens, 2, &out)
            .slot_base(first_ids[0])
            .slot_stride(50);
        let stable = split_stable_logs_with(&request, analyze);
        let ranged =
            split_stable_logs_ranged(&gens, &halves, &out, &first_ids, true, None, analyze);
        let expected = format!(
            "child {child} would start at id {source}, where the shard of {} starts; the child \
             runs beside that shard until the cutover and needs a first id of its own",
            gens[log].display()
        );
        for refused in [stable, ranged] {
            assert_eq!(refused.err().as_deref(), Some(expected.as_str()));
        }
        assert!(!out.exists());
    }
    BEFORE_CUTOFF.set(None);
}

/// A source that still takes writes is bound after its inputs were checked
/// and before the split has its cutoff. The cutoff tells the live tail to
/// start past the Bind record, so the children must get the binding from
/// the baseline.
#[test]
fn a_bind_logged_before_the_cutoff_is_in_the_baseline() {
    let dir = Directory::new();
    let mut log = dir.log(0, Vec::new());
    let gens = [log.dir().to_path_buf()];
    let mut inputs = SplitInputs::check(&gens, "stable split", false).unwrap();
    assert_eq!(inputs.binding, None);
    BEFORE_CUTOFF.set(Some(Box::new(move || {
        log.append(bind()).unwrap();
        log.flush().unwrap();
    })));

    let (_, cutoffs) = replay_clocked(&mut inputs, &gens, false, durable_clock).unwrap();
    assert_eq!(cutoffs[0].high_watermark, 1, "the Bind is below the cutoff");
    assert_eq!(inputs.binding, Some(binding()));
}

/// Several inputs get their cutoffs one after the other, so the last can
/// still be bound when the first has its own.
#[test]
fn a_bind_logged_before_the_last_cutoff_is_in_the_baseline() {
    let dir = Directory::new();
    let first = dir.log(0, Vec::new());
    let mut last = dir.log(1, Vec::new());
    let gens = [&first, &last].map(|log| log.dir().to_path_buf());
    let mut inputs = SplitInputs::check(&gens, "stable split", false).unwrap();
    let bind_last = move || {
        last.append(bind()).unwrap();
        last.flush().unwrap();
    };
    BEFORE_CUTOFF.set(Some(Box::new(move || {
        BEFORE_CUTOFF.set(Some(Box::new(bind_last)));
    })));

    let (_, cutoffs) = replay_clocked(&mut inputs, &gens, false, durable_clock).unwrap();
    let clocks: Vec<u64> = cutoffs.iter().map(|cut| cut.high_watermark).collect();
    assert_eq!(clocks, [0, 1], "the Bind is below the last cutoff");
    assert_eq!(inputs.binding, Some(binding()));
}

/// Each of several inputs can take a row after its own cutoff and before it
/// is read. The live tail brings that row, so the baseline is without it.
#[test]
fn a_row_logged_after_the_cutoff_of_any_input_is_not_in_the_baseline() {
    let dir = Directory::new();
    let logs = [0, 1].map(|shard| dir.log(shard, Vec::new()));
    let gens = logs.each_ref().map(|log| log.dir().to_path_buf());
    let mut inputs = SplitInputs::check(&gens, "stable split", false).unwrap();
    let [mut write_first, write_last] = logs.map(|mut log| {
        move || {
            log.append(vector()).unwrap();
            log.flush().unwrap();
        }
    });
    AFTER_CUTOFF.set(Some(Box::new(move || {
        write_first();
        AFTER_CUTOFF.set(Some(Box::new(write_last)));
    })));

    let (replay, cutoffs) = replay_clocked(&mut inputs, &gens, false, durable_clock).unwrap();
    assert!(AFTER_CUTOFF.take().is_none(), "both inputs took a row");
    let clocks: Vec<u64> = cutoffs.iter().map(|cut| cut.high_watermark).collect();
    assert_eq!((clocks, replay.vectors.len()), (vec![0, 0], 0));
}
