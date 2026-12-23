//! Oracle equivalence tests for sorted facet remap binary search,
//! single-store `ColumnSets` parity, and `KeyReverse` integer map min/max.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use pipestream_search::boolean_bits::Bits;
use pipestream_search::filter::{ResolvedFilter, ResolvedLeaf};
use pipestream_search::filter_bits::{members, ColumnSets};
use pipestream_search::live_docs::LiveDocs;
use pipestream_search::node::Bm25Shard;
use pipestream_search::postings::{AnalyzedDoc, Bm25Store, ColumnKind};
use pipestream_search::scorefn::NumericRead;
use pipestream_search::segmented::SegmentedShard;
use pipestream_search::segments::{SegmentCatalog, SegmentSource};

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

fn test_dir(tag: &str) -> PathBuf {
    let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("psearch-fremap-{tag}-{pid}-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn new_tail() -> Bm25Store {
    Bm25Store::new()
        .with_columns(ColumnKind::Facet, &["category", "unused_facet"])
        .with_columns(ColumnKind::MapNumeric, &["mn", "mn_empty"])
        .with_columns(ColumnKind::MapInteger, &["mi", "mi_empty"])
        .with_columns(ColumnKind::MapUnsignedInteger, &["mu", "mu_empty"])
}

type MapTriple = (&'static str, f64, i64, u64);

struct NoCols;

macro_rules! none_read {
    ($($name:ident($($arg:ty),*) -> $ret:ty;)*) => {
        $(fn $name(&self, $(_: $arg),*) -> Option<$ret> { None })*
    };
}

impl NumericRead for NoCols {
    none_read! {
        value(usize, u32) -> f64;
        map_value(usize, u32, u32) -> f64;
        map_int_value(usize, u32, u32) -> i64;
        map_uint_value(usize, u32, u32) -> u64;
        int_value(usize, u32) -> i64;
        uint_value(usize, u32) -> u64;
        geo_value(usize, u32) -> (f64, f64);
        facet_ord(usize, u32) -> u32;
        map_facet_value_ord(usize, u32, u32) -> u32;
    }
}

fn new_whole() -> Bm25Shard {
    Bm25Shard::Building(new_tail())
}

fn store(b: &Bm25Shard) -> &Bm25Store {
    let Bm25Shard::Building(s) = b else {
        unreachable!()
    };
    s
}

fn store_mut(b: &mut Bm25Shard) -> &mut Bm25Store {
    let Bm25Shard::Building(s) = b else {
        unreachable!()
    };
    s
}

fn add_row(s: &mut SegmentedShard, wb: &mut Bm25Shard, f: Option<&str>, maps: &[MapTriple]) {
    let w = store_mut(wb);
    let doc = s.next_doc_id();
    let local = doc - s.tail_base();
    let empty = || AnalyzedDoc::body(Vec::new(), 0);
    s.add_document(doc, format!("d-{doc}"), empty(), None)
        .unwrap();
    w.add_document(doc, format!("d-{doc}"), empty());
    if let Some(val) = f {
        s.tail_mut().set_facet(0, local, val);
        w.set_facet(0, doc, val);
    }
    for &(key, mn, mi, mu) in maps {
        let tail = s.tail_mut();
        tail.set_map_numeric(0, local, key, mn);
        tail.set_map_integer(0, local, key, mi).unwrap();
        tail.set_map_unsigned_integer(0, local, key, mu).unwrap();
        w.set_map_numeric(0, doc, key, mn);
        w.set_map_integer(0, doc, key, mi).unwrap();
        w.set_map_unsigned_integer(0, doc, key, mu).unwrap();
    }
    s.sync_tail();
}

fn append_seg(cat: &SegmentCatalog, idx: usize, base: u64, bm25: &Path, live: &Path) {
    cat.append(SegmentSource {
        multi_res_path: None,
        segment_id: &format!("seg-{idx}"),
        generation: idx as u64 + 1,
        base_label: base,
        backend_kind: "",
        vector_path: None,
        exact_vector_path: None,
        bm25_path: bm25,
        live_docs_path: live,
        partition_column: None,
        parents_colocated: false,
    })
    .unwrap();
}

fn seal_frozen(shard: &mut SegmentedShard, dir: &Path, idx: usize, frozen: &Arc<Bm25Store>) {
    let (base, rows, _) = shard.frozen().unwrap();
    let bm25 = dir.join(format!("seg-{idx}.bm25"));
    let live = dir.join(format!("seg-{idx}.live"));
    frozen.save(&bm25).unwrap();
    LiveDocs::default().write(&live, u64::from(rows)).unwrap();
    append_seg(shard.catalog(), idx, u64::from(base), &bm25, &live);
    let snap = shard.catalog().snapshot();
    shard.republish(snap).unwrap();
}

fn seal_tail(shard: &mut SegmentedShard, dir: &Path, idx: usize) {
    let rows = shard.tail().next_doc_id();
    let frozen = shard.freeze_tail(new_tail(), rows).unwrap();
    seal_frozen(shard, dir, idx, &frozen);
}

fn sorted_ords(csv: &str, lookup: impl Fn(&str) -> Option<u32>) -> Vec<u32> {
    let mut ords: Vec<u32> = csv
        .split(',')
        .filter(|s| !s.is_empty())
        .filter_map(lookup)
        .collect();
    ords.sort_unstable();
    ords.dedup();
    ords
}

fn test_domains(n: usize, stride: usize) -> [Bits; 2] {
    let partial: Vec<bool> = (0..n).map(|i| i % stride != 1).collect();
    [Bits::full(n), Bits::from_bools(&partial)]
}

fn assert_point_and_in_parity(s: &SegmentedShard, b: &Bm25Shard, probes: &[&str]) {
    let w = store(b);
    let n = w.next_doc_id() as usize;
    let domains = test_domains(n, 3);
    let (mut sp, mut bp) = (Bits::empty(n), Bits::empty(n));
    s.facet_present(0, &mut sp);
    b.facet_present(0, &mut bp);
    assert_eq!(sp, bp);

    for &csv in probes {
        let so = sorted_ords(csv, |v| s.facet_value_ord_of(0, v));
        let bo = sorted_ords(csv, |v| w.facet_value_ord_of(0, v));
        let (mut sb, mut bb) = (Bits::empty(n), Bits::empty(n));
        s.facet_ords(0, &so, &mut sb);
        b.facet_ords(0, &bo, &mut bb);
        assert_eq!(sb, bb, "{csv:?}");

        let fs = ResolvedFilter::Leaf(ResolvedLeaf::Facet {
            column: Some(0),
            ords: so,
        });
        let fb = ResolvedFilter::Leaf(ResolvedLeaf::Facet {
            column: Some(0),
            ords: bo,
        });
        for dom in &domains {
            for want in [true, false] {
                let gs = members(&fs, want, dom, &NoCols, s);
                let gb = members(&fb, want, dom, &NoCols, b);
                assert_eq!(gs, gb, "{csv:?} want={want}");
            }
        }
    }
}

fn assert_ord_ranges(s: &SegmentedShard, ranges: &[(u32, u32)]) {
    let n = s.next_doc_id() as usize;
    let domains = test_domains(n, 4);
    for &(lo, hi) in ranges {
        let mut got = Bits::empty(n);
        s.facet_ord_range(0, lo, hi, &mut got);
        let ord_at = |d: usize| s.facet_ord(0, d as u32);
        let exp: Vec<usize> = (0..n)
            .filter(|&d| ord_at(d).is_some_and(|o| (lo..hi).contains(&o)))
            .collect();
        assert_eq!(got.iter().collect::<Vec<_>>(), exp, "[{lo}, {hi})");

        let flt = ResolvedFilter::Leaf(ResolvedLeaf::FacetOrdRange {
            column: Some(0),
            lo,
            hi,
        });
        for dom in &domains {
            for want in [true, false] {
                let mask = members(&flt, want, dom, &NoCols, s);
                let ora: Vec<usize> = dom
                    .iter()
                    .filter(|&d| ord_at(d).is_some_and(|o| ((lo..hi).contains(&o)) == want))
                    .collect();
                assert_eq!(mask.iter().collect::<Vec<_>>(), ora, "[{lo}, {hi}) {want}");
            }
        }
    }
}

fn assert_map_min_max_parity(s: &SegmentedShard, w: &Bm25Store, keys: &[&str]) {
    for &k in keys {
        let (skn, wkn) = (s.map_numeric_key_ord(0, k), w.map_numeric_key_ord(0, k));
        let (ski, wki) = (s.map_integer_key_ord(0, k), w.map_integer_key_ord(0, k));
        let sku = s.map_unsigned_integer_key_ord(0, k);
        let wku = w.map_unsigned_integer_key_ord(0, k);
        assert_eq!(
            skn.map(|o| s.map_numeric_key_min_max(0, o)),
            wkn.map(|o| w.map_numeric_key_min_max(0, o))
        );
        assert_eq!(
            ski.and_then(|o| s.map_integer_key_min_max(0, o)),
            wki.and_then(|o| w.map_integer_key_min_max(0, o))
        );
        assert_eq!(
            sku.and_then(|o| s.map_unsigned_integer_key_min_max(0, o)),
            wku.and_then(|o| w.map_unsigned_integer_key_min_max(0, o))
        );
    }
    let pi = s.map_integer_keys(0).len() as u32;
    let pu = s.map_unsigned_integer_keys(0).len() as u32;
    let pn = s.map_numeric_keys(0).len() as u32;
    let empty_num = (f64::INFINITY, f64::NEG_INFINITY);
    for (ci, oi, ou, on) in [
        (0, pi, pu, pn),
        (0, u32::MAX, u32::MAX, u32::MAX),
        (1, 0, 0, 0),
    ] {
        assert_eq!(s.map_integer_key_min_max(ci, oi), None);
        assert_eq!(s.map_unsigned_integer_key_min_max(ci, ou), None);
        assert_eq!(s.map_numeric_key_min_max(ci, on), empty_num);
    }
}

fn check_lifecycle_stage(s: &SegmentedShard, wb: &Bm25Shard) {
    assert_point_and_in_parity(s, wb, &["", "abs", "pop", "seg0", "frz", "tail"]);
    assert_point_and_in_parity(s, wb, &["s1_tail,abs", "aa,pop,seg0,tail,zz"]);
    let l = s.facet_value_count(0) as u32;
    assert_ord_ranges(s, &[(0, 0), (3, 3), (5, 2), (0, 1), (0, l), (l, l + 4)]);
    let edge = [
        (l.saturating_sub(1), l),
        (1, l.saturating_sub(1)),
        (0, u32::MAX),
    ];
    assert_ord_ranges(s, &edge);

    let mut oob = Bits::empty(s.next_doc_id() as usize);
    s.facet_ords(0, &[l, u32::MAX], &mut oob);
    s.facet_ords(99, &[0], &mut oob);
    s.facet_ord_range(99, 0, 10, &mut oob);
    s.facet_present(99, &mut oob);
    assert_eq!(oob.count(), 0);
    let keys = ["", "ks0", "ks1", "kfrz", "ktail", "kext", "kall", "kabs"];
    assert_map_min_max_parity(s, store(wb), &keys);
}

fn assert_shard_wrapper_parity(shard: SegmentedShard, building: &Bm25Shard) {
    let whole = store(building);
    let n = whole.next_doc_id() as usize;
    let (mut s_rng, mut w_rng) = (Bits::empty(n), Bits::empty(n));
    let (mut b_rng, mut exp_b) = (Bits::empty(n), Bits::empty(n));
    shard.facet_ord_range(0, 1, 4, &mut s_rng);
    let wrapped = Bm25Shard::Segmented(shard);
    building.facet_ord_range(0, 1, 4, &mut b_rng);
    for d in 0..whole.next_doc_id() {
        if whole.facet_ord(0, d).is_some_and(|o| (1..4).contains(&o)) {
            exp_b.set(d as usize);
        }
    }
    assert_eq!(b_rng, exp_b);
    wrapped.facet_ord_range(0, 1, 4, &mut w_rng);
    assert_eq!(w_rng, s_rng);
    let (mut w_pres, mut b_pres) = (Bits::empty(n), Bits::empty(n));
    wrapped.facet_present(0, &mut w_pres);
    building.facet_present(0, &mut b_pres);
    assert_eq!(w_pres, b_pres);
}

#[test]
fn facet_filters_and_integer_map_bounds_match_single_store_across_lifecycle() {
    let dir = test_dir("lifecycle");
    let mut shard = SegmentedShard::open(dir.join("cat"), new_tail()).unwrap();
    let mut whole = new_whole();
    check_lifecycle_stage(&shard, &whole);

    let m0: &[MapTriple] = &[
        ("ks0", -12.5, -900, 17),
        ("kext", -1e6, i64::MIN, 0),
        ("", 0.0, 0, 0),
    ];
    let m1: &[MapTriple] = &[("kall", 3.5, -10, 10)];
    for i in 0..40 {
        let facet = match i {
            0 => Some("aa"),
            1 => Some("seg0"),
            r if r % 5 == 0 => None,
            r if r % 2 == 0 => Some("pop"),
            _ => Some("shared"),
        };
        let maps = match i {
            0 => m0,
            1 => m1,
            _ => &[],
        };
        add_row(&mut shard, &mut whole, facet, maps);
    }
    check_lifecycle_stage(&shard, &whole);

    let f0 = shard.freeze_tail(new_tail(), 40).unwrap();
    let ms1: &[MapTriple] = &[("ks1", 42.0, 420, 4200)];
    add_row(&mut shard, &mut whole, Some("s1_tail"), ms1);
    check_lifecycle_stage(&shard, &whole);
    seal_frozen(&mut shard, &dir, 0, &f0);
    seal_tail(&mut shard, &dir, 1);
    check_lifecycle_stage(&shard, &whole);

    let mfrz: &[MapTriple] = &[("kfrz", 7.25, -77, 77)];
    add_row(&mut shard, &mut whole, Some("frz"), mfrz);
    let _f2 = shard.freeze_tail(new_tail(), 1).unwrap();
    let tm: &[MapTriple] = &[
        ("ktail", 100.0, 12345, 67890),
        ("kext", 1e6, i64::MAX, u64::MAX),
        ("kall", -4.0, -999, 9999),
    ];
    add_row(&mut shard, &mut whole, Some("tail"), tm);
    add_row(&mut shard, &mut whole, Some("zz"), &[]);
    add_row(&mut shard, &mut whole, None, &[]);
    check_lifecycle_stage(&shard, &whole);
    assert_shard_wrapper_parity(shard, &whole);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn high_cardinality_5000_facet_dictionary_across_segments_frozen_and_tail() {
    let dir = test_dir("high-card-5000");
    let mut shard = SegmentedShard::open(dir.join("cat"), new_tail()).unwrap();
    let mut whole = new_whole();

    for seg in 0..3 {
        for i in 0..2200usize {
            let owned = format!("f-{:05}", seg * 2000 + i);
            let facet = match i {
                r if r % 19 == 0 => None,
                r if r % 11 == 0 => Some("dense"),
                _ => Some(owned.as_str()),
            };
            add_row(&mut shard, &mut whole, facet, &[]);
        }
        seal_tail(&mut shard, &dir, seg);
    }
    assert!(shard.facet_value_count(0) >= 5000 && shard.facet_dictionary_sorted(0));
    let sl = shard.facet_value_count(0) as u32;
    assert_ord_ranges(
        &shard,
        &[(0, 0), (2000, 1000), (0, 1), (sl - 1, sl), (sl, sl + 50)],
    );
    assert_ord_ranges(&shard, &[(100, 4800), (1500, 1575)]);

    for id in 6050..6300 {
        add_row(&mut shard, &mut whole, Some(&format!("f-{id:05}")), &[]);
    }
    let _frozen = shard.freeze_tail(new_tail(), 250).unwrap();
    for id in 6250..6500 {
        add_row(&mut shard, &mut whole, Some(&format!("f-{id:05}")), &[]);
    }
    let pts = [
        "f-00001", "dense", "f-02500", "f-06150", "f-06450", "f-99999",
    ];
    let multi = ["f-00002,f-00999,f-02005,f-04005,f-06100,f-06400,dense"];
    assert_point_and_in_parity(&shard, &whole, &pts);
    assert_point_and_in_parity(&shard, &whole, &multi);
    assert_ord_ranges(&shard, &[(0, 10), (1200, 1350), (4900, 5800), (5000, 5000)]);
    std::fs::remove_dir_all(dir).unwrap();
}

fn build_seg(
    cat: &SegmentCatalog,
    w: &mut Bm25Shard,
    dir: &Path,
    idx: usize,
    base: u32,
    fs: &[Option<&str>],
) {
    let whole = store_mut(w);
    let mut seg = new_tail();
    for (i, &f) in fs.iter().enumerate() {
        let g = base + i as u32;
        seg.add_document(i as u32, format!("d-{g}"), AnalyzedDoc::body(Vec::new(), 0));
        whole.add_document(g, format!("d-{g}"), AnalyzedDoc::body(Vec::new(), 0));
        if let Some(v) = f {
            seg.set_facet(0, i as u32, v);
            whole.set_facet(0, g, v);
        }
    }
    let (bm25, live) = (
        dir.join(format!("s{idx}.bm25")),
        dir.join(format!("s{idx}.live")),
    );
    if idx == 0 {
        seg.save_first_seen_dictionaries(&bm25).unwrap();
    } else {
        seg.save(&bm25).unwrap();
    }
    LiveDocs::default().write(&live, fs.len() as u64).unwrap();
    append_seg(cat, idx, u64::from(base), &bm25, &live);
}

#[test]
fn unsorted_first_seen_segment_mixed_with_sorted_segment_frozen_and_tail() {
    let dir = test_dir("unsorted-fallback");
    let mut whole = new_whole();
    let catalog = SegmentCatalog::open(dir.join("catalog")).unwrap();
    let r0 = [Some("z_fs"), None, Some("a_fs"), Some("m_sh")];
    build_seg(&catalog, &mut whole, &dir, 0, 0, &r0);
    build_seg(
        &catalog,
        &mut whole,
        &dir,
        1,
        4,
        &[Some("m_sh"), Some("b_s"), None],
    );
    let mut shard = SegmentedShard::open_catalog(catalog, new_tail()).unwrap();
    add_row(&mut shard, &mut whole, Some("f_frozen"), &[]);
    let _f = shard.freeze_tail(new_tail(), 1).unwrap();
    add_row(&mut shard, &mut whole, Some("t_tail"), &[]);

    let probes = ["z_fs", "a_fs,b_s", "m_sh,f_frozen,t_tail"];
    assert_point_and_in_parity(&shard, &whole, &probes);
    assert_ord_ranges(&shard, &[(0, 2), (1, 5), (0, 10), (4, 4)]);
    std::fs::remove_dir_all(dir).unwrap();
}
