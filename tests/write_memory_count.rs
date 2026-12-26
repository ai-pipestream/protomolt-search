//! [`Bm25Store::heap_bytes`] against the allocator: the count a node limits
//! its unsealed rows by has to be what those rows really take.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use pipestream_search::pb::{DocumentIdentity, ProtobufSource};
use pipestream_search::postings::{AnalyzedDoc, Bm25Store, ColumnKind, DocLineage};

thread_local! {
    static HELD: Cell<i64> = const { Cell::new(0) };
}

/// Counts, on the thread that allocates, what glibc hands out: 8 bytes of
/// header, in multiples of 16, at least 32.
struct Counting;

fn handed_out(bytes: usize) -> i64 {
    ((bytes + 8).next_multiple_of(16)).max(32) as i64
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        HELD.with(|held| held.set(held.get() + handed_out(layout.size())));
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.with(|held| held.set(held.get() - handed_out(layout.size())));
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// `words` words drawn so that a few are common and most are rare, each
/// with its offsets and ordinals.
fn document(words: usize, state: &mut u64) -> (String, AnalyzedDoc) {
    let mut text = String::new();
    let mut terms: std::collections::BTreeMap<String, Vec<(u32, u32, u32)>> = Default::default();
    for ordinal in 0..words {
        *state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let uniform = (*state >> 33) as f64 / (1u64 << 31) as f64;
        let word = format!("w{}", 200_000f64.powf(uniform) as u64);
        let start = text.len() as u32;
        text.push_str(&word);
        let at = (start, text.len() as u32, ordinal as u32);
        text.push(' ');
        terms.entry(word).or_default().push(at);
    }
    let ordinals = terms.values().map(|at| at.iter().map(|a| a.2).collect());
    let positions = Some(ordinals.collect());
    let terms = terms
        .into_iter()
        .map(|(term, at)| {
            let offsets: Vec<_> = at.iter().map(|&(start, end, _)| (start, end)).collect();
            (term, offsets.len() as u32, offsets)
        })
        .collect();
    let mut doc = AnalyzedDoc::body(terms, words as u32);
    doc.fields[0].positions = positions;
    doc.fields[0].sentences = Some(vec![(0, text.len() as u32)]);
    (text, doc)
}

fn add_columns(store: &mut Bm25Store, row: u32) {
    store.set_facet(0, row, &format!("court of appeals number {row}"));
    store.set_facet(1, row, ["state", "federal"][row as usize % 2]);
    store.set_numeric(0, row, f64::from(row));
    store.set_integer(0, row, i64::from(row));
    store.set_geo(0, row, 1.0, 2.0);
    for key in ["judge", "clerk", "county"] {
        store.set_map_facet(0, row, key, &format!("{key} {}", row % 700));
        store.set_map_numeric(0, row, key, 1.0);
        store.set_map_integer(0, row, key, 7).unwrap();
    }
}

fn add_source(store: &mut Bm25Store, row: u32, text: &str) {
    let source = ProtobufSource {
        descriptor_set: b"descriptor".to_vec(),
        message_type: "court.Opinion".into(),
        payload: format!("{row} {text}").into_bytes(),
    };
    let identity = DocumentIdentity {
        document_key: format!("opinion-{row}").into_bytes(),
        version: 1,
        chunk_ordinal: None,
    };
    store
        .source_archive_mut()
        .attach_source_with_identity(row, &source, None, Some(&identity))
        .unwrap();
}

#[test]
fn the_count_is_what_the_allocator_handed_out() {
    // Rows, words a row, columns, originals.
    for (rows, words, columns, sources) in [
        (4_000, 30, false, false),
        (3_000, 200, false, false),
        (5_000, 10, true, false),
        (3_000, 100, false, true),
        (2_000, 100, true, true),
        (1, 200_000, false, false),
    ] {
        let before = HELD.get();
        let mut store = Bm25Store::with_text_fields(&["body"])
            .with_columns(ColumnKind::Facet, &["name", "kind"])
            .with_columns(ColumnKind::Numeric, &["score"])
            .with_columns(ColumnKind::Integer, &["year"])
            .with_columns(ColumnKind::Geo, &["place"])
            .with_columns(ColumnKind::MapFacet, &["people"])
            .with_columns(ColumnKind::MapNumeric, &["weights"])
            .with_columns(ColumnKind::MapInteger, &["counts"])
            .with_positions(&["body"])
            .with_sentences(&["body"]);
        let mut state = 7;
        for row in 0..rows {
            let (text, doc) = document(words, &mut state);
            if sources {
                add_source(&mut store, row, &text);
            }
            let lineage = DocLineage {
                parent_id: u64::from(row / 3),
                group_id: u64::from(row / 9),
                span_start: 0,
                span_end: text.len() as u32,
            };
            store.add_document_with_lineage(row, text, doc, Some(lineage));
            if columns {
                add_columns(&mut store, row);
            }
        }
        let held = (HELD.get() - before) as f64;
        let ratio = store.heap_bytes() as f64 / held;
        println!("{rows} rows of {words} words, columns {columns}, originals {sources}: {ratio:.3} of {held}");
        assert!(
            (0.9..1.15).contains(&ratio),
            "counted {ratio:.3} of the {held} bytes held by {rows} rows of {words} words \
             (columns {columns}, originals {sources})"
        );
    }
}
