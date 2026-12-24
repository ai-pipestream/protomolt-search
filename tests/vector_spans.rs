//! Source spans of a shard's vectors in the `.bm25` store: set with a check
//! against the row's stored text, saved, and read back by both the heap
//! loader and the mapped reader; a file whose span leaves its text fails
//! at open.

use pipestream_search::postings::{AnalyzedDoc, AnalyzedField, Bm25Reader, Bm25Store};

#[path = "common/scratch.rs"]
mod scratch;
use scratch::scratch_path;

const TEXTS: [&str; 3] = ["alpha beta gamma", "délta épsilon", "zeta"];

fn store() -> Bm25Store {
    let mut store = Bm25Store::new();
    for (doc, text) in TEXTS.iter().enumerate() {
        store.add_document(
            doc as u32,
            (*text).to_string(),
            AnalyzedDoc {
                fields: vec![AnalyzedField {
                    terms: vec![("t".into(), 1, Vec::new())],
                    length: 1,
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
    }
    store
}

#[test]
fn spans_round_trip_through_save_load_and_the_mapped_reader() {
    let mut store = store();
    store.set_vector_span("embedding", 0, (6, 10)).unwrap();
    store.set_vector_span("embedding", 1, (0, 6)).unwrap();
    store.set_vector_span("title_vec", 2, (0, 4)).unwrap();
    let path = scratch_path("vector_spans_round_trip.bm25");
    store.save(&path).unwrap();

    let loaded = Bm25Store::load(&path).unwrap();
    let reader = Bm25Reader::open(&path).unwrap();
    for (field, doc, span) in [
        ("embedding", 0, Some((6, 10))),
        ("embedding", 1, Some((0, 6))),
        ("embedding", 2, None),
        ("title_vec", 0, None),
        ("title_vec", 2, Some((0, 4))),
    ] {
        assert_eq!(
            loaded.vector_span(field, doc),
            span,
            "{field} {doc} (loader)"
        );
        assert_eq!(
            reader.vector_span(field, doc),
            span,
            "{field} {doc} (reader)"
        );
    }
    assert!(reader.has_vector_spans("embedding") && !reader.has_vector_spans("other"));
    assert_eq!(&TEXTS[0][6..10], "beta");
}

#[test]
fn a_span_outside_its_text_or_off_a_character_boundary_is_refused() {
    let mut store = store();
    for (doc, span, why) in [
        (0, (3, 3), "empty"),
        (0, (5, 2), "reversed"),
        (0, (0, 17), "past the end"),
        (1, (0, 2), "inside a two-byte character"),
        (7, (0, 1), "no such row"),
    ] {
        let err = store.set_vector_span("embedding", doc, span).unwrap_err();
        assert!(err.contains("embedding"), "{why}: {err}");
    }
    store.set_vector_span("embedding", 0, (0, 5)).unwrap();
    let err = store.set_vector_span("embedding", 0, (6, 10)).unwrap_err();
    assert!(err.contains("already has a source span"), "{err}");
}

#[test]
fn a_span_changed_on_disk_fails_the_file_at_open() {
    let mut store = store();
    store.set_vector_span("embedding", 2, (0, 4)).unwrap();
    let path = scratch_path("vector_spans_corrupt.bm25");
    store.save(&path).unwrap();
    let mut bytes = std::fs::read(&*path).unwrap();
    // The span section is the payload's last section: slot 2's end
    // offset is its last 4 bytes, and the payload ends where the
    // integrity table begins. Find slot 2's (0, 4) pair and widen it.
    let pair = [0u32.to_le_bytes(), 4u32.to_le_bytes()].concat();
    let at: Vec<usize> = bytes
        .windows(8)
        .enumerate()
        .filter(|(_, w)| *w == pair.as_slice())
        .map(|(i, _)| i)
        .collect();
    let at = *at.last().expect("span pair present");
    bytes[at + 4..at + 8].copy_from_slice(&9u32.to_le_bytes());
    let broken = scratch_path("vector_spans_corrupt_widened.bm25");
    std::fs::write(&*broken, &bytes).unwrap();
    let err = Bm25Reader::open(&broken).err().expect("the open fails");
    assert!(
        err.to_string().contains("vector field \"embedding\"")
            || err.to_string().contains("CRC mismatch"),
        "{err}"
    );
}
