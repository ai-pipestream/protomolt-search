//! A row the heap store refuses comes back from the ingest commit as an
//! error, and nothing of it (source, text, lineage, column value) is
//! written.

use super::apply_bm25_row;
use crate::node::ingest::commit::columns::ValidatedColumns;
use crate::node::*;
use crate::pb::{AddDocumentsRequest, DocLineage as PbLineage, FacetValue, ProtobufSource};
use crate::postings::{AnalyzedDoc, Bm25Store};

fn source(tag: u8) -> ProtobufSource {
    ProtobufSource {
        descriptor_set: include_bytes!(
            "../../../../tests/fixtures/protobuf-semantics/descriptor.bin"
        )
        .to_vec(),
        message_type: "semantics.Doc".into(),
        payload: vec![8, tag],
    }
}

fn request(text: &str, tag: u8, parent: u64, color: &str) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: text.into(),
        original_source: Some(source(tag)),
        lineage: Some(PbLineage {
            parent_id: parent,
            group_id: 0,
            span_start: 0,
            span_end: 1,
        }),
        facets: vec![FacetValue {
            field: "color".into(),
            value: color.into(),
        }],
        ..Default::default()
    }
}

fn body() -> AnalyzedDoc {
    AnalyzedDoc::body(vec![("rust".into(), 1, vec![(0, 4)])], 1)
}

/// Commits `doc` at `doc_id` the way node ingest does.
fn commit(
    shard: &mut Bm25Shard,
    doc_id: u32,
    doc: &AddDocumentsRequest,
    analyzed: AnalyzedDoc,
) -> Result<(), Status> {
    let columns = ValidatedColumns::validate(shard, doc)?;
    apply_bm25_row(shard, doc_id, doc, analyzed, &columns)
}

fn store(shard: &Bm25Shard) -> &Bm25Store {
    match shard {
        Bm25Shard::Building(store) => store,
        Bm25Shard::Segmented(_) => unreachable!("these tests build a heap shard"),
    }
}

fn heap_shard(store: Bm25Store) -> Bm25Shard {
    Bm25Shard::Building(store.with_columns(crate::postings::ColumnKind::Facet, &["color"]))
}

#[test]
fn a_reused_row_is_refused_and_writes_nothing() {
    let mut shard = heap_shard(Bm25Store::new());
    commit(&mut shard, 0, &request("first", 1, 7, "red"), body()).unwrap();
    let refusal = commit(&mut shard, 0, &request("again", 2, 9, "blue"), body()).unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Internal);
    assert_eq!(refusal.message(), "ingest row 0: doc id 0 already used");
    let held = store(&shard);
    assert_eq!(held.next_doc_id(), 1);
    assert_eq!(held.text(0), Some("first"));
    assert_eq!(held.lineage(0).map(|l| l.parent_id), Some(7));
    assert_eq!(held.parent_rows(7), &[0]);
    assert!(held.parent_rows(9).is_empty());
    let ord = held.facet_ord(0, 0).expect("the first row's color");
    assert_eq!(held.facet_value(0, ord), "red");
    assert_eq!(held.facet_value_ord_of(0, "blue"), None);
    let (kept, _) = held
        .protobuf_source(0)
        .unwrap()
        .expect("the first row's source");
    assert_eq!(kept.payload, source(1).payload);
}

#[test]
fn a_field_missing_its_sentence_spans_is_refused_and_writes_nothing() {
    let mut shard = heap_shard(Bm25Store::new().with_sentences(&["body"]));
    let refusal = commit(&mut shard, 0, &request("plain", 1, 7, "red"), body()).unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Internal);
    assert_eq!(
        refusal.message(),
        "ingest row 0: field \"body\" keeps sentence spans but the document carried none"
    );
    let held = store(&shard);
    assert_eq!(held.next_doc_id(), 0);
    assert!(held.parent_rows(7).is_empty());
    assert!(held.protobuf_source(0).unwrap().is_none());
    // The same row with its spans is then accepted at the same id.
    let mut spanned = body();
    spanned.fields[0].sentences = Some(vec![(0, 5)]);
    commit(&mut shard, 0, &request("plain", 1, 7, "red"), spanned).unwrap();
    assert_eq!(store(&shard).next_doc_id(), 1);
}

#[test]
fn a_positional_field_missing_its_positions_is_refused_and_writes_nothing() {
    let mut shard = heap_shard(Bm25Store::new().with_positions(&["body"]));
    let refusal = commit(&mut shard, 0, &request("plain", 1, 7, "red"), body()).unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Internal);
    assert_eq!(
        refusal.message(),
        "ingest row 0: field \"body\" keeps positions but the document carried none"
    );
    let held = store(&shard);
    assert_eq!(held.next_doc_id(), 0);
    assert!(held.parent_rows(7).is_empty());
    assert!(held.protobuf_source(0).unwrap().is_none());
    // The same row with its positions is then accepted at the same id.
    let positioned =
        AnalyzedDoc::body_positioned(vec![("rust".into(), 1, vec![(0, 4)])], vec![vec![0]], 1);
    commit(&mut shard, 0, &request("plain", 1, 7, "red"), positioned).unwrap();
    assert_eq!(store(&shard).next_doc_id(), 1);
}
