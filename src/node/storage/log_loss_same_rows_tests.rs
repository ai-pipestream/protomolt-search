//! Which row counts as the one that the lost log has under its number.

use super::*;

/// Where the row in the log and the one in the shard's files differ.
const DIFFERENCES: [&str; 13] = [
    "text",
    "vector",
    "column",
    "map",
    "lineage",
    "identity",
    "source",
    "chunk",
    "chunk without identity",
    "other field",
    "more fields",
    "fewer fields",
    "no lineage",
];

fn config_of_every_field() -> NodeConfig {
    let mut config = shard_config("loss-other", 0);
    config.integer_fields = vec!["n".into()];
    config.map_integer_fields = vec!["m".into()];
    config.bm25_fields = ["body", "title", "cased"].map(String::from).into();
    config
}

/// Whether the next log claims the last document of the lost one, and that document's vector,
/// if the log has the one that `logged` makes and the shard's files the one of `held`.
fn claims_of(
    vector: u64,
    logged: impl FnOnce(&mut AddDocumentsRequest),
    held: impl FnOnce(&mut AddDocumentsRequest),
) -> (bool, bool) {
    let mut config = config_of_every_field();
    let node = NodeServiceImpl::new(Some(fresh_index()), config.clone());
    flush_rows(&node, "row", 2);
    let (before, sealed) = (log_of(&node), high_watermark(&node));
    append_with(&node, 7, logged).unwrap();
    let log = write_shard(&node.state).wal.take().unwrap();
    let folder = log.dir().to_path_buf();
    drop((log, node));
    let aside = folder.with_file_name("aside");
    std::fs::rename(&folder, &aside).unwrap();
    config.wal = false;
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    append_with(&node, vector, held).unwrap();
    node.flush_index().unwrap();
    std::fs::rename(&aside, folder.with_file_name("gen-000000.broken")).unwrap();
    config.wal = true;
    let node = reopen(&config, node);
    let claimed = claims(&node, &before.log_id).unwrap();
    let is_whole = log_of(&node).after_loss.unwrap().is_whole;
    assert_eq!(is_whole, claimed == sealed + 2);
    drop(node);
    remove_shard(&config);
    (claimed > sealed, is_whole)
}

/// Other rows under the numbers of the lost ones are not the lost ones.
#[test]
fn other_rows_under_the_same_numbers_are_told_apart() {
    let title = |text: &'static str| move |it: &mut AddDocumentsRequest| add_title(it, text);
    for other in DIFFERENCES {
        let claimed = match other {
            "vector" => claims_of(8, |_| (), |_| ()),
            "chunk without identity" => claims_of(
                7,
                |it| it.identity = None,
                |it| (it.identity, it.source_chunk_ordinal) = (None, Some(1)),
            ),
            "other field" => claims_of(7, title("one"), title("two")),
            "more fields" => claims_of(7, |_| (), title("one")),
            "fewer fields" => claims_of(7, title("one"), |_| ()),
            _ => claims_of(7, |_| (), |it| change(it, other)),
        };
        // The document comes before its vector.
        assert_eq!(claimed, (other == "vector", false), "{other}");
    }
}

/// The words of a field that is made from the text are no other text.
#[test]
fn the_same_row_is_claimed() {
    assert_eq!(claims_of(7, |_| (), |_| ()), (true, true));
    let cased = |it: &mut AddDocumentsRequest| it.cased_field = "cased".into();
    assert_eq!(claims_of(7, cased, cased), (true, true));
}

fn add_title(document: &mut AddDocumentsRequest, text: &str) {
    document.fields.push(crate::pb::DocumentField {
        field: "title".into(),
        text: text.into(),
        analysis: document.analysis.clone(),
    });
}

fn change(document: &mut AddDocumentsRequest, part: &str) {
    match part {
        "text" => document.text = "other".into(),
        "column" => document.integers[0].value += 1,
        "map" => document.map_integers[0].value += 1,
        "lineage" => document.lineage.as_mut().unwrap().span_end += 1,
        "no lineage" => document.lineage = None,
        "identity" => document.identity.as_mut().unwrap().version += 1,
        "source" => document.original_source.as_mut().unwrap().payload.push(1),
        "chunk" => {
            document.source_chunk_ordinal = Some(1);
            document.identity.as_mut().unwrap().chunk_ordinal = Some(1);
        }
        _ => unreachable!("{part}"),
    }
}

/// Append a document with a source and the rest that a mapped one has, after `change`.
fn append_with(
    node: &NodeServiceImpl,
    vector: u64,
    change: impl FnOnce(&mut AddDocumentsRequest),
) -> Result<(), Status> {
    let mut document = document_of("last".into(), None);
    document.vector = Some(crate::harness::unit_vectors(1, DIM, vector));
    let doc = &mut document.doc;
    doc.integers.push(crate::pb::IntegerValue {
        field: "n".into(),
        value: 1,
    });
    doc.map_integers.push(crate::pb::MapIntegerEntry {
        field: "m".into(),
        key: "k".into(),
        value: 1,
    });
    doc.lineage = Some(crate::pb::DocLineage {
        parent_id: 3,
        group_id: 4,
        span_start: 0,
        span_end: 4,
    });
    doc.original_source = Some(crate::pb::ProtobufSource {
        descriptor_set: b"descriptor".to_vec(),
        message_type: "example.Record".into(),
        payload: vec![8, 1],
    });
    doc.source_chunk_ordinal = Some(0);
    doc.identity = Some(crate::pb::DocumentIdentity {
        document_key: b"key".to_vec(),
        version: 1,
        chunk_ordinal: Some(0),
    });
    change(doc);
    let words = |text: &str| {
        let analyzed = crate::analyzer::analyze_document_native(text, doc.analysis.as_ref());
        analyzed.unwrap().fields.remove(0)
    };
    let title = doc.fields.first().map(|it| words(&it.text));
    let cased = (!doc.cased_field.is_empty()).then(|| words(&doc.text));
    let others = [title.unwrap_or_default(), cased.unwrap_or_default()];
    document.analyzed.fields.extend(others);
    let mut guard = write_shard(&node.state);
    node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
        .map(drop)
}
