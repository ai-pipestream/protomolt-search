//! A document comes in while a compaction runs, and its vector after it. The
//! compaction numbers the row anew, and its client knows the old number only.

use super::cutover_lock::compact;
use super::wal_install::{append_rows, wal_shard};
use super::*;
use crate::node::{read_shard, write_shard};
use crate::pb::{AddVectorsRequest, RowRef};
use segment_staging_hook::{install_at, Point};

const ROWS: u64 = 4;

/// A document that waits for its vector, as AddDocuments names its row.
fn append_document(node: &NodeServiceImpl, text: &str) -> RowRef {
    let analyzed = crate::analyzer::analyze_document_native(text, Some(&body_spec())).unwrap();
    let document = crate::node::MaterializedDocument {
        doc: AddDocumentsRequest {
            text: text.to_string(),
            analysis: Some(body_spec()),
            ..Default::default()
        },
        analyzed,
        vector: None,
        stable_routing_key: None,
    };
    let mut guard = write_shard(&node.state);
    node.apply_document_locked(&mut guard, document, &mut 0, &mut 0)
        .unwrap();
    node.first_of_the_call(&guard, crate::wal::CallRows::default(), 1)
        .unwrap()
        .unwrap()
}

/// The first vector of a stream that names `row`: the id it got.
fn append_vector(node: &NodeServiceImpl, row: &RowRef) -> Result<u64, Status> {
    let vector = crate::harness::unit_vectors(1, 64, 9);
    let vector = AddVectorsRequest::vectors_only(vector, 64, crate::harness::TEST_MODEL);
    let vector = vector.beside(Some(row.clone()));
    let added = node.apply_streamed_batch(vector, None, true)?;
    Ok(added.1)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_finds_its_document_after_a_compaction_has_numbered_it_anew() {
    tokio::task::spawn_blocking(vector_after_a_compaction)
        .await
        .unwrap();
}

fn vector_after_a_compaction() {
    let (config, node) = wal_shard("waiting-rows");
    append_rows(&node, "row", ROWS);
    node.delete_documents_locked(&mut write_shard(&node.state), &[0], None)
        .unwrap();
    let named = Arc::new(std::sync::Mutex::new(Vec::new()));
    let names = Arc::clone(&named);
    let (tell, before) = std::sync::mpsc::channel();
    let path = config.index_path.clone().unwrap();
    install_at(Point::CaughtUp, path, move |node| {
        let rows = ["first", "second"].map(|text| append_document(node, text));
        names.lock().unwrap().extend(rows);
        tell.send(read_shard(&node.state).waits_since()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        Ok(())
    });
    compact(&node).unwrap();
    let since = before.recv().unwrap();
    assert!(since.is_some());
    assert_eq!(read_shard(&node.state).waits_since(), since);

    let named = std::mem::take(&mut *named.lock().unwrap());
    let [first, second] = &named[..] else {
        panic!("{named:?}")
    };
    assert_eq!((first.id, second.id), (ROWS, ROWS + 1));
    // The second one has to wait for the first, which is one row further up now.
    let refused = append_vector(&node, second).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
    assert_eq!(append_vector(&node, first).unwrap(), ROWS - 1);
    assert_eq!(append_vector(&node, second).unwrap(), ROWS);

    // The old number of the second one is the number of another row by now.
    let other = append_document(&node, "other");
    assert_eq!(other.id, ROWS + 1);
    let old = RowRef {
        id: other.id,
        ..first.clone()
    };
    let refused = append_vector(&node, &old).unwrap_err();
    let second_now = format!("belong to the rows from {ROWS} on");
    assert!(refused.message().contains(&second_now), "{refused}");
    assert_eq!(append_vector(&node, &other).unwrap(), other.id);
    let guard = read_shard(&node.state);
    assert_eq!(guard.index.as_ref().unwrap().len() as u64, ROWS + 2);
    assert_eq!(
        u64::from(guard.bm25.as_ref().unwrap().next_doc_id()),
        ROWS + 2
    );
    drop(guard);
    drop(node);
    std::fs::remove_dir_all(config.index_path.unwrap().parent().unwrap()).unwrap();
}
