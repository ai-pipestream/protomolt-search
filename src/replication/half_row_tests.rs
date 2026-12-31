//! A round whose log ends between the two parts of a row.

use super::live_fixture::{a_row_for_each_child, document, empty_reshard, key, Shard};
use super::{catch_up_children_once, keyed_request};
use crate::compaction::segment_staging_hook::{install_at, Point};

/// A writer adds a document while the source seals the rows before it for
/// the round, and its vector once the round is over. The document is larger
/// than the write buffer of the log, so it is in the file the round reads.
/// The round may end with that or refuse; the next one brings the vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_that_follows_its_document_after_the_round_reaches_the_child() {
    let mut source = Shard::start("half-row-source").await;
    let first = Shard::start("half-row-first").await;
    let mut second = Shard::start("half-row-second").await;
    let mut state = empty_reshard(&source.addr, &[&first.addr, &second.addr]);
    state.source_log_id = source.log_id().await;
    let [whole, half] = a_row_for_each_child();
    source.add_document(whole, "a whole row".to_string()).await;
    source.add_vector(whole).await;
    let mut writer = source.client.clone();
    let runtime = tokio::runtime::Handle::current();
    let (name, named) = std::sync::mpsc::channel();
    install_at(Point::FlushSealed, source.index_path.clone(), move |_| {
        let request = keyed_request(document("half a row ".repeat(4096)), &key(half))?;
        let added = runtime.block_on(writer.add_documents(request));
        let added = added.map_err(|status| status.to_string())?.into_inner();
        name.send(added.first_row).map_err(|gone| gone.to_string())
    });
    let round = catch_up_children_once(&state).await;
    let named = named.try_recv().expect("the hook added a document");
    source.waiting.extend(named.map(|name| (half, name)));
    source.add_vector(half).await;
    let state = catch_up_children_once(&round.unwrap_or(state))
        .await
        .unwrap();

    assert_eq!(second.slot_of_vector(half).await, Some(0));
    let child = &state.children[1];
    assert_eq!((child.applied_vectors, child.applied_documents), (1, 1));
}
