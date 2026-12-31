//! Calls of several messages of which the log takes only some.

use super::live_fixture::{document, health, vector, Shard};
use crate::wal::faults::{self, Step};

/// A client that gets `UNAVAILABLE` sends the whole call again, so it gets that only if
/// nothing is stored. Otherwise the answer says how much is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_is_stored_in_part_says_so() {
    // The first row follows the name of its call.
    let steps = [(0, 0), (1, 0), (3, 2)];
    let ways = steps.map(|(steps, rows)| [(steps, rows, true), (steps, rows, false)]);
    for (steps, rows, is_documents) in ways.into_iter().flatten() {
        let mut shard = Shard::start(&format!("half-stored-{steps}-{is_documents}")).await;
        let dir = shard.index_path.parent().unwrap().to_path_buf();
        faults::fail(&dir, Step::Write, steps, 1);
        let sent = match is_documents {
            true => {
                let documents = (0..6).map(|i| document(format!("text {i}")));
                let documents = tokio_stream::iter(documents);
                shard.client.add_documents(documents).await.map(drop)
            }
            false => {
                let vectors = tokio_stream::iter((0..6).map(vector));
                shard.client.add_vectors(vectors).await.map(drop)
            }
        };
        assert!(!faults::clear(&dir));
        let refusal = sent.unwrap_err();
        let now = health(&shard).await;
        let stored = match is_documents {
            true => now.document_slots,
            false => now.num_vectors,
        };
        assert_eq!(stored, rows, "after {steps}, documents: {is_documents}");
        match rows {
            0 => assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}"),
            _ => {
                assert_eq!(refusal.code(), tonic::Code::Aborted, "{refusal}");
                assert!(refusal.message().contains('2'), "{refusal}");
            }
        }
    }
}
