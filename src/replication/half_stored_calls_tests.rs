//! Calls of several messages of which the log takes only some.

use super::live_fixture::{document, health, vector, Shard};
use crate::wal::faults::{self, Step};

/// A client that gets `UNAVAILABLE` sends the whole call again, so it gets that only if
/// nothing is stored. Otherwise the answer says how much is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_is_stored_in_part_says_so() {
    for (after, is_documents) in [(0, true), (2, true), (0, false), (2, false)] {
        let mut shard = Shard::start(&format!("half-stored-{after}-{is_documents}")).await;
        let dir = shard.index_path.parent().unwrap().to_path_buf();
        faults::fail(&dir, Step::Write, after, 1);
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
        assert_eq!(stored, after as u64);
        match after {
            0 => assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}"),
            _ => {
                assert_eq!(refusal.code(), tonic::Code::Aborted, "{refusal}");
                assert!(refusal.message().contains('2'), "{refusal}");
            }
        }
    }
}
