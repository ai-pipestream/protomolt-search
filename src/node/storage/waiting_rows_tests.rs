//! What a node says of documents whose client does not come back.

use super::*;
use crate::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use crate::harness::{stated_embedding, unit_vectors, TEST_MODEL};
use crate::link::NodeLink;
use crate::pb::RowRef;

const DIM: usize = 16;

struct Shard {
    dir: std::path::PathBuf,
    node: Arc<NodeServiceImpl>,
    link: NodeLink,
}

impl Shard {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("waiting-rows-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let config = NodeConfig {
            index_path: Some(dir.join("shard.tv")),
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            wal: true,
            ..stated_embedding(TEST_MODEL, DIM)
        };
        let node = Arc::new(NodeServiceImpl::open(config, None).unwrap());
        let link = NodeLink::local(Arc::clone(&node));
        Self { dir, node, link }
    }

    /// A client's first call, with one document.
    async fn document(&mut self) -> Result<Option<RowRef>, Status> {
        let document = AddDocumentsRequest {
            text: "a text".into(),
            analysis: Some(body_spec()),
            ..Default::default()
        };
        let added = self.link.add_documents(tokio_stream::iter([document]));
        Ok(added.await?.into_inner().first_row)
    }

    async fn vector(&mut self, row: Option<RowRef>) {
        let vector = unit_vectors(1, DIM, 7);
        let vector = AddVectorsRequest::vectors_only(vector, DIM as u32, TEST_MODEL).beside(row);
        let added = self.link.add_vectors(tokio_stream::iter([vector]));
        added.await.unwrap();
    }

    /// The document that waits has done so for `minutes` more.
    fn age(&self, minutes: u64) {
        let mut guard = write_shard(&self.node.state);
        let first = guard.waiting.first.as_mut().unwrap();
        first.since -= Duration::from_secs(60 * minutes);
    }

    fn is_logged(&self) -> bool {
        let first = read_shard(&self.node.state).waiting.first;
        first.unwrap().logged
    }

    /// The minutes that the shard's metric shows.
    fn minutes_held_up(&self) -> u64 {
        (self.node.metrics_provider())().held_up_seconds / 60
    }
}

impl Drop for Shard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn the_log_and_a_metric_tell_of_a_client_that_does_not_come_back() {
    let mut shard = Shard::new("held-up");
    let first = shard.document().await.unwrap();
    shard.vector(first).await;
    assert_eq!(shard.minutes_held_up(), 0);
    for _ in 0..2 {
        let row = shard.document().await.unwrap();
        shard.age(4);
        assert_eq!(shard.minutes_held_up(), 4);
        shard.document().await.unwrap_err();
        assert!(!shard.is_logged(), "it may still come");
        shard.age(1);
        assert_eq!(shard.minutes_held_up(), 5);
        shard.document().await.unwrap_err();
        assert!(shard.is_logged());
        let later = SystemTime::now() + Duration::from_secs(3_600);
        let said_again = write_shard(&shard.node.state).first_after_a_long_wait(later);
        assert_eq!(said_again, None, "one line for each wait");
        shard.vector(row).await;
        assert_eq!(shard.minutes_held_up(), 0, "it goes on");
    }
}

/// Nobody has to wait there, and the vectors may never come.
#[tokio::test]
async fn documents_on_a_shard_without_vectors_hold_nobody_up() {
    let mut shard = Shard::new("no-vectors");
    shard.document().await.unwrap();
    shard.age(60);
    shard.document().await.unwrap();
    assert_eq!(shard.minutes_held_up(), 0);
    assert!(!shard.is_logged());
}

/// A copy that has sealed documents without vectors takes no vector any more. So it keeps
/// what it has, also when a round has said that vectors follow.
#[tokio::test]
async fn a_copy_that_sealed_documents_alone_drops_none_when_it_leads() {
    let mut copy = Shard::new("sealed-alone");
    copy.document().await.unwrap();
    copy.node.seal_tail().unwrap();
    copy.document().await.unwrap();
    copy.node.note_vectors_follow();
    let held = copy.node.lead_holding(true).unwrap();
    assert_eq!(held, Some((0, 2, 0)));
    let deleted = read_shard(&copy.node.state).deleted_with_the_log();
    assert_eq!(deleted, 0);
}
