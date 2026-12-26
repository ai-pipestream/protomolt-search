//! A mapped row brings its document and its vector at once. A shard that has
//! documents without vectors before it cannot store the two side by side.

use super::*;
use pipestream_search::analyzer::body_spec;
use pipestream_search::pb::HealthResponse;

struct Shard {
    addr: String,
    client: NodeServiceClient<tonic::transport::Channel>,
}

impl Shard {
    async fn open(index_path: &std::path::Path, analysis: &str) -> Self {
        let config = NodeConfig {
            index_path: Some(index_path.to_path_buf()),
            wal: true,
            ..case_node_config(analysis.to_string())
        };
        let (addr, _node) = start_opened_node(config).await;
        let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        Self { addr, client }
    }

    async fn health(&mut self) -> HealthResponse {
        let health = self.client.health(HealthRequest {}).await.unwrap();
        health.into_inner()
    }

    async fn add_document(&mut self) {
        let document = AddDocumentsRequest {
            text: "a case without a vector".into(),
            analysis: Some(body_spec()),
            ..Default::default()
        };
        let documents = tokio_stream::iter([document]);
        self.client.add_documents(documents).await.unwrap();
    }

    /// Send a mapped row: refused by name, and nothing the shard says
    /// changes. A row that got in would stop every replica for good.
    async fn assert_refuses_mapped_rows(&mut self, why: &str, when: &str) {
        let before = self.health().await;
        let refused = send(&self.addr, bind(), vec![doc(2).encode()]).await;
        let refused = refused.expect_err(when);
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{when}");
        assert!(refused.message().contains(why), "{when}: {refused}");
        assert_eq!(self.health().await, before, "{when}, after the refusal");
    }
}

#[tokio::test]
async fn a_mapped_row_after_documents_alone_is_refused_and_changes_nothing() {
    let (analysis, _mock) = start_mock_analysis().await;
    for calibrated in [false, true] {
        let name = format!("tvmapped_late_vector_{calibrated}_{}", std::process::id());
        let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let mut shard = Shard::open(&root.join("shard.tv"), &analysis).await;
        if calibrated {
            seed_calibration(&shard.addr).await;
        }
        send(&shard.addr, bind(), vec![]).await.unwrap();
        shard.add_document().await;
        let ahead = "document leg is ahead of its vector leg";
        shard.assert_refuses_mapped_rows(ahead, "not sealed").await;

        shard.add_document().await;
        shard.client.flush(FlushRequest {}).await.unwrap();
        let sealed = "2 rows are sealed in segments without vectors";
        shard.assert_refuses_mapped_rows(sealed, "sealed").await;
        let mut shard = Shard::open(&root.join("shard.tv"), &analysis).await;
        shard.assert_refuses_mapped_rows(sealed, "reopened").await;
        std::fs::remove_dir_all(root).unwrap();
    }
}
