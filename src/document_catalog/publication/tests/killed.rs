//! A process that dies while it publishes a document's rows. The source
//! catalog and the index are copied at each step of the segment's write and
//! opened: the publication is recovered, or runs again.
use super::*;
use crate::pb::node_service_server::NodeService;
use crate::segments::write_steps::{copied_at_each_step, Step};

/// The fixture of a process started over `root`.
fn restarted(root: PathBuf, config: &NodeConfig) -> Fixture {
    let source = DocumentCatalog::open(&root.join("source.redb"), "books").unwrap();
    let config = NodeConfig {
        index_path: Some(root.join("private-target")),
        ..config.clone()
    };
    Fixture {
        source: Arc::new(source),
        target: SegmentCatalog::open(root.join("target")).unwrap(),
        node: NodeServiceImpl::open(config, None).unwrap(),
        root,
    }
}

#[tokio::test]
async fn a_publication_killed_at_any_step_is_recovered_or_runs_again() {
    let fixture = Fixture::new();
    fixture
        .publish_through_node(b"document\0zero", 1, Some(2))
        .await;
    killed_while_publishing(fixture, 3).await;
}

/// The index has no manifest before its first publication.
#[tokio::test]
async fn a_first_publication_killed_at_any_step_is_recovered_or_runs_again() {
    killed_while_publishing(Fixture::new(), 1).await;
}

/// Publish a document of one row, over an index that then holds `rows`.
async fn killed_while_publishing(fixture: Fixture, rows: u64) {
    let (receipt, candidate) = fixture.stage(KEY, 1, Some(1)).await;
    let (node, source) = (fixture.node.clone(), fixture.source.clone());
    let root = fixture.root.clone();
    let copies = tokio::task::spawn_blocking(move || {
        let (published, copies) = copied_at_each_step(&root, || {
            node.publish_document_projection_blocking(&source, INDEX, &candidate)
        });
        published.unwrap();
        copies
    })
    .await
    .unwrap();
    let steps: Vec<Step> = copies.iter().map(|(step, _)| *step).collect();
    assert_eq!(steps, Step::ALL);
    for (step, root) in copies {
        let killed = restarted(root, &fixture.node.config);
        let (node, source) = (killed.node.clone(), killed.source.clone());
        let recovered = tokio::task::spawn_blocking(move || {
            node.recover_document_projection_blocking(&source, INDEX)
        })
        .await
        .unwrap()
        .unwrap_or_else(|refusal| panic!("killed at {step:?}: {refusal}"));
        let sequence = recovered.map_or(0, |decision| decision.accepted_sequence);
        if step == Step::ManifestRenamed {
            assert_eq!(sequence, receipt.accepted_sequence);
        } else {
            assert_eq!(
                sequence,
                receipt.accepted_sequence - 1,
                "killed at {step:?}"
            );
            let again = killed.publish_through_node(KEY, 1, Some(1)).await;
            assert_eq!(again.accepted_sequence, receipt.accepted_sequence);
        }
        let health = killed
            .node
            .health(tonic::Request::new(HealthRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(health.num_vectors, rows, "killed at {step:?}");
    }
}

/// Only the owner's publications write to its index: an append by anyone
/// else is refused before it clears what a publication left.
#[tokio::test]
async fn an_append_without_the_owner_clears_nothing() {
    let fixture = Fixture::new();
    fixture.publish_through_node(KEY, 1, Some(1)).await;
    let root = fixture.node_segments_root();
    let left = SegmentCatalog::segment_dir(&root, "source-left-2-0");
    std::fs::create_dir(&left).unwrap();
    std::fs::write(left.join("documents.bm25"), b"cut short").unwrap();
    let absent = fixture.root.join("absent");
    let refusal = SegmentCatalog::open(&root)
        .unwrap()
        .append(SegmentSource {
            segment_id: "source-left-2-0",
            generation: 2,
            base_label: 1,
            backend_kind: "",
            vector_path: None,
            exact_vector_path: None,
            multi_res_path: None,
            bm25_path: &absent,
            live_docs_path: &absent,
            partition_column: None,
            parents_colocated: false,
        })
        .unwrap_err();
    assert!(refusal.contains("owning source publication"), "{refusal}");
    let bytes = std::fs::read(left.join("documents.bm25")).unwrap();
    assert_eq!(bytes, b"cut short");
}
