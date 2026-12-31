//! `SPLIT_SHARD` of a calibrated shard of documents alone, which can have
//! lost its calibration to a restart while its log still names it.

use super::collections::control_for;
use super::*;
use pipestream_search::pb::{ConfigureVectorBackendRequest, HealthResponse};

fn calibration() -> ConfigureVectorBackendRequest {
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &unit_vectors(2_000, DIM, 0xCA11_0001));
    pipestream_search::harness::embedded_backend_request(DIM, BIT_WIDTH, &shift, &scale)
}

async fn add_document(addr: &str, i: usize) {
    let mut request = Request::new(tokio_stream::iter([AddDocumentsRequest {
        text: doc_text(i),
        analysis: Some(body_spec()),
        ..Default::default()
    }]));
    let key = stable_metadata(format!("case-{i}").as_bytes());
    let name = pipestream_search::replication::STABLE_KEYS_METADATA;
    request.metadata_mut().insert_bin(name, key);
    client(addr).await.add_documents(request).await.unwrap();
}

async fn health(addr: &str) -> HealthResponse {
    let health = client(addr).await.health(HealthRequest {}).await;
    health.unwrap().into_inner()
}

/// Open the shard at `index` and serve it.
async fn serve(index: PathBuf) -> (NodeServiceImpl, String) {
    let node = NodeServiceImpl::open(shard_config(index), None).unwrap();
    let (addr, _handle) = serve_node(node.clone()).await;
    (node, addr)
}

/// A shard that got its calibration and then `DOCS` documents, after a
/// restart. An earlier version keeps no image of the empty vector index, and
/// a start without it finds no calibration.
async fn restarted(index: PathBuf, forgets: bool) -> (NodeServiceImpl, String) {
    let (_node, addr) = serve(index.clone()).await;
    let mut shard = client(&addr).await;
    shard.configure_vector_backend(calibration()).await.unwrap();
    for i in 0..DOCS {
        add_document(&addr, i).await;
    }
    shard.flush(FlushRequest {}).await.unwrap();
    if forgets {
        std::fs::remove_file(&index).unwrap();
    }
    let (node, addr) = serve(index).await;
    let fingerprint = health(&addr).await.scoring_fingerprint;
    assert_eq!(fingerprint.is_empty(), forgets);
    (node, addr)
}

/// The children score as their source does, so they have the calibration when
/// the source has it, and only then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_of_documents_alone_splits_with_its_calibration_and_without() {
    for forgets in [false, true] {
        let dir = tempdir(&format!("split-documents-alone-{forgets}"));
        let (node, addr) = restarted(dir.join("shard"), forgets).await;
        let source = health(&addr).await;
        let coordinator = CoordinatorServiceImpl::new(vec![addr.clone()])
            .with_topology_generation(1)
            .with_hot_topology(vec![Some((0, u64::MAX))])
            .unwrap();
        let control = control_for(&dir, "", &coordinator).await;
        let served = ServedShard::configured("s0", node, addr.clone(), Some((0, u64::MAX)));
        let agent = NodeAgent::new(agent_config(&dir, &control, &addr), vec![served]);
        crate::common::fixed_disk(&agent);
        agent.register().await.unwrap();
        assert_eq!(agent.report_all().await.unwrap(), 1);
        reconcile(&control).await;
        add_document(&addr, DOCS).await;
        agent.run_once().await.unwrap();

        let plan = reconcile(&control).await;
        let shards: Vec<_> = plan.replicas.iter().map(|r| r.shard_id.as_str()).collect();
        assert_eq!(shards, ["s0-0", "s0-1"], "the source forgets: {forgets}");
        let mut documents = 0;
        for child in &plan.replicas {
            let health = health(&child.addr).await;
            assert_eq!(health.scoring_fingerprint, source.scoring_fingerprint);
            assert_eq!(health.dim, source.dim);
            documents += health.bm25_docs;
            let again = client(&child.addr)
                .await
                .configure_vector_backend(calibration())
                .await;
            assert_eq!(again.is_ok(), forgets, "{again:?}");
        }
        assert_eq!(documents, DOCS as u64 + 1);
    }
}
