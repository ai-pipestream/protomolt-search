//! Copies of a shard with vectors, wanted on a node whose vector settings
//! differ from the shard's: the node takes no copy and never serves one, and
//! takes it once it starts with the shard's settings.

use super::*;
use pipestream_search::pb::{ApplyWalBindingRequest, MappedVectorBinding, VectorEmbedding};
use prost::Message;

/// The model of the nodes of this file (`node_args`).
const MODEL: &str = "multiprocess-unit-vectors";
const ROWS: usize = 8;

/// What node a's rows of s0 hold.
#[derive(Clone, Copy, PartialEq)]
enum Rows {
    /// Documents and their vectors.
    WithVectors,
    /// Documents and their vectors, mapped under field "vector".
    Bound,
    /// Documents only, in a shard with vector settings.
    WordsOnly,
}

/// The plane and node a, which leads s0 with `ROWS` rows of `rows`.
struct Led {
    dir: PathBuf,
    ports: [u16; 4],
    control: ClusterControlClient<tonic::transport::Channel>,
    _held: [held_port::HeldPort; 4],
    _procs: [Proc; 2],
}

async fn a_leads(tag: &str, rows: Rows) -> Led {
    let dir = test_dir(tag);
    let held = [(); 4].map(|_| held_port::hold());
    let ports = held.each_ref().map(|held| held.addr.port());
    let procs = spawn_plane_and_a(&dir, ports, &[]);
    let a_s0 = format!("http://127.0.0.1:{}", ports[3]);
    wait_ready(&format!("127.0.0.1:{}", ports[3])).await;
    let mut control = loop {
        let plane = format!("http://127.0.0.1:{}", ports[0]);
        if let Ok(client) = ClusterControlClient::connect(plane).await {
            break client;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    plan_until(&mut control, 15, "a reports s0", |plan| {
        copy_of(plan, "a", ShardReplicaRole::Replica).is_some()
    })
    .await;
    let request = ForcePromoteReplicaRequest {
        shard_id: "s0".into(),
        node_id: "a".into(),
        accept_record_loss: true,
        ..Default::default()
    };
    control.force_promote_replica(request).await.unwrap();
    let mut client = NodeServiceClient::connect(a_s0).await.unwrap();
    let (zero, one) = common::fit_calibration(DIM, BIT_WIDTH, &unit_vectors(256, DIM, 0xCA1));
    let backend = pipestream_search::harness::embedded_backend_request(DIM, BIT_WIDTH, &zero, &one);
    let deadline = Instant::now() + Duration::from_secs(10);
    while let Err(status) = client.configure_vector_backend(backend.clone()).await {
        assert!(Instant::now() < deadline, "a never took writes: {status:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if rows == Rows::Bound {
        client.apply_wal_binding(binding()).await.unwrap();
    }
    let first_row = documents_when_open(&mut client).await;
    if rows != Rows::WordsOnly {
        let vectors =
            AddVectorsRequest::vectors_only(unit_vectors(ROWS, DIM, 7), DIM as u32, MODEL);
        let request = tokio_stream::iter([vectors.beside(first_row)]);
        client.add_vectors(request).await.unwrap();
    }
    client.flush(FlushRequest {}).await.unwrap();
    Led {
        dir,
        ports,
        control,
        _held: held,
        _procs: procs,
    }
}

/// Add `ROWS` documents once the shard takes writes; the first one's row.
async fn documents_when_open(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
) -> Option<pipestream_search::pb::RowRef> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let documents = (0..ROWS).map(|row| AddDocumentsRequest {
            text: format!("row {row} of the copies"),
            analysis: Some(pipestream_search::analyzer::body_spec()),
            ..Default::default()
        });
        let documents: Vec<_> = documents.collect();
        match client.add_documents(tokio_stream::iter(documents)).await {
            Ok(added) => return added.into_inner().first_row,
            Err(status) => assert!(Instant::now() < deadline, "no writes: {status:?}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A mapped binding of field "vector" under the model of this file.
fn binding() -> ApplyWalBindingRequest {
    let fingerprint = "a".repeat(64);
    let vector = MappedVectorBinding {
        format_version: 2,
        field: "vector".into(),
        source_path: "embedding".into(),
        declared_dimensions: DIM as u32,
        plan_fingerprint: fingerprint.clone(),
        embedding: Some(VectorEmbedding::dot_product(MODEL, DIM as u32)),
    };
    ApplyWalBindingRequest {
        plan_fingerprint: fingerprint,
        body_path: "body".into(),
        vector_binding: vector.encode_to_vec(),
        ..Default::default()
    }
}

/// Node b's flags with `flag` set to `value`.
fn b_with(led: &Led, flag: &str, value: &str) -> Vec<String> {
    let set = |arg: String| match arg.starts_with(&format!("{flag}=")) {
        true => format!("{flag}={value}"),
        false => arg,
    };
    member_b(&led.dir, led.ports).into_iter().map(set).collect()
}

/// b's copy of s0 in the plan: whether it is ready, and why it is closed.
async fn b_copy(led: &mut Led) -> Option<(bool, String)> {
    let plan = plan(&mut led.control).await;
    let copy = plan
        .replicas
        .into_iter()
        .find(|it| it.shard_id == "s0" && it.node_id == "b");
    copy.map(|it| (it.ready, it.closed))
}

/// Watch b's copy for `secs`: it must never be ready.
async fn never_ready(led: &mut Led, secs: u64, why: &str) {
    let until = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < until {
        let copy = b_copy(led).await;
        assert!(!copy.as_ref().is_some_and(|it| it.0), "{why}: {copy:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// b's copy becomes ready with all rows.
async fn takes_its_copy(led: &mut Led) {
    plan_until(&mut led.control, 20, "b takes its copy", |plan| {
        let mut copies = plan.replicas.iter();
        let copy = copies.find(|it| it.shard_id == "s0" && it.node_id == "b");
        copy.is_some_and(|it| it.ready && it.rows == ROWS as u64)
    })
    .await;
}

/// A node whose vector field has another name than the mapped shard's binding
/// never serves a copy of it, as it would refuse every vector read of the
/// shard; started again with the binding's field, it takes the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_of_another_vector_field_serves_no_copy_of_a_mapped_shard() {
    let mut led = a_leads("copy-of-another-field", Rows::Bound).await;
    let wrong = Proc::spawn(&b_with(&led, "--vector-field", "other"));
    never_ready(&mut led, 6, "b serves a copy under another field").await;
    wrong.terminate();
    let _b = Proc::spawn(&member_b(&led.dir, led.ports));
    takes_its_copy(&mut led).await;
    let _ = std::fs::remove_dir_all(&led.dir);
}

/// A node started with another model than the shard's vectors takes no copy,
/// and takes it once it is started again with the shard's model.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_started_again_with_the_right_model_takes_its_copy() {
    let mut led = a_leads("copy-after-right-model", Rows::WithVectors).await;
    let wrong = Proc::spawn(&b_with(&led, "--vector-embedding-model", "model-b"));
    never_ready(&mut led, 4, "b serves a copy under another model").await;
    let closed = b_copy(&mut led).await.map(|it| it.1).unwrap_or_default();
    assert!(closed.is_empty(), "b's copy is closed: {closed}");
    wrong.terminate();
    let _b = Proc::spawn(&member_b(&led.dir, led.ports));
    takes_its_copy(&mut led).await;
    let _ = std::fs::remove_dir_all(&led.dir);
}

/// A node of another model takes a copy of a shard with vector settings and
/// words only: no vector of it came from any model.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_of_another_model_takes_a_copy_of_words_only() {
    let mut led = a_leads("copy-of-words-only", Rows::WordsOnly).await;
    let _b = Proc::spawn(&b_with(&led, "--vector-embedding-model", "model-b"));
    takes_its_copy(&mut led).await;
    let _ = std::fs::remove_dir_all(&led.dir);
}

/// A copy whose node starts again under another vector field than the mapped
/// shard's binding is closed and named, so it cannot take the shard over and
/// refuse its vector reads; under the binding's field it is ready again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_started_again_under_another_vector_field_is_closed() {
    let mut led = a_leads("copy-later-another-field", Rows::Bound).await;
    let right = Proc::spawn(&member_b(&led.dir, led.ports));
    takes_its_copy(&mut led).await;
    right.terminate();
    let wrong = Proc::spawn(&b_with(&led, "--vector-field", "other"));
    plan_until(&mut led.control, 20, "b's copy is closed", |plan| {
        let mut copies = plan.replicas.iter();
        let copy = copies.find(|it| it.shard_id == "s0" && it.node_id == "b");
        copy.is_some_and(|it| !it.ready && it.closed.contains("vector field \"vector\""))
    })
    .await;
    wrong.terminate();
    let _b = Proc::spawn(&member_b(&led.dir, led.ports));
    takes_its_copy(&mut led).await;
    let _ = std::fs::remove_dir_all(&led.dir);
}
