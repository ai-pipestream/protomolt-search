//! A clustered vector backend that was given rows before they were recorded,
//! as while a fleet is loaded: searches leave those rows out and go on.

use super::clustered_generation::stored_shard_spec;
use super::clustered_loss::clustered_service;
use super::*;
use common::faulty_node::{serve_faulty_in_process, Faults};
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::harness::{sealed_backend_rows, TEST_MODEL};
use pipestream_search::link::NodeLink;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{ClusterHealthRequest, QueryStatus};

/// How many of shard 1's rows are there, and recorded, from the start.
const RECORDED: usize = SHARD_DOCS / 2;

/// The last row's own vector, so the best rows are not recorded ones.
fn vector_of_the_last_row() -> Vec<f32> {
    fleet_corpus()[(N_DOCS - 1) * DIM..].to_vec()
}

fn search(k: usize) -> SearchRequest {
    SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: vector_of_the_last_row(),
        k: k as u32,
        allow_partial_results: Some(false),
        ..Default::default()
    }
}

/// Two shards, each on disk and with a log. Shard 1 has only the rows that
/// are recorded, and the others are still to be written to it.
struct Fleet {
    links: [NodeLink; 2],
    /// What happens before the calls that shard 1 gets.
    faults: Faults,
    documents: Vec<AddDocumentsRequest>,
    vectors: Vec<f32>,
    _handles: [ShardGuard; 2],
    _dir: dir::TestDir,
}

const ADDRS: [&str; 2] = ["in-process://shard-0", "in-process://shard-1"];

impl Fleet {
    async fn start(tag: &str) -> Self {
        let dir = dir::tempdir(tag);
        let start = |spec: ShardSpec, faults: Faults| async move {
            let node = NodeServiceImpl::new(None, spec.config.clone());
            let (link, handle) = serve_faulty_in_process(node, faults);
            load_linked_shard(link.clone(), spec).await;
            (link, handle.into())
        };
        let (first, first_guard) = start(stored_shard_spec(0, &dir), Faults::default()).await;
        let mut spec = stored_shard_spec(1, &dir);
        let documents = spec.docs.split_off(RECORDED);
        let vectors = spec.vectors.split_off(RECORDED * DIM);
        let faults = Faults::default();
        let (second, second_guard) = start(spec, faults.clone()).await;
        Self {
            links: [first, second],
            faults,
            documents,
            vectors,
            _handles: [first_guard, second_guard],
            _dir: dir,
        }
    }

    fn embedded(&self) -> CoordinatorServiceImpl {
        let coordinator = CoordinatorServiceImpl::new(ADDRS.map(String::from).to_vec())
            .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default());
        let links = ADDRS.into_iter().zip(&self.links);
        links.fold(coordinator, |over, (addr, link)| {
            over.with_link(addr, link.clone())
        })
    }

    /// A backend that holds every row, with the rows sealed now as its record.
    async fn clustered(&self) -> CoordinatorServiceImpl {
        let built_from = sealed_backend_rows(self.links.to_vec()).await;
        self.embedded().with_clustered_turbovec(
            ClusteredTurboVecBackend::in_process(clustered_service().await),
            "vector",
            pipestream_search::harness::embedding(TEST_MODEL, DIM),
            built_from,
        )
    }

    /// Writes the rows that are left to shard 1 and seals them.
    fn write_the_rest(&mut self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let documents = std::mem::take(&mut self.documents);
        let vectors = std::mem::take(&mut self.vectors);
        let mut node = self.links[1].clone();
        async move {
            add_documents(&mut node, documents).await;
            add_vectors(&mut node, vectors).await;
            node.flush(FlushRequest {}).await.unwrap();
        }
    }
}

async fn add_documents(node: &mut NodeLink, documents: Vec<AddDocumentsRequest>) {
    let documents = tokio_stream::iter(documents);
    node.add_documents(documents).await.unwrap();
}

async fn add_vectors(node: &mut NodeLink, vectors: Vec<f32>) {
    let vectors = AddVectorsRequest::vectors_only(vectors, DIM as u32, TEST_MODEL);
    let vectors = tokio_stream::iter([vectors]);
    pipestream_search::harness::add_vectors(node, vectors)
        .await
        .unwrap();
}

async fn found(
    coordinator: &CoordinatorServiceImpl,
    k: usize,
) -> Result<Vec<(u64, u32)>, tonic::Status> {
    let answer = coordinator.search(Request::new(search(k))).await?;
    let hits = answer.into_inner().hits.into_iter();
    Ok(hits
        .map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect())
}

/// The kinds of search that are asked while shard 1 has rows that are not
/// recorded.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Vector,
    DenseQuery,
    BoostedQuery,
    Hybrid(FusionMode),
}

const KINDS: [Kind; 5] = [
    Kind::Vector,
    Kind::DenseQuery,
    Kind::BoostedQuery,
    Kind::Hybrid(FusionMode::GlobalRank),
    Kind::Hybrid(FusionMode::ScoreBlend),
];

impl Kind {
    /// The rows that have a vector score, in the order of their ids.
    async fn ask(self, coordinator: &CoordinatorServiceImpl) -> Result<Vec<u64>, tonic::Status> {
        let mut ids = match self {
            Self::Vector => {
                let found = found(coordinator, N_DOCS).await?;
                found.into_iter().map(|(id, _)| id).collect()
            }
            Self::DenseQuery => queried(coordinator).await?,
            Self::BoostedQuery => boosted(coordinator).await?,
            Self::Hybrid(mode) => hybrid(coordinator, mode).await?,
        };
        ids.sort_unstable();
        Ok(ids)
    }
}

async fn queried(coordinator: &CoordinatorServiceImpl) -> Result<Vec<u64>, tonic::Status> {
    let request = QueryRequest {
        k: N_DOCS as u32,
        selection: Some(common::dense_selection(
            "dense",
            vector_of_the_last_row(),
            DenseExecutionMode::Balanced as i32,
            DensePrecisionRequest::Quantized as i32,
        )),
        ..Default::default()
    };
    let answer = coordinator.query(Request::new(request)).await?.into_inner();
    assert_eq!(answer.status, QueryStatus::Success as i32);
    Ok(answer.hits.iter().map(|hit| hit.doc_id).collect())
}

/// The rows that a search by words finds and that have a vector score too.
async fn boosted(coordinator: &CoordinatorServiceImpl) -> Result<Vec<u64>, tonic::Status> {
    let vector = vector_of_the_last_row();
    let request = QueryRequest {
        k: N_DOCS as u32,
        selection: Some(lexical_leaf("words", "zebra")),
        boosts: vec![common::dense_boost("boost", "vector", vector, 0)],
        ..Default::default()
    };
    let answer = coordinator.query(Request::new(request)).await?;
    let hits = answer.into_inner().hits.into_iter();
    let scored = hits.filter(|hit| {
        let mut signals = hit.signals.iter();
        signals.any(|signal| signal.id == "boost" && signal.score != 0.0)
    });
    Ok(scored.map(|hit| hit.doc_id).collect())
}

async fn hybrid(
    coordinator: &CoordinatorServiceImpl,
    mode: FusionMode,
) -> Result<Vec<u64>, tonic::Status> {
    let request = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        text: "zebra".into(),
        vector: vector_of_the_last_row(),
        k: N_DOCS as u32,
        legs: Some(HybridLegOptions {
            fusion_mode: mode as i32,
            leg_k: N_DOCS as u32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let answer = coordinator.hybrid_search(Request::new(request)).await?;
    let answer = answer.into_inner();
    assert_eq!(answer.status, QueryStatus::Success as i32, "{mode:?}");
    let scored = answer.hits.iter().filter(|hit| hit.vector_rank.is_some());
    Ok(scored.map(|hit| hit.doc_id).collect())
}

/// How many rows the backend holds, and how many are recorded.
async fn held_and_recorded(coordinator: &CoordinatorServiceImpl) -> (u64, u64) {
    let request = Request::new(ClusterHealthRequest::default());
    let health = coordinator.cluster_health(request).await.unwrap();
    let backend = health.into_inner().clustered_vector.unwrap();
    (backend.rows, backend.recorded_rows)
}

/// What each kind of search answers from the recorded rows.
async fn answers(coordinator: &CoordinatorServiceImpl) -> Vec<Vec<u64>> {
    let mut answers = Vec::new();
    for kind in KINDS {
        let answer = kind.ask(coordinator).await;
        answers.push(answer.unwrap_or_else(|error| panic!("{kind:?}: {error}")));
    }
    answers
}

/// The backend holds every row from the start. Shard 1 is given the rows that
/// are not recorded one at a time: its document, then its vector, then the
/// row is sealed. After each of these every kind of search finds the recorded
/// rows and no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn searches_go_on_over_rows_newer_than_the_record() {
    let mut fleet = Fleet::start("ahead").await;
    let recorded = found(&fleet.embedded(), N_DOCS).await.unwrap();
    let recorded_rows = SHARD_DOCS + RECORDED;
    assert_eq!(recorded.len(), recorded_rows);
    let coordinator = fleet.clustered().await;
    let counts = (N_DOCS as u64, recorded_rows as u64);
    assert_eq!(held_and_recorded(&coordinator).await, counts);
    let before = answers(&coordinator).await;
    assert_eq!(before, answers(&fleet.embedded()).await);
    assert!(before.iter().all(|ids| !ids.is_empty()));

    let documents = std::mem::take(&mut fleet.documents);
    let vectors = std::mem::take(&mut fleet.vectors);
    let node = &mut fleet.links[1].clone();
    for (document, vector) in documents.into_iter().zip(vectors.chunks(DIM)) {
        add_documents(node, vec![document]).await;
        assert_eq!(answers(&coordinator).await, before);
        add_vectors(node, vector.to_vec()).await;
        assert_eq!(answers(&coordinator).await, before);
        node.flush(FlushRequest {}).await.unwrap();
        assert_eq!(answers(&coordinator).await, before);
        assert_eq!(found(&coordinator, N_DOCS).await.unwrap(), recorded);
        assert_eq!(found(&coordinator, 3).await.unwrap(), recorded[..3]);
    }
    assert_eq!(held_and_recorded(&coordinator).await, counts);

    // Recorded anew, the rows are found.
    let coordinator = fleet.clustered().await;
    let all = N_DOCS as u64;
    assert_eq!(held_and_recorded(&coordinator).await, (all, all));
    let whole = found(&coordinator, N_DOCS).await.unwrap();
    assert_eq!(whole.len(), N_DOCS);
    assert_eq!(whole, found(&fleet.embedded(), N_DOCS).await.unwrap());
}

/// The rows that are not recorded are written before one call that shard 1
/// gets, for each of the calls in turn. A `Query` promises an answer from one
/// state of the data, so it may be refused because a write came between its
/// calls, whatever holds the vectors. That is all the rows may do: once they
/// are there, the same search answers from the recorded rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_between_the_calls_of_a_search_refuses_at_most_that_search() {
    for (at, kind) in KINDS.into_iter().enumerate() {
        let mut passed = 0;
        loop {
            let mut fleet = Fleet::start(&format!("ahead-{at}-{passed}")).await;
            let coordinator = fleet.clustered().await;
            let recorded = kind.ask(&fleet.embedded()).await.unwrap();
            let write = fleet.write_the_rest();
            fleet.faults.change_after_any(passed, write);
            let answer = kind.ask(&coordinator).await;
            let written = fleet.faults.changed();
            let case = format!("{kind:?}, written before call {passed}: {written}");
            match answer {
                Ok(ids) => assert_eq!(ids, recorded, "{case}"),
                Err(refused) => {
                    let query = matches!(kind, Kind::DenseQuery | Kind::BoostedQuery);
                    assert!(written && query, "{case}: {refused}");
                    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{case}");
                    let named = ["query data changed during execution", "stale stats epoch"];
                    let mut named = named.iter();
                    let moved = named.any(|reason| refused.message().contains(reason));
                    assert!(moved, "{case}: {refused}");
                    let again = kind.ask(&coordinator).await;
                    assert_eq!(again.unwrap(), recorded, "{case}");
                }
            }
            if !written {
                break;
            }
            passed += 1;
        }
        assert!(passed > 1, "{kind:?} asked shard 1 {passed} times");
    }
}

/// Whether an FP32 scan reads every row of the shards that are left is told by
/// the rows a shard reaches over: a document behind a vector without one makes
/// them one more than its vectors or its documents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exhaustive_fp32_query_sees_the_row_without_a_vector_of_a_shard_that_is_left() {
    use pipestream_search::pb::{DenseExecutionMode, DensePrecisionRequest};
    let fleet = Fleet::start("ahead-fp32").await;
    let lost = Faults::default();
    lost.take_down(tonic::Code::Unavailable);
    let node = NodeServiceImpl::new(None, Default::default());
    let (link, _guard) = serve_faulty_in_process(node, lost);
    let coordinator = fleet.clustered().await.with_link(ADDRS[0], link);
    let ask = || {
        let request = QueryRequest {
            k: N_DOCS as u32,
            selection: Some(common::dense_selection(
                "vec",
                vector_of_the_last_row(),
                DenseExecutionMode::Exhaustive as i32,
                DensePrecisionRequest::Fp32 as i32,
            )),
            allow_partial_results: Some(true),
            ..Default::default()
        };
        coordinator.query(Request::new(request))
    };
    let left = ask().await.unwrap().into_inner();
    assert_eq!(left.status, QueryStatus::Warn as i32);
    assert_eq!(left.hits.len(), RECORDED);
    let mut node = fleet.links[1].clone();
    add_vectors(&mut node, fleet.vectors[..DIM].to_vec()).await;
    add_documents(&mut node, fleet.documents[..1].to_vec()).await;
    let refused = ask().await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    let reason = format!(
        "holds {} rows but the shard holds {}",
        RECORDED + 1,
        RECORDED + 2
    );
    assert!(refused.message().contains(&reason), "{refused}");
}
