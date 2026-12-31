//! Searches that score exact vectors over more shards than there are lanes
//! to score them on. A shard that waited for others while it has a lane would
//! hold them all up, because they need the lane first.

use super::*;

const SHARDS: usize = 3;
/// A stream of all of them is 98 messages of 4,096 rows, more than a channel
/// of 64 and the connection take before the reader does.
const ROWS: usize = 400_000;
/// Bounds searches and writes that end by themselves in seconds, so that a
/// wait without an end fails the test.
const ANSWERS: std::time::Duration = std::time::Duration::from_secs(180);

type Shards = Vec<Arc<crate::node::NodeServiceImpl>>;

fn shards_with_one_lane() -> (Shards, CoordinatorServiceImpl) {
    let shard = |shard| {
        let config = crate::node::NodeConfig {
            vector_field: "semantic".into(),
            slot_offset: (shard * ROWS) as u64,
            facet_fields: vec!["audience".into()],
            rerank_parallel: 1,
            ..crate::harness::stated_embedding("test-model", 16)
        };
        node_of(config, false, ROWS as u32, ROWS, 1)
    };
    let shards: Shards = (0..SHARDS).map(shard).collect();
    let coordinator = CoordinatorServiceImpl::with_local_nodes(shards.clone()).with_bm25(
        Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
        Default::default(),
    );
    (shards, coordinator)
}

/// A dense search over FP32 rows: all of them, or those of a wider first pass.
fn dense(mode: DenseExecutionMode) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "dense".into(),
            query: Some(search_query::Query::Dense(DenseQuery {
                field: "semantic".into(),
                embedding_model: crate::harness::TEST_MODEL.into(),
                vector: vec![0.25; 16],
                execution_mode: mode as i32,
                precision: DensePrecisionRequest::Fp32 as i32,
                ..Default::default()
            })),
        })),
    }
}

fn request(selection: SelectionQuery) -> QueryRequest {
    QueryRequest {
        k: 4,
        selection: Some(selection),
        ..Default::default()
    }
}

/// Every kind of search that takes a lane on its shards, with the way it runs.
fn searches() -> [(&'static str, QueryRequest); 4] {
    let every_row = || dense(DenseExecutionMode::Exhaustive);
    let boolean = SelectionQuery {
        node: Some(selection_query::Node::Boolean(BooleanQuery {
            must: vec![every_row()],
            ..Default::default()
        })),
    };
    let documents = QueryRequest {
        collapse: Some(CollapseSpec {
            column: "parent_id".into(),
            ..Default::default()
        }),
        ..request(every_row())
    };
    let best = dense(DenseExecutionMode::Balanced);
    [
        ("search:fp32_scan", request(every_row())),
        ("search:fp32_scan+collapse", documents),
        ("search:fp32_pool", request(best)),
        ("boolean:bitmap", request(boolean)),
    ]
}

fn may_search_all() -> AccessDecision {
    let mut decision = access("semantic", FieldAction::Use);
    decision.document_visibility = None;
    let permissions = decision.field_permissions.as_mut().unwrap();
    permissions.grants.push(FieldGrant {
        field: "parent_id".into(),
        actions: vec![FieldAction::Use as i32, FieldAction::Disclose as i32],
    });
    decision
}

/// Run the searches side by side.
async fn assert_all_answered(
    coordinator: &CoordinatorServiceImpl,
    access: Option<&AccessDecision>,
    streamed: bool,
) {
    let coordinator = coordinator
        .clone()
        .with_stream_search(streamed)
        .for_access(access, "query")
        .unwrap();
    assert_eq!(coordinator.scoped_vector_scan(), access.is_some());
    let search = |(kind, request)| {
        let coordinator = &coordinator;
        Box::pin(async move {
            let search = coordinator.execute_query(request, access, None);
            let answer = tokio::time::timeout(ANSWERS, search).await;
            let which = format!("{kind}, streamed {streamed}, scoped {}", access.is_some());
            let answer = answer.unwrap_or_else(|_| panic!("{which}: no answer"));
            let answer = answer.unwrap_or_else(|error| panic!("{which}: {error}"));
            assert_eq!(answer.executed, kind, "{which}");
            assert_eq!(answer.status, QueryStatus::Success as i32, "{which}");
            assert_eq!(answer.hits.len(), 4, "{which}");
        })
    };
    let mut answers: Vec<_> = searches().into_iter().map(search).collect();
    crate::analyzer::join_all(&mut answers).await;
}

/// The shards share one lane, so each waits for the others. A scoped stream
/// also reads no rows before every shard has begun.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_lane_answers_every_kind_of_exact_search_over_many_shards() {
    let (_, coordinator) = shards_with_one_lane();
    for streamed in [false, true] {
        for access in [None, Some(&may_search_all())] {
            assert_all_answered(&coordinator, access, streamed).await;
        }
    }
}

/// A client takes one message of its exact scan and reads no more. The scan
/// ends all the same, so the write that waits for it goes through, and exact
/// searches of every shard find the lane free and no writer before them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unread_scan_with_a_write_behind_it_holds_up_no_exact_search() {
    let (shards, coordinator) = shards_with_one_lane();
    let (requests, leg) = tokio::sync::mpsc::channel(1);
    let start = StartStreamSearch {
        vector_field: "semantic".into(),
        embedding_model: crate::harness::TEST_MODEL.into(),
        request_id: "unread".into(),
        vector: vec![0.25; 16],
        exact_fp32_scan: true,
        ..Default::default()
    };
    let start = StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(start)),
    };
    requests.send(start).await.unwrap();
    let mut unread = crate::link::NodeLink::local(Arc::clone(&shards[0]))
        .stream_search(tokio_stream::wrappers::ReceiverStream::new(leg))
        .await
        .unwrap()
        .into_inner();
    let first = unread.message().await.unwrap().expect("a first batch");
    assert!(matches!(
        first.payload,
        Some(stream_search_response::Payload::Batch(_))
    ));
    let shard = Arc::clone(&shards[0]);
    let mut write = tokio::spawn(async move {
        let delete = DeleteDocumentsRequest {
            doc_ids: vec![1],
            ..Default::default()
        };
        shard.delete_documents(Request::new(delete)).await
    });
    if let Ok(written) = tokio::time::timeout(ANSWERS, &mut write).await {
        written.unwrap().unwrap();
    } else {
        drop(unread);
        panic!("the write waits for the reader");
    }
    assert_all_answered(&coordinator, None, true).await;
    drop(unread);
}
