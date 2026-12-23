//! The query path of an unoptimized build fits the stack a thread gets by
//! default. The query runs on a thread that sets that size itself, so a
//! test run that raises `RUST_MIN_STACK` still fails when the path
//! outgrows it: the process aborts, naming the thread.

use super::*;

/// What a spawned thread and a tokio worker get when nothing sets a
/// stack size.
const DEFAULT_THREAD_STACK: usize = 2 * 1024 * 1024;

#[test]
fn queries_through_a_hot_topology_fit_the_default_thread_stack() {
    on_the_default_thread_stack(queries);
}

/// Drives `work` to completion on a thread with the default stack.
pub(crate) fn on_the_default_thread_stack<F>(work: fn() -> F)
where
    F: std::future::Future<Output = ()> + 'static,
{
    let worker = std::thread::Builder::new()
        .name("query-on-the-default-thread-stack".into())
        .stack_size(DEFAULT_THREAD_STACK)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(work())
        })
        .unwrap();
    if let Err(panic) = worker.join() {
        std::panic::resume_unwind(panic);
    }
}

/// A hot topology serves each query from its snapshot, as a nested call,
/// and a lexical leaf runs as a nested BM25 search: the deepest paths.
async fn queries() {
    let nodes = start_fleet_nodes(false).await;
    let hot = CoordinatorServiceImpl::new(nodes.addrs.clone())
        .with_bm25(Some(nodes.analysis.clone()), Default::default())
        .with_hot_topology(vec![None; nodes.addrs.len()])
        .unwrap();
    let hybrid = Some(selection_score_strategy::Strategy::Rrf(RrfScore::default()));
    let selections = [
        lexical_leaf("lex", "zebra"),
        composite(
            SelectionOperator::And,
            vec![
                lexical_leaf("lex", "zebra"),
                cel_filter("recent", "year >= 2"),
            ],
            None,
        ),
        dense_leaf("vec", &nodes.qvec),
        composite(
            SelectionOperator::Or,
            vec![dense_leaf("vec", &nodes.qvec), lexical_leaf("lex", "zebra")],
            hybrid,
        ),
    ];
    for selection in selections {
        let request = QueryRequest {
            request_id: "default-stack".into(),
            k: 4,
            selection: Some(selection),
            ..Default::default()
        };
        let response = query(&hot, request).await.unwrap();
        assert!(!response.hits.is_empty());
    }
}
