//! Requests that read a whole shard leave the runtime's threads to the
//! requests that do not.

use std::future::Future;
use std::sync::mpsc::channel;
use std::time::Duration;

use super::*;
use crate::pb::node_service_server::NodeService as _;

/// How long the shard stays locked when nothing on the runtime can say that
/// it still runs.
const STUCK: Duration = Duration::from_secs(5);

/// Run `call` on this one-thread runtime while the shard is locked, and check
/// that another task runs before the lock is gone: it is what releases it.
async fn leaves_the_runtime_free<T, F>(node: &NodeServiceImpl, name: &str, call: F)
where
    T: Send + 'static,
    F: Future<Output = Result<T, Status>> + Send + 'static,
{
    let state = Arc::clone(&node.state);
    let (locked, is_locked) = channel();
    let (ran, another_ran) = channel();
    let holder = std::thread::spawn(move || {
        let _held = write_shard(&state);
        locked.send(()).unwrap();
        another_ran.recv_timeout(STUCK).is_ok()
    });
    is_locked.recv().unwrap();
    let call = tokio::spawn(call);
    tokio::task::yield_now().await;
    let _ = ran.send(());
    let _answer = call.await.unwrap();
    assert!(holder.join().unwrap(), "{name} kept the runtime's thread");
}

#[tokio::test]
async fn a_request_that_reads_the_whole_shard_leaves_the_runtime_to_others() {
    let node = NodeServiceImpl::new(None, NodeConfig::default());
    macro_rules! check {
        ($($call:ident),+) => {$({
            let service = node.clone();
            let call = async move { service.$call(Request::new(Default::default())).await };
            leaves_the_runtime_free(&node, stringify!($call), call).await;
        })+};
    }
    check!(
        resolve_filter_bitmap,
        resolve_lexical_bitmap,
        resolve_vector_bitmap,
        aggregate_shard,
        quantile_counts
    );
}
