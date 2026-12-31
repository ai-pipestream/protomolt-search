//! The document identities that the searches of a process hold count against
//! one limit, from the batch that brings them to the end of the request.

use super::*;
use crate::coordinator::ResultMemory;

const ROWS: u64 = 200;

/// Rows whose document keys are of the largest size: 3.1 MiB in all.
fn large_batch(collapse: bool) -> StreamSearchResponse {
    let mut hits = Vec::new();
    for id in 0..ROWS {
        hits.extend(id.to_le_bytes());
        hits.extend(0.5f32.to_le_bytes());
        if collapse {
            hits.extend(id.to_le_bytes());
        }
    }
    let identities = vec![identity(&[7; 16 * 1024]); ROWS as usize];
    let batch = StreamSearchBatch {
        hits,
        identities,
        ..Default::default()
    };
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Batch(batch)),
    }
}

#[tokio::test(start_paused = true)]
async fn searches_that_hold_too_much_at_once_are_refused_by_name() {
    for collapse in [false, true] {
        let memory = ResultMemory::new(4 << 20);
        let filters = RequestFilters::default();
        let query = StreamQuery {
            request_id: "large-identities",
            vector: &[1.0],
            k: ROWS as u32,
            initial_floor: None,
            filters: &filters,
            collect: Collect::parents_if(collapse),
        };
        let coordinators = [scoped(true), scoped(true), scoped(true)];
        let search = async |coordinator: &CoordinatorServiceImpl| {
            let (mut run, shards) = two_shard_run(query);
            run.fanout.held = memory.hold();
            run.fanout.scope = coordinator.request_scope.clone();
            for (shard, message) in [
                (0, large_batch(collapse)),
                (0, certified_scan(ROWS)),
                (1, certified_scan(0)),
            ] {
                let delivery = (CopyTag::first(shard), Ok(Some(message)));
                shards.replies.send(delivery).await.unwrap();
            }
            run.collect(coordinator).await?;
            run.finish(coordinator).await
        };
        let first = search(&coordinators[0]).await.unwrap();
        assert_eq!(first.hits.len(), ROWS as usize);
        // Its request has the rows until it is answered.
        let held = memory.used();
        assert!((2 << 20..3 << 20).contains(&held), "{held}");
        let refused = search(&coordinators[1]).await.err().unwrap();
        assert_eq!(refused.code(), tonic::Code::ResourceExhausted);
        assert!(refused.message().contains("--result-memory-mib"));
        assert_eq!(memory.used(), held);
        let [answered, rest @ ..] = coordinators;
        drop(answered);
        assert_eq!(memory.used(), 0, "collapse={collapse}");
        assert!(search(&rest[1]).await.is_ok(), "collapse={collapse}");
    }
}
