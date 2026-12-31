//! A vector scan that runs while its shards are asked what they hold.
//!
//! A search is answered only when every shard serves the same provider state,
//! so each search asks for it. Waiting for that before the scan starts costs a
//! whole round trip to the farthest shard. The scan needs none of it: once the
//! coordinator has heard from every shard, the two go out together, and the
//! scan's answer counts only when the shards' answers allow it.
//!
//! One thing it does need: whether the shards walk a graph, where walks do not
//! stream. They said so with their last answer, and the scan goes by that.
//! When an answer says otherwise, the scan runs again on the right transport.

use std::future::Future;
use std::pin::pin;

use super::fleet::ShardRead;
use super::*;

impl CoordinatorServiceImpl {
    /// Run `scan` over the shards on the transport that `transport` names for
    /// a fleet that walks a graph or does not, and return what it found with
    /// the rows the fleet holds. `scan` runs beside the read of the shards'
    /// vector backends when the coordinator knows them all, and after it
    /// otherwise. It runs again when a shard's primary did not answer that
    /// read, as what the read says of such a shard decides who is asked, and
    /// when the read names another transport than the shards did before, or lacks
    /// a node below a relay that the scan had rows of. A relay that refused is asked once more without the nodes below it that
    /// `scan` lost.
    pub(in crate::coordinator) async fn scan_checked<T, S>(
        &self,
        transport: impl Fn(bool) -> DenseTransport,
        scan: impl Fn(DenseTransport) -> S,
    ) -> Result<(T, u64), Status>
    where
        S: Future<Output = Result<T, Status>>,
    {
        let Some(expected) = self.expected_transport(&transport) else {
            let fleet = self.search_vector_identity().await?;
            return Ok((scan(transport(fleet.walks)).await?, fleet.rows));
        };
        let mut early = Box::pin(scan(expected));
        let mut found = None;
        let mut reads = {
            let mut reads = pin!(self.read_backends(true, self.request_deadline()));
            tokio::select! {
                // The scan is polled first, so it is under way at once.
                biased;
                answer = &mut early => {
                    found = Some(answer);
                    reads.await?
                }
                reads = &mut reads => reads?,
            }
        };
        if self.scan_may_name_lost_nodes(&reads) {
            if found.is_none() {
                found = Some(early.as_mut().await);
            }
            reads = self.read_without_lost_nodes(reads).await?;
        }
        // A relay may have answered without a node that is away. The scan goes with
        // that answer only if it took no row of the node either.
        if found.is_none() && reads.iter().any(|read| !read.lacks().is_empty()) {
            found = Some(early.as_mut().await);
        }
        let of_the_same = reads.iter().all(|read| self.scanned_without(read));
        // Without a failure, judging the answers records nothing that a
        // dropped run would take with it.
        let by_primaries = reads.iter().all(ShardRead::by_primary);
        if !by_primaries || !of_the_same {
            drop(early);
            self.forget_dropped_run();
            let fleet = self.agreed_identity(reads, true)?;
            return Ok((scan(transport(fleet.walks)).await?, fleet.rows));
        }
        let fleet = self.agreed_identity(reads, true)?;
        let actual = transport(fleet.walks);
        if actual != expected {
            drop(early);
            self.forget_dropped_run();
            return Ok((scan(actual).await?, fleet.rows));
        }
        let answer = match found {
            Some(answer) => answer,
            None => early.await,
        };
        Ok((answer?, fleet.rows))
    }

    /// The transport a scan may start on before the shards are asked, by
    /// what they said last. `None` when that is not known, or when the scan
    /// has to wait for the shards for another reason.
    fn expected_transport(
        &self,
        transport: impl Fn(bool) -> DenseTransport,
    ) -> Option<DenseTransport> {
        if !self.knows_every_shard() {
            return None;
        }
        match self.health.walks(&self.node_addrs) {
            Some(walks) => Some(transport(walks)),
            None => Some(transport(false)).filter(|only| *only == transport(true)),
        }
    }

    /// Whether every shard has said before what it holds, and none failed when it
    /// was last asked. The shares of the common floor come from what the shards
    /// said, and a scan beside a shard that is known to fail would only run twice.
    /// The mark in the fleet's health can stand for longer than that: it waits for
    /// a health probe, which nobody may ever send.
    fn knows_every_shard(&self) -> bool {
        let failing = |addr: &String| self.health.failed_last(addr);
        if self.any_shard_lost() || self.node_addrs.iter().any(failing) {
            return false;
        }
        let rows = self.shard_vector_rows.lock();
        let rows = rows.expect("shard vector row cache poisoned");
        self.node_addrs.iter().all(|addr| rows.contains_key(addr))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::{test_embedding, TEST_MODEL};
    use crate::node::{NodeConfig, NodeServiceImpl};

    const DIM: usize = 16;

    fn shard(offset: u64, rows: usize) -> Arc<NodeServiceImpl> {
        let config = crate::vector::embedded_turbovec_config(4, &[0.0; DIM], &[1.0; DIM]).unwrap();
        let mut index = crate::vector::VectorIndex::from_backend_config(DIM, &config).unwrap();
        index.add(&vec![0.25; rows * DIM], DIM).unwrap();
        let config = NodeConfig {
            slot_offset: offset,
            vector_embedding: test_embedding(DIM),
            ..Default::default()
        };
        Arc::new(NodeServiceImpl::new(Some(index), config))
    }

    /// The rows the fleet holds, which a receipt sets against the parts the
    /// scan reported, are told by a scan after the read and by one beside it.
    #[tokio::test]
    async fn a_search_tells_how_many_rows_the_fleet_holds() {
        for streamed in [false, true] {
            let coordinator =
                CoordinatorServiceImpl::with_local_nodes(vec![shard(0, 3), shard(100, 2)])
                    .with_vector_field("vector", TEST_MODEL)
                    .with_stream_search(streamed);
            for beside in [false, true] {
                assert_eq!(coordinator.knows_every_shard(), beside);
                let request = crate::pb::SearchRequest {
                    field: "vector".into(),
                    embedding_model: TEST_MODEL.into(),
                    k: 1,
                    vector: vec![0.25; DIM],
                    ..Default::default()
                };
                let searched = coordinator.search_with_evidence(request, false, None).await;
                let (_, exec) = searched.unwrap();
                let case = format!("streamed {streamed}, beside {beside}");
                assert_eq!(exec.evidence.rows, 5, "{case}");
            }
        }
    }
}
