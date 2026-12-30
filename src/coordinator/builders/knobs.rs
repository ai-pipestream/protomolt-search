//! Live and fixed diagnostic knobs, fan-out limits, and shard layout diagnostics.

use super::*;
use crate::diagnostics::FixedKnob;
use crate::pb::KnobKind;

/// The live knobs of a new coordinator.
pub(super) fn defaults() -> Arc<crate::diagnostics::Knobs> {
    Arc::new(crate::diagnostics::Knobs::coordinator(
        "coordinator",
        crate::diagnostics::CoordinatorKnobValues {
            max_k: DEFAULT_MAX_K,
            hedge_delay_ms: 0,
            shard_pruning: true,
            signal_batch: DEFAULT_SIGNAL_BATCH,
        },
        Vec::new(),
    ))
}

impl CoordinatorServiceImpl {
    /// Builders run before the coordinator is shared, so a knob change
    /// at build time replaces the set; the live values carry over.
    pub(in crate::coordinator) fn rebuild_knobs(
        &mut self,
        max_k: u32,
        hedge_delay: Option<Duration>,
        shard_pruning: bool,
        signal_batch: u32,
    ) {
        self.knobs = Arc::new(crate::diagnostics::Knobs::coordinator(
            self.knobs.process().to_string(),
            crate::diagnostics::CoordinatorKnobValues {
                max_k,
                hedge_delay_ms: hedge_delay.map_or(0, |d| d.as_millis() as u64),
                shard_pruning,
                signal_batch,
            },
            Vec::new(),
        ));
    }

    /// The read-at-startup settings listed beside the live knobs.
    pub(in crate::coordinator) fn refresh_fixed_knobs(&self) {
        let mut fixed = vec![
            FixedKnob {
                name: "collection",
                kind: KnobKind::String,
                value: self.collection.clone(),
                description: "The collection this coordinator serves.",
            },
            FixedKnob {
                name: "nodes",
                kind: KnobKind::Int,
                value: self.node_addrs.len().to_string(),
                description: "Shard nodes in the construction-time shard map.",
            },
            FixedKnob {
                name: "replicas",
                kind: KnobKind::Int,
                value: self
                    .replica_addrs
                    .iter()
                    .filter(|r| r.is_some())
                    .count()
                    .to_string(),
                description: "Shards with a replica configured.",
            },
            FixedKnob {
                name: "stream_search",
                kind: KnobKind::Bool,
                value: self.stream_search.to_string(),
                description: "Vector legs over the streaming shard search (--stream-search).",
            },
            FixedKnob {
                name: "stream_hnsw",
                kind: KnobKind::Bool,
                value: self.stream_hnsw.to_string(),
                description: "HNSW walks over the streaming shard search too (--stream-hnsw).",
            },
            FixedKnob {
                name: "bm25_stream",
                kind: KnobKind::Bool,
                value: self.bm25_stream.to_string(),
                description: "Lexical legs over the streaming BM25 query (--bm25-stream).",
            },
            FixedKnob {
                name: "allow_partial_results",
                kind: KnobKind::Bool,
                value: self.allow_partial_results.to_string(),
                description: "A shard that cannot answer leaves a WARN answer, not a failed \
                              query, unless the request says otherwise (--allow-partial-results).",
            },
            FixedKnob {
                name: "dense_execution_policy",
                kind: KnobKind::Bool,
                value: self.dense_execution_policy.current().is_some().to_string(),
                description: "A dense execution policy is installed (--dense-execution-policy).",
            },
        ];
        fixed.extend(self.limit_knobs());
        self.knobs.set_fixed(fixed);
    }

    /// What a search may take: memory and time.
    fn limit_knobs(&self) -> [FixedKnob; 5] {
        [
            FixedKnob {
                name: "result_memory_bytes",
                kind: KnobKind::Int,
                value: self.result_memory.limit().to_string(),
                description: "Identities and texts that streamed searches hold together \
                              (--result-memory-mib).",
            },
            FixedKnob {
                name: "max_rerank_bytes",
                kind: KnobKind::Int,
                value: self.max_rerank_bytes.to_string(),
                description: "Largest exact-rerank pool in FP32 bytes (--max-rerank-bytes).",
            },
            FixedKnob {
                name: "shard_timeout_ms",
                kind: KnobKind::Int,
                value: self.limits.shard_timeout.as_millis().to_string(),
                description: "Safety timeout on one shard's part of a query (--shard-timeout-ms).",
            },
            FixedKnob {
                name: "query_timeout_ms",
                kind: KnobKind::Int,
                value: self.limits.query_timeout.as_millis().to_string(),
                description: "Safety timeout on a whole query (--query-timeout-ms).",
            },
            FixedKnob {
                name: "version_check_timeout_ms",
                kind: KnobKind::Int,
                value: self.limits.version_check_timeout.as_millis().to_string(),
                description: "Wait on a shard that a search needs only for its counts \
                              (--version-check-timeout-ms).",
            },
        ]
    }

    /// The knobs this coordinator reads at request time.
    pub fn knobs(&self) -> &Arc<crate::diagnostics::Knobs> {
        &self.knobs
    }

    /// Collect layout diagnostics across shard nodes: in-process nodes answer
    /// directly and remote ones via `DiagnosticsService`, recording RPC errors
    /// on unserved entries.
    pub async fn shard_diagnostics(
        &self,
        only: Option<u32>,
    ) -> Vec<crate::pb::ShardLayoutDiagnostics> {
        let mut out = Vec::new();
        for (shard, addr) in self.node_addrs.iter().enumerate() {
            let shard = shard as u32;
            if only.is_some_and(|s| s != shard) {
                continue;
            }
            let link = self.node_client(addr);
            let layout = match link.as_ref().map(crate::link::NodeLink::way) {
                Ok(crate::link::NodeWay::Local(node)) => {
                    node.shard_diagnostics(shard, addr.clone())
                }
                #[cfg(feature = "net")]
                Ok(crate::link::NodeWay::Remote(_)) => match self.connect(addr) {
                    Ok(channel) => {
                        let mut client =
                            crate::pb::diagnostics_service_client::DiagnosticsServiceClient::new(
                                channel,
                            );
                        match tokio::time::timeout(
                            Duration::from_secs(5),
                            client.get_shard_diagnostics(crate::pb::ShardDiagnosticsRequest {
                                shard: None,
                            }),
                        )
                        .await
                        {
                            Ok(Ok(reply)) => match reply.into_inner().shards.into_iter().next() {
                                Some(mut layout) => {
                                    layout.shard = shard;
                                    layout.address = addr.clone();
                                    layout
                                }
                                None => crate::diagnostics::unserved_layout(
                                    shard,
                                    addr.clone(),
                                    "EMPTY: the node reported no shard",
                                ),
                            },
                            Ok(Err(status)) => crate::diagnostics::unserved_layout(
                                shard,
                                addr.clone(),
                                &format!("{:?}: {}", status.code(), status.message()),
                            ),
                            Err(_) => crate::diagnostics::unserved_layout(
                                shard,
                                addr.clone(),
                                "DEADLINE_EXCEEDED: diagnostics probe timed out",
                            ),
                        }
                    }
                    Err(status) => crate::diagnostics::unserved_layout(
                        shard,
                        addr.clone(),
                        &format!("{:?}: {}", status.code(), status.message()),
                    ),
                },
                Err(status) => crate::diagnostics::unserved_layout(
                    shard,
                    addr.clone(),
                    &format!("{:?}: {}", status.code(), status.message()),
                ),
            };
            out.push(layout);
        }
        out
    }
}
