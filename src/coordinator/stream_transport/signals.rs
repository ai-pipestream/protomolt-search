//! Floor signaling and per-shard floor shares.

use super::*;

impl CoordinatorServiceImpl {
    /// Push a floor raise to every still-open stream of `fanout`: UDP
    /// first (the fast lossy copy), then the reliable stream. Both are
    /// monotone max-folds shard-side, so double delivery and loss are
    /// equally free; a full stream channel just means the next raise
    /// supersedes this one.
    pub(crate) fn push_stream_floor(&self, fanout: &StreamFanout, floor: f32) {
        let update = StreamSearchRequest {
            payload: Some(stream_search_request::Payload::FloorUpdate(FloorUpdate {
                floor,
            })),
        };
        for (si, tx) in fanout.floor_txs.iter().enumerate() {
            let Some(tx) = tx.as_ref() else {
                continue;
            };
            if let (Some(socket), Some((token, target))) =
                (fanout.udp_socket.as_deref(), fanout.udp_lanes[si])
            {
                fanout.send_signal(
                    socket,
                    target,
                    crate::stream_signal::encode_floor(token, floor),
                );
            }
            let _ = tx.try_send(update.clone());
        }
    }

    /// Best-effort refresh of per-shard row counts (`self.shard_vector_rows`)
    /// when a caller invokes a fan-out helper directly without going through
    /// `SearchService::search` or `resolve_dense_execution`. Errors on
    /// unreachable or unconfigured shards are ignored here so the subsequent
    /// RPC surfaces its canonical failure untouched.
    pub(crate) async fn ensure_shard_vector_rows(&self) {
        self.shard_vector_row_probe().wait().await;
    }

    /// Per-shard proportional share (`0..=1_000_000`) of the parent's
    /// `floor_share_ppm` across active (non-skipped) shards.
    pub(crate) fn shard_floor_share_ppms(
        &self,
        filters: &RequestFilters,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Vec<Option<u32>> {
        let n_nodes = self.node_addrs.len();
        let active: Vec<usize> = (0..n_nodes)
            .filter(|&shard| !mask.is_some_and(|m| m.skipped[shard]))
            .collect();
        let mut out = vec![None; n_nodes];
        if active.is_empty() {
            return out;
        }
        let parent_share = u128::from(filters.parent_floor_share_ppm.unwrap_or(1_000_000));
        let cached: Option<Vec<(usize, u64)>> = {
            let cache = self
                .shard_vector_rows
                .lock()
                .expect("shard vector row cache poisoned");
            active
                .iter()
                .map(|&shard| {
                    cache
                        .get(&self.node_addrs[shard])
                        .map(|&rows| (shard, rows))
                })
                .collect()
        };
        if let Some(rows_by_shard) = cached {
            let total_rows: u128 = rows_by_shard
                .iter()
                .map(|&(_, rows)| u128::from(rows))
                .sum();
            for (shard, rows) in rows_by_shard {
                let share = if total_rows == 0 || rows == 0 {
                    0
                } else {
                    (parent_share * u128::from(rows))
                        .div_ceil(total_rows)
                        .min(1_000_000) as u32
                };
                out[shard] = Some(share);
            }
        } else {
            let uniform = parent_share.div_ceil(active.len() as u128).min(1_000_000) as u32;
            for shard in active {
                out[shard] = Some(uniform);
            }
        }
        out
    }
}
