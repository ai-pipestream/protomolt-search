//! Post-scan identity exchange over an open stream fan-out.

use super::*;

/// Identities and rerank candidates keyed by `(shard, vector_id)`.
type IdentityMaps = (
    HashMap<(u32, u64), Option<crate::pb::DocumentIdentity>>,
    HashMap<(u32, u64), Option<crate::pb::RerankCandidatePayload>>,
);

/// Rows requested from each shard and the answers received so far.
struct IdentityExchange<'a> {
    expected: Vec<Vec<u64>>,
    received: Vec<bool>,
    identities: HashMap<(u32, u64), Option<crate::pb::DocumentIdentity>>,
    candidates: HashMap<(u32, u64), Option<crate::pb::RerankCandidatePayload>>,
    payload_bytes: usize,
    limits: &'a crate::pb::StreamIdentityLimits,
}

impl<'a> IdentityExchange<'a> {
    fn new(shards: usize, hits: &[MergedHit], limits: &'a crate::pb::StreamIdentityLimits) -> Self {
        let mut expected = vec![Vec::new(); shards];
        for hit in hits {
            expected[hit.shard as usize].push(hit.vector_id);
        }
        Self {
            received: vec![false; expected.len()],
            expected,
            identities: HashMap::with_capacity(hits.len()),
            candidates: HashMap::with_capacity(hits.len()),
            payload_bytes: 0,
            limits,
        }
    }

    /// Accept one shard's identity rows: exactly the requested ids in the
    /// requested order, once, within the combined response budget.
    fn absorb(&mut self, shard: usize, found: crate::pb::StreamIdentities) -> Result<(), Status> {
        if self.received[shard] || found.rows.len() != self.expected[shard].len() {
            return Err(Status::internal(
                "shard identity response count or sequence differs",
            ));
        }
        for (row, expected_id) in found.rows.into_iter().zip(&self.expected[shard]) {
            if row.vector_id != *expected_id {
                return Err(Status::internal("shard returned another ID's identity"));
            }
            let len = prost::Message::encoded_len(&row);
            self.payload_bytes = self
                .payload_bytes
                .checked_add(1 + prost::encoding::encoded_len_varint(len as u64) + len)
                .ok_or_else(|| Status::resource_exhausted("identity response length overflow"))?;
            let response_bytes = 1
                + prost::encoding::encoded_len_varint(self.payload_bytes as u64)
                + self.payload_bytes;
            if response_bytes > self.limits.max_response_bytes as usize {
                return Err(Status::resource_exhausted(
                    "combined identity response exceeds max_response_bytes",
                ));
            }
            self.identities
                .insert((shard as u32, row.vector_id), row.identity);
            self.candidates
                .insert((shard as u32, row.vector_id), row.rerank_candidate);
        }
        self.received[shard] = true;
        Ok(())
    }
}

impl CoordinatorServiceImpl {
    /// The limits of an identity exchange that starts now: its time limit
    /// is what the request's fan-out deadline leaves, never more than the
    /// streams were opened with.
    pub(in crate::coordinator) fn exchange_limits(
        &self,
        opened: &crate::pb::StreamIdentityLimits,
    ) -> crate::pb::StreamIdentityLimits {
        crate::pb::StreamIdentityLimits {
            timeout_ms: self.identity_timeout_ms().min(opened.timeout_ms),
            ..*opened
        }
    }

    /// How long a shard holds what the identity exchange needs once its
    /// scan has finished. The exchange starts only when every other shard
    /// has finished or been gone on without, so the window lasts to the
    /// request's query deadline, past every wait of the coordinator;
    /// outside a request, three shard timeouts: the read receipts', the
    /// scan's and the exchange's. The exchange keeps its own time limit.
    pub(in crate::coordinator) fn identity_window_ms(&self) -> u32 {
        let window = match &self.request_scope {
            Some(scope) => scope
                .query_deadline()
                .saturating_duration_since(tokio::time::Instant::now()),
            None => self.limits.shard_timeout.saturating_mul(3),
        };
        let max = u128::from(crate::query_status::MAX_TIMEOUT_MS);
        window.as_millis().clamp(1, max) as u32
    }
}

impl StreamFanout {
    #[cfg(test)]
    pub(crate) async fn resolve_identities(
        &mut self,
        hits: &[MergedHit],
        scans: &[Option<StreamSearchSummary>],
        terminal: &mut [Option<StreamSearchSummary>],
        limits: &crate::pb::StreamIdentityLimits,
    ) -> Result<HashMap<(u32, u64), Option<crate::pb::DocumentIdentity>>, Status> {
        self.resolve_identities_and_candidates(hits, scans, terminal, limits)
            .await
            .map(|(identities, _)| identities)
    }

    pub(crate) async fn resolve_identities_and_candidates(
        &mut self,
        hits: &[MergedHit],
        scans: &[Option<StreamSearchSummary>],
        terminal: &mut [Option<StreamSearchSummary>],
        limits: &crate::pb::StreamIdentityLimits,
    ) -> Result<IdentityMaps, Status> {
        // The shards asked that are not through with the exchange.
        let mut awaited = vec![false; self.floor_txs.len()];
        let exchange = self.exchange_identities(hits, (scans, terminal), limits, &mut awaited);
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(u64::from(limits.timeout_ms)),
            exchange,
        )
        .await
        .unwrap_or_else(|_| {
            let error = Status::deadline_exceeded("identity fan-out timed out");
            for shard in (0..awaited.len()).filter(|shard| awaited[*shard]) {
                self.mark_failed(shard, &error);
            }
            Err(error)
        });
        match result {
            Ok(pair) => Ok(pair),
            Err(status) => self.cancel_with(status).await,
        }
    }

    /// Leave what the collected rows hold to the request, which holds them
    /// until it is answered.
    pub(in crate::coordinator) fn hand_over_held(&mut self) {
        if let Some(scope) = &self.scope {
            scope.hold_results(self.held.take());
        }
    }

    /// Ask every open shard for its hits' identities, noting each in
    /// `awaited` as its request goes out; returns how many shards were
    /// asked. A shard that can no longer be asked is marked and named.
    async fn request_identities(
        &mut self,
        expected: &[Vec<u64>],
        awaited: &mut [bool],
    ) -> Result<usize, Status> {
        let mut remaining = 0usize;
        for shard in 0..self.floor_txs.len() {
            let Some(tx) = &self.floor_txs[shard] else {
                continue;
            };
            remaining += 1;
            awaited[shard] = true;
            let request = StreamSearchRequest {
                payload: Some(stream_search_request::Payload::ResolveIdentities(
                    crate::pb::ResolveStreamIdentities {
                        vector_ids: expected[shard].clone(),
                    },
                )),
            };
            if tx.send(request).await.is_err() {
                let error =
                    Status::unavailable(format!("shard {shard}: identity request stream closed"));
                if let Some(broke) = self.breaks_after_scan(shard, &error) {
                    return Err(broke);
                }
                self.mark_failed(shard, &error);
                return Err(error);
            }
        }
        Ok(remaining)
    }

    async fn exchange_identities(
        &mut self,
        hits: &[MergedHit],
        (scans, terminal): (
            &[Option<StreamSearchSummary>],
            &mut [Option<StreamSearchSummary>],
        ),
        limits: &crate::pb::StreamIdentityLimits,
        awaited: &mut [bool],
    ) -> Result<IdentityMaps, Status> {
        let mut exchange = IdentityExchange::new(self.floor_txs.len(), hits, limits);
        let asked: Vec<bool> = self.floor_txs.iter().map(Option::is_some).collect();
        let mut remaining = self.request_identities(&exchange.expected, awaited).await?;
        while remaining > 0 {
            let inbound = self.next_inbound().await?;
            // A shard the query went on without is not asked, and may
            // still deliver what it had queued: nothing it says counts.
            if !asked[inbound.shard()] {
                continue;
            }
            if let Inbound::Failed(shard, error) = &inbound {
                if terminal[*shard].is_none() {
                    if let Some(broke) = self.breaks_after_scan(*shard, error) {
                        return Err(broke);
                    }
                }
            }
            // A shard whose terminal summary is in is asked nothing more.
            let Some((shard, message)) = self.message(inbound, terminal, true)? else {
                continue;
            };
            if terminal[shard].is_some() {
                return Err(Status::internal("identity message after terminal summary"));
            }
            if matches!(
                message.payload.as_ref(),
                Some(stream_search_response::Payload::Identities(_))
            ) && prost::Message::encoded_len(&message) > limits.max_response_bytes as usize
            {
                return Err(Status::resource_exhausted(
                    "shard exceeded the identity response budget",
                ));
            }
            match message.payload {
                Some(stream_search_response::Payload::Identities(found)) => {
                    exchange.absorb(shard, found)?;
                    self.held.texts(exchange.payload_bytes)?;
                }
                Some(stream_search_response::Payload::Summary(summary)) => {
                    if !exchange.received[shard] || Some(&summary) != scans[shard].as_ref() {
                        return Err(Status::failed_precondition(
                            "identity exchange did not certify the captured scan",
                        ));
                    }
                    terminal[shard] = Some(summary);
                    self.mark_completed(shard);
                    awaited[shard] = false;
                    remaining -= 1;
                }
                _ => {
                    return Err(Status::internal(
                        "unexpected message during identity selection",
                    ))
                }
            }
        }
        Ok((exchange.identities, exchange.candidates))
    }
}
