//! One child of a live reshard during one round of the tail: the rows routed
//! to it, put together from their parts and sent whole.
//!
//! A document always opens a new row of a shard, and a vector goes to the
//! first row that lacks one or opens a new row too. So a document waits for
//! its vector, and a vector that finds no document waiting is a row of its
//! own. A flush fills the missing part of every row up, and refuses a shard
//! whose last unsealed row lacks the part that an earlier unsealed row has.
//! The rows without a document that follow one with a document are therefore
//! held back until a whole row follows them, or a flush has gone before them.

use std::collections::VecDeque;

use crate::pb::wal::LoggedBinding;
use crate::pb::{
    AddDocumentsRequest, AddVectorsRequest, FlushRequest, HealthRequest, HealthResponse,
    ShardIdentity,
};

use super::binding::apply_logged_binding;
use super::{
    health_of, keyed_request, require_fresh_ingest_replay, shard_client, LiveChild, ShardClient,
};

/// The most rows without a document that are held back for one child. A
/// longer run of them costs the child one segment more.
const TRAILING_ROWS: usize = 1024;

/// A document whose vector has not come, under its id on the source.
struct Waiting {
    id: u64,
    document: AddDocumentsRequest,
    key: Vec<u8>,
}

/// A vector without a document, for one slot of the child.
struct LoneVector {
    slot: u64,
    vector: AddVectorsRequest,
    key: Vec<u8>,
}

/// What the unsealed rows of a child look like to a flush.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unsealed {
    Nothing,
    /// Only rows without a document.
    Vectors,
    /// The last row has both parts.
    Whole,
    /// Only rows without a vector. A shard that sealed one takes no more
    /// vectors, so the source has only such rows from there on.
    Documents,
}

pub(super) struct ChildTail {
    client: ShardClient,
    addr: String,
    /// How long the child may go without an answer.
    keepalive: crate::http2::Keepalive,
    /// The rows passed so far: the slot of the next one.
    rows: u64,
    /// The rows the child held when the round began. Those past the
    /// recorded point came from an attempt that was not recorded.
    held_rows: u64,
    /// The first of them that lacks its vector.
    held_vectors: u64,
    /// Rows whose vector may still come. They are the source's unsealed
    /// rows at that point of its log, so at most what it held in memory.
    waiting: VecDeque<Waiting>,
    /// Rows without a document behind a row with one. They are sent with
    /// the next whole row, and a flush in between goes before them.
    trailing: Vec<LoneVector>,
    unsealed: Unsealed,
    /// Whether the child has a vector index. One without it reports no
    /// vectors, however many rows it has.
    indexes_vectors: bool,
    document_version: u32,
    vector_version: u32,
    /// The turn the child follows the source in, when a control plane placed
    /// it: its writes are then the source's log for the child, which takes
    /// nothing from clients before the split's cutover opens it.
    turn: Option<u64>,
}

impl ChildTail {
    /// Connect to `child`, a shard of the source's `collection`, at the point
    /// its state records. Every row was whole there, so the larger of its two
    /// counts is the number of rows.
    pub(super) async fn open(
        child: &LiveChild,
        collection: &str,
        keepalive: crate::http2::Keepalive,
    ) -> Result<Self, String> {
        let health = health_of(&child.addr, "child", keepalive).await?;
        let shard = ShardIdentity {
            collection: collection.to_string(),
            slot_offset: child.slot_offset,
        };
        let client = shard_client(&child.addr, &health, &shard, keepalive)?;
        let vectors = child.base_vectors + child.applied_vectors;
        let documents = child.base_document_slots + child.applied_documents;
        if health.num_vectors < vectors || health.document_slots < documents {
            return Err(format!(
                "child {} is behind its durable live-reshard checkpoint",
                child.addr
            ));
        }
        Ok(Self {
            client,
            keepalive,
            addr: child.addr.clone(),
            rows: child.rows(),
            held_rows: health.num_vectors.max(health.document_slots),
            held_vectors: health.num_vectors,
            waiting: VecDeque::new(),
            trailing: Vec::new(),
            unsealed: Unsealed::Nothing,
            indexes_vectors: health.dim != 0 || health.num_vectors != 0,
            document_version: health.document_contract_version,
            vector_version: health.multi_res_vector_version,
            turn: (health.follow_turn != 0).then_some(health.follow_turn),
        })
    }

    /// A write to the child: one of the source's log in the child's turn when
    /// it has one, fresh ingest for a configured child.
    fn to_child<T>(&self, mut write: tonic::Request<T>) -> tonic::Request<T> {
        if self.turn.is_some() {
            super::mark_replica(&mut write, self.turn);
        }
        write
    }

    pub(super) async fn bind(&mut self, binding: &LoggedBinding) -> Result<(), String> {
        let receiver = format!("live child {}", self.addr);
        apply_logged_binding(&mut self.client, binding, (&receiver, self.turn)).await
    }

    /// Whether every row passed so far has all it will get.
    pub(super) fn is_whole(&self) -> bool {
        self.waiting.is_empty()
    }

    /// Take the document the source has at `id`.
    pub(super) fn take_document(
        &mut self,
        id: u64,
        document: AddDocumentsRequest,
        key: &[u8],
    ) -> Result<(), String> {
        let required = crate::document_contract::required_version(&document);
        crate::document_contract::require_supported(self.document_version, required)?;
        require_fresh_ingest_replay(&document)?;
        self.waiting.push_back(Waiting {
            id,
            document,
            key: key.to_vec(),
        });
        Ok(())
    }

    /// Take the vector the source has at `id`, and send its row.
    pub(super) async fn take_vector(
        &mut self,
        id: u64,
        vector: AddVectorsRequest,
        key: &[u8],
    ) -> Result<(), String> {
        crate::multi_res_wal::require_supported(self.vector_version, &vector)?;
        match self.waiting.pop_front() {
            Some(waiting) if waiting.id != id => Err(format!(
                "the document at id {} of the source goes to live child {}, and its vector does \
                 not: the next vector for that child is at id {id}; give both the same stable key",
                waiting.id, self.addr
            )),
            Some(waiting) if waiting.key != key => Err(format!(
                "the document and the vector at id {id} of the source have different stable \
                 keys; give both the same one"
            )),
            Some(waiting) => self.send_whole(waiting, vector).await,
            None => self.send_lone_vector(vector, key.to_vec()).await,
        }
    }

    /// The source sealed the documents that still wait, so their vectors
    /// never come.
    pub(super) async fn send_waiting(&mut self) -> Result<(), String> {
        let others = matches!(self.unsealed, Unsealed::Vectors | Unsealed::Whole);
        if others && !self.waiting.is_empty() {
            self.flush_every_row().await?;
        }
        while let Some(waiting) = self.waiting.pop_front() {
            let slot = self.next_slot();
            self.unsealed = Unsealed::Documents;
            self.send_document(slot, waiting).await?;
        }
        Ok(())
    }

    fn next_slot(&mut self) -> u64 {
        self.rows += 1;
        self.rows - 1
    }

    async fn send_whole(
        &mut self,
        waiting: Waiting,
        vector: AddVectorsRequest,
    ) -> Result<(), String> {
        self.send_trailing().await?;
        let slot = self.next_slot();
        let key = waiting.key.clone();
        self.unsealed = Unsealed::Whole;
        self.send_document(slot, waiting).await?;
        self.send_vector(LoneVector { slot, vector, key }).await
    }

    async fn send_lone_vector(
        &mut self,
        vector: AddVectorsRequest,
        key: Vec<u8>,
    ) -> Result<(), String> {
        if self.trailing.len() == TRAILING_ROWS {
            self.flush().await?;
        }
        let slot = self.next_slot();
        let lone = LoneVector { slot, vector, key };
        if matches!(self.unsealed, Unsealed::Nothing | Unsealed::Vectors) {
            self.unsealed = Unsealed::Vectors;
            return self.send_vector(lone).await;
        }
        self.trailing.push(lone);
        Ok(())
    }

    async fn send_trailing(&mut self) -> Result<(), String> {
        for lone in std::mem::take(&mut self.trailing) {
            self.send_vector(lone).await?;
        }
        Ok(())
    }

    /// Send the vector of the row on its slot, unless the child has it.
    async fn send_vector(&mut self, row: LoneVector) -> Result<(), String> {
        if row.slot < self.held_vectors {
            return Ok(());
        }
        self.client
            .add_vectors(self.to_child(keyed_request(row.vector, &row.key)?))
            .await
            .map_err(|error| format!("append child vector: {error}"))?;
        self.indexes_vectors = true;
        Ok(())
    }

    /// Send the document of the row on `slot`, unless the child has it. The
    /// document opened the row, so the child has it if it has the row.
    async fn send_document(&mut self, slot: u64, row: Waiting) -> Result<(), String> {
        if slot < self.held_rows {
            return Ok(());
        }
        let required = crate::document_contract::required_version(&row.document);
        let response = self
            .client
            .add_documents(self.to_child(keyed_request(row.document, &row.key)?))
            .await
            .map_err(|error| format!("append child document: {error}"))?
            .into_inner();
        crate::document_contract::require_supported(response.document_contract_version, required)
    }

    /// Flush every row passed so far.
    pub(super) async fn flush_every_row(&mut self) -> Result<(), String> {
        self.flush().await?;
        if self.unsealed != Unsealed::Nothing {
            self.flush().await?;
        }
        Ok(())
    }

    /// Flush the rows sent so far, and send the rows that waited for that.
    async fn flush(&mut self) -> Result<(), String> {
        let sent = self.rows - self.trailing.len() as u64;
        // A child with later rows was flushed here by the attempt that sent
        // them. Its last row may lack its vector, which a flush now would
        // make final.
        if self.held_rows <= sent {
            self.client
                .flush(self.to_child(tonic::Request::new(FlushRequest {})))
                .await
                .map_err(|error| format!("flush live child {}: {error}", self.addr))?;
        }
        self.unsealed = match self.trailing.is_empty() {
            true => Unsealed::Nothing,
            false => Unsealed::Vectors,
        };
        self.send_trailing().await
    }

    /// Record in `child` the rows passed so far, as a flush leaves them.
    pub(super) fn record(&self, child: &mut LiveChild) {
        let (vectors, documents) = self.tips();
        child.applied_vectors = vectors - child.base_vectors;
        child.applied_documents = documents - child.base_document_slots;
    }

    /// The `num_vectors` and `document_slots` of a flushed child with the
    /// rows passed so far and no other.
    fn tips(&self) -> (u64, u64) {
        let vectors = if self.indexes_vectors { self.rows } else { 0 };
        (vectors, self.rows)
    }

    /// The child's health, held to the rows of the log.
    pub(super) async fn verified_health(&self) -> Result<HealthResponse, String> {
        // Asked through the client that names the child's shard.
        let mut client = self.client.clone();
        let what = format!("live child health {}", self.addr);
        let health = client.health(HealthRequest {});
        let health = crate::http2::within(self.keepalive, &what, health)
            .await?
            .into_inner();
        let (vectors, documents) = self.tips();
        if (health.num_vectors, health.document_slots) != (vectors, documents) {
            return Err(format!(
                "live child {} verification count mismatch: it holds {}/{} vectors/documents, \
                 the source's log gives it {vectors}/{documents}",
                self.addr, health.num_vectors, health.document_slots
            ));
        }
        Ok(health)
    }

    pub(super) fn addr(&self) -> &str {
        &self.addr
    }
}
