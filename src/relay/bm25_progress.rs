//! What a relayed `Bm25QueryStream` has seen of its children, and the certificate
//! it ends with.

use tonic::Status;

use crate::pb::{Bm25QueryRequest, Bm25StreamCompletion, QueryStatus};

use super::merge_lexical::merge_bm25_responses;

pub(super) struct Progress {
    pub(super) completions: Vec<Option<Bm25StreamCompletion>>,
    pub(super) remaining: usize,
    /// The children the answer goes on without.
    pub(super) gone: Vec<bool>,
    /// The children of which candidates or a floor went on to the parent or to
    /// another child. Rows elsewhere may have been pruned by those.
    counted: Vec<bool>,
    pub(super) forwarded: u64,
    pub(super) last_up: f32,
    pub(super) last_down: f32,
    fingerprint: Option<String>,
    pub(super) parent_open: bool,
    pub(super) map_open: bool,
}

impl Progress {
    /// Before the first message of the children that are not `gone` already.
    pub(super) fn new(gone: Vec<bool>) -> Self {
        Progress {
            completions: vec![None; gone.len()],
            remaining: gone.iter().filter(|gone| !**gone).count(),
            counted: vec![false; gone.len()],
            gone,
            forwarded: 0,
            last_up: f32::NEG_INFINITY,
            last_down: f32::NEG_INFINITY,
            fingerprint: None,
            parent_open: true,
            map_open: true,
        }
    }

    pub(super) fn passed_on(&mut self, child: usize) {
        self.counted[child] = true;
    }

    /// Go on without `child`. Returns false when it cannot be done in this
    /// stream, since something of the child was passed on.
    pub(super) fn lose(&mut self, child: usize) -> bool {
        self.gone[child] = true;
        self.remaining -= 1;
        !self.counted[child]
    }

    /// An incomplete certificate: of a stream the parent stopped, or one that
    /// cannot go on without a child.
    pub(super) fn stopped(&self) -> Bm25StreamCompletion {
        Bm25StreamCompletion {
            status: QueryStatus::Warn as i32,
            scoring_fingerprint: self.fingerprint.clone().unwrap_or_default(),
            candidates_emitted: self.forwarded,
            ..Default::default()
        }
    }

    /// Keep a child's completion, which must carry the one score space's
    /// fingerprint.
    pub(super) fn accept(
        &mut self,
        shard: usize,
        addr: &str,
        completion: Bm25StreamCompletion,
    ) -> Result<(), Status> {
        if completion.scoring_fingerprint.is_empty() {
            return Err(Status::data_loss(format!(
                "relay child {shard} ({addr}): BM25 completion omitted its scoring fingerprint"
            )));
        }
        match self.fingerprint.as_ref() {
            Some(seen) if seen != &completion.scoring_fingerprint => {
                return Err(Status::failed_precondition(format!(
                    "relay child {shard} ({addr}): scoring fingerprint {} differs from {seen}; \
                     one relay serves one score space",
                    completion.scoring_fingerprint
                )));
            }
            None => self.fingerprint = Some(completion.scoring_fingerprint.clone()),
            _ => {}
        }
        self.completions[shard] = Some(completion);
        self.remaining -= 1;
        Ok(())
    }

    /// The relay's certificate over every child's: completed only when every
    /// child it did not lose completed, the emitted count matching what was
    /// forwarded, and the children's responses merged exactly.
    pub(super) fn certify(
        self,
        req: &Bm25QueryRequest,
        children: &[String],
    ) -> Result<Bm25StreamCompletion, Status> {
        let mut completed = true;
        let mut emitted: u64 = 0;
        let mut responses = Vec::with_capacity(children.len());
        for (shard, completion) in self.completions.into_iter().enumerate() {
            if self.gone[shard] {
                continue;
            }
            let completion = completion.expect("remaining reached zero");
            let certified = completion.certified();
            completed &= certified;
            emitted = emitted
                .checked_add(completion.candidates_emitted)
                .ok_or_else(|| Status::internal("relay: candidates_emitted overflows u64"))?;
            match completion.response {
                Some(response) => responses.push(response),
                None if certified => {
                    return Err(Status::data_loss(format!(
                        "relay child {shard} ({}): BM25 completion omitted its response",
                        children[shard]
                    )));
                }
                None => {}
            }
        }
        let forwarded = self.forwarded;
        if emitted != forwarded {
            return Err(Status::data_loss(format!(
                "relay: children certified {emitted} candidates but {forwarded} were forwarded"
            )));
        }
        let response = if completed {
            Some(merge_bm25_responses(req, responses)?)
        } else {
            None
        };
        Ok(Bm25StreamCompletion {
            status: crate::query_status::scan_status(completed) as i32,
            response,
            scoring_fingerprint: self.fingerprint.unwrap_or_default(),
            candidates_emitted: forwarded,
            ..Default::default()
        })
    }
}

/// The records of a candidate batch of a child, which holds whole ones.
pub(super) fn records(shard: usize, addr: &str, batch: &[u8]) -> Result<u64, Status> {
    match batch.len() % 12 {
        0 => Ok((batch.len() / 12) as u64),
        _ => Err(Status::data_loss(format!(
            "relay child {shard} ({addr}): BM25 candidate batch has {} bytes, not \
             12-byte records",
            batch.len()
        ))),
    }
}
