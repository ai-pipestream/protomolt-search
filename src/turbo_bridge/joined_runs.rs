//! Answers the embedding requests that wait for a turn together.
//!
//! An in-process session computes on every processor, so two runs at once would
//! only take turns on the same ones: requests wait while one runs. The request
//! whose turn it is takes those that wait with the same prompt role along, as
//! one batch, which costs less than a run each. No request waits for others to
//! come: a lone one starts at once.
//!
//! That is for an engine whose vectors have the same bits alone and in any
//! batch, so that no request sees whether it had company. With any other
//! engine each request has a run of its own.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use tokio::sync::oneshot;
use tonic::Status;

use super::embed::EmbedRole;
use super::tensor::OwnedMatrix;

/// The most texts of several requests that go into one run. A larger request
/// runs alone, so a short query never waits for a bulk one that came after it.
const MAX_JOINED_TEXTS: usize = 32;

struct Waiting {
    id: u64,
    role: EmbedRole,
    texts: Vec<String>,
    answer: oneshot::Sender<Result<OwnedMatrix, Status>>,
}

/// The requests that wait for one engine.
pub(super) struct JoinedRuns {
    /// The most texts that several requests may share a run with.
    most_texts: usize,
    next_id: AtomicU64,
    waiting: Mutex<Vec<Waiting>>,
}

/// Takes a request whose caller went away out of the queue.
struct Place<'a> {
    runs: &'a JoinedRuns,
    id: u64,
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.runs.withdraw(self.id);
    }
}

impl JoinedRuns {
    /// `same_in_any_batch` says that the engine gives a text the same vector,
    /// to the last bit, whatever else is in its batch.
    pub(super) fn new(same_in_any_batch: bool) -> Self {
        Self {
            most_texts: if same_in_any_batch {
                MAX_JOINED_TEXTS
            } else {
                0
            },
            next_id: AtomicU64::new(0),
            waiting: Mutex::default(),
        }
    }

    /// Embed `texts` with `run`, in this request's own `turn` or in that of a
    /// request before it. `turn` ends in an error when waiting has to end; a
    /// request that another's run already holds is answered all the same.
    pub(super) async fn embed<P: Send + 'static>(
        &self,
        texts: &[&str],
        role: EmbedRole,
        turn: impl Future<Output = Result<P, Status>>,
        run: impl Fn(&[&str], EmbedRole) -> Result<OwnedMatrix, Status> + Send + 'static,
    ) -> Result<OwnedMatrix, Status> {
        let (place, mut answer) = self.enter(texts, role);
        let turn = tokio::select! {
            biased;
            answered = &mut answer => return received(answered),
            turn = turn => turn,
        };
        let Some(own) = self.withdraw(place.id) else {
            drop(turn);
            return received(answer.await);
        };
        let turn = turn?;
        let requests = self.join_waiting(own);
        tokio::task::spawn_blocking(move || {
            let _turn = turn;
            answer_together(requests, run);
        })
        .await
        .map_err(|e| Status::internal(format!("local embedding join error: {e}")))?;
        received(answer.await)
    }

    fn queue(&self) -> MutexGuard<'_, Vec<Waiting>> {
        self.waiting.lock().expect("embedding queue poisoned")
    }

    fn enter(
        &self,
        texts: &[&str],
        role: EmbedRole,
    ) -> (Place<'_>, oneshot::Receiver<Result<OwnedMatrix, Status>>) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (answer, answered) = oneshot::channel();
        self.queue().push(Waiting {
            id,
            role,
            texts: texts.iter().map(|&text| text.to_owned()).collect(),
            answer,
        });
        (Place { runs: self, id }, answered)
    }

    fn withdraw(&self, id: u64) -> Option<Waiting> {
        let mut queue = self.queue();
        let at = queue.iter().position(|request| request.id == id)?;
        Some(queue.remove(at))
    }

    /// `own` and the waiting requests that fit into its run, oldest first.
    fn join_waiting(&self, own: Waiting) -> Vec<Waiting> {
        let (role, mut texts) = (own.role, own.texts.len());
        let mut joined = vec![own];
        joined.extend(self.queue().extract_if(.., |request| {
            let fits = request.role == role && texts + request.texts.len() <= self.most_texts;
            texts += if fits { request.texts.len() } else { 0 };
            fits
        }));
        joined
    }
}

fn received(
    answer: Result<Result<OwnedMatrix, Status>, oneshot::error::RecvError>,
) -> Result<OwnedMatrix, Status> {
    answer.map_err(|_| Status::internal("the local embedding run ended without an answer"))?
}

/// Run `requests` as one batch and send each its rows. A batch that fails is
/// run again request by request, so a text the engine refuses fails only the
/// request that brought it.
fn answer_together(
    mut requests: Vec<Waiting>,
    run: impl Fn(&[&str], EmbedRole) -> Result<OwnedMatrix, Status>,
) {
    if requests.len() > 1 {
        let texts: Vec<&str> = requests.iter().flat_map(Waiting::texts).collect();
        if let Ok(rows) = run(&texts, requests[0].role) {
            let mut from = 0;
            for request in requests {
                let to = from + request.texts.len();
                let _ = request.answer.send(rows_of(&rows, from, to));
                from = to;
            }
            return;
        }
    }
    for request in requests.drain(..) {
        let texts: Vec<&str> = request.texts().collect();
        let answer = run(&texts, request.role);
        let _ = request.answer.send(answer);
    }
}

impl Waiting {
    fn texts(&self) -> impl Iterator<Item = &str> {
        self.texts.iter().map(String::as_str)
    }
}

/// Rows `from..to` of a batch, as a matrix of their own.
fn rows_of(batch: &OwnedMatrix, from: usize, to: usize) -> Result<OwnedMatrix, Status> {
    let dim = batch.dim();
    let empty = batch.empty_rows().iter().map(|&row| row as usize);
    let empty = empty
        .filter(|row| (from..to).contains(row))
        .map(|row| (row - from) as u32);
    let rows = OwnedMatrix::from_flat(batch.data()[from * dim..to * dim].to_vec(), dim)?;
    Ok(rows.with_empty_rows(empty.collect())?)
}

#[cfg(test)]
#[path = "joined_runs_tests.rs"]
mod tests;
