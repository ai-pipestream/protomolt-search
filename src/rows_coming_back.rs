//! What a shard that has started again says, with every answer, about the
//! rows it is still bringing back, and who hears it.
//!
//! A node reads what it still lacks before it answers, and rows only ever
//! come back, so an answer that says nothing lacks nothing. The note is a
//! [`RowsComingBack`] in the metadata of the response, the same for every
//! route: nobody has to unpack an answer to learn that it is short.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use prost::Message;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Response, Status};

use crate::coordinator::RequestScope;
use crate::pb::RowsComingBack;
use crate::stats_identity::REFUSAL_REASON_HEADER;

/// The response metadata key of the note.
const NOTE_HEADER: &str = "psearch-rows-coming-back-bin";
/// The [`REFUSAL_REASON_HEADER`] of an answer refused for such rows.
const REASON: &str = "rows-coming-back";

/// Serve `answer` with the note `rows` leaves beside it.
pub(crate) async fn beside<T>(
    rows: Option<RowsComingBack>,
    answer: impl Future<Output = Result<Response<T>, Status>>,
) -> Result<Response<T>, Status> {
    let mut response = answer.await?;
    if let Some(rows) = rows {
        let note = MetadataValue::from_bytes(&rows.encode_to_vec());
        response.metadata_mut().insert_bin(NOTE_HEADER, note);
    }
    Ok(response)
}

/// The note beside `response`, when there is one.
fn note_of<T>(response: &Response<T>) -> Result<Option<RowsComingBack>, Status> {
    let Some(note) = response.metadata().get_bin(NOTE_HEADER) else {
        return Ok(None);
    };
    let unreadable =
        |error: String| Status::internal(format!("unreadable {NOTE_HEADER} metadata: {error}"));
    let bytes = note
        .to_bytes()
        .map_err(|error| unreadable(error.to_string()))?;
    RowsComingBack::decode(bytes)
        .map(Some)
        .map_err(|error| unreadable(error.to_string()))
}

impl RowsComingBack {
    /// What is said of the shard to whoever reads the answer.
    pub(crate) fn detail(&self) -> String {
        let RowsComingBack { rows, shards } = self;
        if *shards > 1 {
            return format!(
                "{shards} shards below it have started again and are bringing back {rows} rows"
            );
        }
        format!("the shard has started again and is bringing back {rows} rows")
    }

    /// The refusal of an answer that shard `shard`, asked at `target`, gave
    /// while its rows are coming back.
    pub(crate) fn refusal(&self, shard: usize, target: &str) -> Status {
        let message = format!(
            "shard {shard} ({target}): {}, and this answer has to stand on all of them; ask again \
             once they are back",
            self.detail()
        );
        let mut metadata = MetadataMap::new();
        metadata.insert(REFUSAL_REASON_HEADER, MetadataValue::from_static(REASON));
        Status::with_metadata(Code::Unavailable, message, metadata)
    }
}

/// Whether `error` is a [`RowsComingBack::refusal`], also one a relay passed
/// on. The shard's other copy has no answer to add: its rows came from the
/// log up to the last sealed one, so it lacks the same.
pub(crate) fn is_refusal(error: &Status) -> bool {
    error.code() == Code::Unavailable
        && error
            .metadata()
            .get(REFUSAL_REASON_HEADER)
            .is_some_and(|reason| reason == REASON)
}

/// What the children of a relay said during one call of its parent.
#[derive(Default)]
pub(crate) struct ToldByChildren(Mutex<BTreeMap<usize, RowsComingBack>>);

impl ToldByChildren {
    /// Rows only come back, so what counts of a child is the most it said.
    fn note(&self, child: usize, told: RowsComingBack) {
        let mut children = self.0.lock().expect("children's notes poisoned");
        let held = children.entry(child).or_default();
        held.rows = held.rows.max(told.rows);
        held.shards = held.shards.max(told.shards);
    }

    /// What the relay says for all of them together.
    pub(crate) fn together(&self) -> Option<RowsComingBack> {
        let children = self.0.lock().expect("children's notes poisoned");
        children
            .values()
            .copied()
            .reduce(|all, child| RowsComingBack {
                rows: all.rows.saturating_add(child.rows),
                shards: all.shards.saturating_add(child.shards),
            })
    }
}

/// What a coordinator does with a shard's note outside a public request,
/// which has a scope to record it in.
#[derive(Clone, Default)]
pub(crate) enum OutsideARequest {
    /// The call plans or administers, and presents no rows.
    #[default]
    Unheard,
    /// The answer has nowhere to say that it is short, so it is refused.
    Refused,
    /// A relay passes on what its children say.
    PassedOn(Arc<ToldByChildren>),
    /// The same in a first read of the relay, whose scope is for the children it
    /// loses: its answer is refused by the parent, or not, that hears the note.
    PassedOnBesideAScope(Arc<ToldByChildren>),
}

/// Who hears the notes of one shard.
#[derive(Clone)]
pub(crate) struct Listener {
    shard: usize,
    /// The address that is asked.
    target: String,
    hears: Hears,
}

#[derive(Clone)]
enum Hears {
    Request(Arc<RequestScope>),
    Refusal,
    Relay(Arc<ToldByChildren>),
}

impl std::fmt::Debug for Listener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Listener(shard {}, {})", self.shard, self.target)
    }
}

impl Listener {
    pub(crate) fn of_request(scope: Arc<RequestScope>, shard: usize, target: &str) -> Self {
        Self {
            shard,
            target: target.to_string(),
            hears: Hears::Request(scope),
        }
    }

    pub(crate) fn outside(does: &OutsideARequest, shard: usize, target: &str) -> Option<Self> {
        let hears = match does {
            OutsideARequest::Unheard => return None,
            OutsideARequest::Refused => Hears::Refusal,
            OutsideARequest::PassedOn(told) | OutsideARequest::PassedOnBesideAScope(told) => {
                Hears::Relay(Arc::clone(told))
            }
        };
        Some(Self {
            shard,
            target: target.to_string(),
            hears,
        })
    }

    /// Hear what the shard said. Fails when no answer may stand on it.
    pub(crate) fn hear(&self, told: RowsComingBack) -> Result<(), Status> {
        match &self.hears {
            Hears::Request(scope) => scope.rows_coming_back(self.shard, &self.target, told),
            Hears::Refusal => Err(told.refusal(self.shard, &self.target)),
            Hears::Relay(children) => {
                children.note(self.shard, told);
                Ok(())
            }
        }
    }

    /// Hear the note beside `response`.
    pub(crate) fn hear_beside<T>(&self, response: &Response<T>) -> Result<(), Status> {
        note_of(response)?.map_or(Ok(()), |told| self.hear(told))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn told(rows: u64, shards: u32) -> RowsComingBack {
        RowsComingBack { rows, shards }
    }

    async fn answer(rows: Option<RowsComingBack>) -> Response<()> {
        beside(rows, async { Ok(Response::new(())) }).await.unwrap()
    }

    #[tokio::test]
    async fn a_note_travels_beside_the_answer_and_a_whole_answer_has_none() {
        let short = answer(Some(told(7, 1))).await;
        assert_eq!(note_of(&short).unwrap(), Some(told(7, 1)));
        assert_eq!(note_of(&answer(None).await).unwrap(), None);
        // What a node without a row count says is still a note.
        assert_eq!(
            note_of(&answer(Some(told(0, 0))).await).unwrap(),
            Some(told(0, 0))
        );
    }

    #[tokio::test]
    async fn a_note_that_cannot_be_read_is_no_whole_answer() {
        let mut response = answer(None).await;
        let garbage = MetadataValue::from_bytes(&[0xff]);
        response.metadata_mut().insert_bin(NOTE_HEADER, garbage);
        assert_eq!(
            note_of(&response).unwrap_err().code(),
            tonic::Code::Internal
        );
    }

    #[test]
    fn a_relay_adds_up_its_children_and_counts_each_once() {
        let children = ToldByChildren::default();
        assert_eq!(children.together(), None);
        children.note(1, told(5, 1));
        children.note(3, told(4, 2));
        // The same child, asked again when some of its rows were back.
        children.note(1, told(2, 1));
        assert_eq!(children.together(), Some(told(9, 3)));
    }

    #[test]
    fn an_answer_that_cannot_say_so_is_refused_by_shard() {
        let listener = Listener::outside(&OutsideARequest::Refused, 2, "http://c").unwrap();
        let refusal = listener.hear(told(3, 1)).unwrap_err();
        assert_eq!(refusal.code(), tonic::Code::Unavailable);
        assert!(
            refusal.message().contains("shard 2 (http://c)"),
            "{refusal}"
        );
        assert!(refusal.message().contains("3 rows"), "{refusal}");
        assert!(is_refusal(&refusal));
        assert!(!is_refusal(&Status::unavailable("away")));
        assert!(Listener::outside(&OutsideARequest::Unheard, 2, "http://c").is_none());
    }
}
