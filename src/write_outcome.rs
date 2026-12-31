//! What a failed write has left behind, for the one who may send it again.
//!
//! A node marks a refusal that has stored nothing of its call. A coordinator that
//! wrote to several shards tells its client of each whether it has its part.

use prost::Message;
use tonic::codegen::http::{HeaderName, HeaderValue};
use tonic::{Code, Status};

use crate::pb::google_rpc;
use crate::pb::{NothingStored, RoutedWriteFailure};

const NOTHING_STORED: &str = "type.googleapis.com/ai.protomolt.search.v1.NothingStored";
const ROUTED_WRITE_FAILURE: &str = "type.googleapis.com/ai.protomolt.search.v1.RoutedWriteFailure";

/// The room that the headers of an error have, counted as HTTP/2 does it: the bytes of each
/// name and value and 32 for each entry. gRPC for Java takes 8 KiB if it is not told
/// otherwise, and drops an error with more, its code too. The rest of the 8 KiB is for what
/// a server adds, as `:status` and `date`.
const HEADER_ROOM: usize = (8 << 10) - 512;

/// The most characters of a cause that had to be shortened.
const SHORT_CAUSE: usize = 300;

/// `refusal` of a call that has stored nothing, saying so to programs too.
pub(crate) fn nothing_stored(refusal: Status) -> Status {
    let Ok(mut envelope) = google_rpc::Status::decode(refusal.details()) else {
        return refusal;
    };
    envelope
        .details
        .push(detail(NOTHING_STORED, &NothingStored {}));
    with_details(
        &refusal,
        refusal.code(),
        refusal.message(),
        envelope.details,
    )
}

/// `error` of a later part of a call that has stored an earlier one, with `code` and
/// `message` for the whole call and without the mark of [`nothing_stored`], which speaks of
/// that part alone.
pub(crate) fn a_part_is_stored(error: &Status, code: Code, message: &str) -> Status {
    let Ok(mut envelope) = google_rpc::Status::decode(error.details()) else {
        let details = error.details().to_vec().into();
        return Status::with_details_and_metadata(code, message, details, error.metadata().clone());
    };
    envelope.details.retain(|it| it.type_url != NOTHING_STORED);
    with_details(error, code, message, envelope.details)
}

/// Whether nothing of the call that failed with `status` is stored: its node says so, or
/// has not taken it. `false` when that is not known.
pub(crate) fn has_stored_nothing(status: &Status) -> bool {
    detail_of(status, NOTHING_STORED).is_some() || crate::http2::was_never_taken(status)
}

/// What a failed write says in words.
pub(crate) struct Wording {
    /// The error of one of its shards.
    pub(crate) cause: String,
    /// Which shards have stored their part.
    pub(crate) outcome: String,
    /// How many have, for an error without room for more.
    pub(crate) short_outcome: String,
}

/// The failure of a write whose shards say `failure`. It has the metadata of `first`, the
/// error of one of them. Where the headers have no room for all of it, the messages of the
/// shards go first, then the end of the cause and the addresses, and the detail last. The
/// code and what the client may do about it are always there.
pub(crate) fn routed_write_failed(
    first: &Status,
    code: Code,
    words: &Wording,
    mut failure: RoutedWriteFailure,
) -> Status {
    let with = |cause: &str, outcome: &str, failure: &RoutedWriteFailure| {
        let details = vec![detail(ROUTED_WRITE_FAILURE, failure)];
        with_details(first, code, &format!("{cause}. {outcome}"), details)
    };
    let whole = with(&words.cause, &words.outcome, &failure);
    if fits_in_headers(&whole) {
        return whole;
    }
    failure.shards.iter_mut().for_each(|it| it.message.clear());
    let cause = shortened(&words.cause);
    for cause in [&words.cause, &cause] {
        let error = with(cause, &words.outcome, &failure);
        if fits_in_headers(&error) {
            return error;
        }
    }
    failure.shards.iter_mut().for_each(|it| it.addr.clear());
    let error = with(&cause, &words.short_outcome, &failure);
    if fits_in_headers(&error) {
        return error;
    }
    Status::new(code, format!("{cause}. {}", words.short_outcome))
}

fn fits_in_headers(error: &Status) -> bool {
    let response = error.clone().into_http::<()>();
    let entry = |(name, value): (&HeaderName, &HeaderValue)| name.as_str().len() + value.len() + 32;
    response.headers().iter().map(entry).sum::<usize>() <= HEADER_ROOM
}

fn shortened(cause: &str) -> String {
    match cause.char_indices().nth(SHORT_CAUSE) {
        Some((end, _)) => format!("{}...", &cause[..end]),
        None => cause.into(),
    }
}

/// What each shard of a failed `RoutedIngestMapped` has stored, if `status` says so.
pub fn routed_write_failure(status: &Status) -> Option<RoutedWriteFailure> {
    let detail = detail_of(status, ROUTED_WRITE_FAILURE)?;
    RoutedWriteFailure::decode(detail.as_slice()).ok()
}

fn detail(type_url: &str, message: &impl Message) -> prost_types::Any {
    prost_types::Any {
        type_url: type_url.into(),
        value: message.encode_to_vec(),
    }
}

fn detail_of(status: &Status, type_url: &str) -> Option<Vec<u8>> {
    let envelope = google_rpc::Status::decode(status.details()).ok()?;
    let mut details = envelope.details.into_iter();
    let detail = details.find(|detail| detail.type_url == type_url)?;
    Some(detail.value)
}

fn with_details(of: &Status, code: Code, message: &str, details: Vec<prost_types::Any>) -> Status {
    let envelope = google_rpc::Status {
        code: code as i32,
        message: message.into(),
        details,
    };
    let envelope = envelope.encode_to_vec().into();
    Status::with_details_and_metadata(code, message, envelope, of.metadata().clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_says_that_nothing_is_stored_beside_what_it_said_before() {
        let plain = Status::unavailable("busy");
        assert!(!has_stored_nothing(&plain));
        let marked = nothing_stored(plain);
        assert!(has_stored_nothing(&marked));
        assert_eq!(
            (marked.code(), marked.message()),
            (Code::Unavailable, "busy")
        );

        let revoked = nothing_stored(crate::error_disclosure::policy_changed());
        assert!(has_stored_nothing(&revoked));
        let disclosure = crate::error_disclosure::status_detail(&revoked);
        assert!(disclosure.is_some(), "{revoked:?}");

        let of_a_part = a_part_is_stored(&revoked, Code::Aborted, "2 rows are");
        assert!(!has_stored_nothing(&of_a_part));
        assert_eq!(
            (of_a_part.code(), of_a_part.message()),
            (Code::Aborted, "2 rows are")
        );
        assert!(crate::error_disclosure::status_detail(&of_a_part).is_some());

        // Details of another kind stay as they are.
        let foreign = Status::with_details(Code::Aborted, "", vec![0xff; 4].into());
        assert_eq!(nothing_stored(foreign).details(), [0xff; 4]);
    }
}
