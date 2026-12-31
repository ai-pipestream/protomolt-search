//! What a failed write has left behind, for the one who may send it again.
//!
//! A node marks a refusal that has stored nothing of its call. A coordinator that
//! wrote to several shards tells its client of each whether it has its part.

use prost::Message;
use tonic::{Code, Status};

use crate::pb::google_rpc;
use crate::pb::{NothingStored, RoutedWriteFailure};

const NOTHING_STORED: &str = "type.googleapis.com/ai.protomolt.search.v1.NothingStored";
const ROUTED_WRITE_FAILURE: &str = "type.googleapis.com/ai.protomolt.search.v1.RoutedWriteFailure";

/// The most bytes that a [`RoutedWriteFailure`] takes. An error travels in HTTP/2 headers,
/// of which clients take 16 KiB if they are not told otherwise, and as base64.
const MOST_BYTES: usize = 8 << 10;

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

/// Whether nothing of the call that failed with `status` is stored: its node says so, or
/// has not taken it. `false` when that is not known.
pub(crate) fn has_stored_nothing(status: &Status) -> bool {
    detail_of(status, NOTHING_STORED).is_some() || crate::http2::was_never_taken(status)
}

/// The failure of a write whose shards say `failure`. It has the metadata of `first`, the
/// error of one of them.
pub(crate) fn routed_write_failed(
    first: &Status,
    code: Code,
    message: &str,
    mut failure: RoutedWriteFailure,
) -> Status {
    if failure.encoded_len() > MOST_BYTES {
        failure.shards.iter_mut().for_each(|it| it.message.clear());
    }
    if failure.encoded_len() > MOST_BYTES {
        failure.shards.iter_mut().for_each(|it| it.addr.clear());
    }
    let details = vec![detail(ROUTED_WRITE_FAILURE, &failure)];
    with_details(first, code, message, details)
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
    use crate::pb::ShardWriteOutcome;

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

        // Details of another kind stay as they are.
        let foreign = Status::with_details(Code::Aborted, "", vec![0xff; 4].into());
        assert_eq!(nothing_stored(foreign).details(), [0xff; 4]);
    }

    #[test]
    fn an_error_for_many_shards_fits_in_the_headers() {
        let of = |shards: u32| {
            let outcome = |shard| ShardWriteOutcome {
                shard,
                addr: format!("http://node-{shard}.search.internal:50051"),
                message: "m".repeat(500),
                added: 7,
                ..Default::default()
            };
            let failure = RoutedWriteFailure {
                shards: (0..shards).map(outcome).collect(),
            };
            let first = Status::unavailable("");
            let error = routed_write_failed(&first, Code::Aborted, "", failure);
            assert!(error.details().len() < MOST_BYTES + 200);
            let told = routed_write_failure(&error).unwrap().shards;
            assert_eq!(told.len(), shards as usize);
            assert!(told.iter().all(|it| it.added == 7));
            (!told[0].addr.is_empty(), !told[0].message.is_empty())
        };
        assert_eq!(of(3), (true, true));
        assert_eq!(of(64), (true, false));
        assert_eq!(of(500), (false, false));
    }
}
