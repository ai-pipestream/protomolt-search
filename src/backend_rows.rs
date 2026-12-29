//! What a clustered vector backend was built from. The backend answers with
//! the row ids each product shard had then, and a compaction, a split or an
//! installed snapshot gives a shard's rows new ids. So its settings record
//! the sealed rows of every shard, and a shard that holds others refuses to
//! be read together with the backend.

use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::Status;

use crate::pb::{BackendRows, CheckBackendRowsRequest, SealedRows};
use crate::stats_identity::REFUSAL_REASON_HEADER;

/// The [`REFUSAL_REASON_HEADER`] value of a shard whose rows are not those
/// the clustered vector backend was built from.
pub const BACKEND_OUT_OF_DATE_REASON: &str = "backend-out-of-date";

/// The refusal of a shard the backend is out of date for, because of `why`.
pub(crate) fn out_of_date_status(why: impl std::fmt::Display) -> Status {
    let mut metadata = MetadataMap::new();
    let reason = MetadataValue::from_static(BACKEND_OUT_OF_DATE_REASON);
    metadata.insert(REFUSAL_REASON_HEADER, reason);
    let message = format!(
        "the clustered vector backend is out of date: {why}; rebuild the backend from the \
         shard's present rows and record them in built_from"
    );
    Status::with_metadata(tonic::Code::FailedPrecondition, message, metadata)
}

/// Whether `status` is [`out_of_date_status`], a relay's report of it included.
pub fn is_out_of_date(status: &Status) -> bool {
    let reason = status.metadata().get(REFUSAL_REASON_HEADER);
    status.code() == tonic::Code::FailedPrecondition
        && reason.is_some_and(|reason| reason == BACKEND_OUT_OF_DATE_REASON)
}

/// The record a request checks the shard against.
pub(crate) fn required(request: CheckBackendRowsRequest) -> Result<BackendRows, Status> {
    let built_from = request.built_from;
    built_from.ok_or_else(|| Status::invalid_argument("built_from is required"))
}

/// The record that `entries` state, one `first-id rows sha256` per product
/// shard: the `sealed_rows` of the shard's health when the backend's vectors
/// were read from it.
pub fn parse_built_from(entries: &[String]) -> Result<BackendRows, String> {
    let mut shards: Vec<SealedRows> = Vec::with_capacity(entries.len());
    for entry in entries {
        let shard = parse_entry(entry)
            .ok_or_else(|| format!("built_from entry {entry:?} is not `first-id rows sha256`"))?;
        if shards.iter().any(|held| held.first_id == shard.first_id) {
            return Err(format!(
                "built_from names the shard whose first id is {} twice",
                shard.first_id
            ));
        }
        shards.push(shard);
    }
    if shards.is_empty() {
        return Err(
            "a clustered TurboVec backend requires built_from, the sealed rows of every \
                    product shard its vectors were read from: without it nothing tells whether \
                    its row ids are still the shards'"
                .to_string(),
        );
    }
    Ok(BackendRows { shards })
}

fn parse_entry(entry: &str) -> Option<SealedRows> {
    let mut words = entry.split_whitespace();
    let first_id = words.next()?.parse().ok()?;
    let rows = words.next()?.parse().ok().filter(|rows| *rows > 0)?;
    let sha256 = words.next()?.to_string();
    let hex = |byte: u8| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte);
    let whole = words.next().is_none() && sha256.len() == 64 && sha256.bytes().all(hex);
    whole.then_some(SealedRows {
        first_id,
        rows,
        sha256,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(entries: &[&str]) -> Result<BackendRows, String> {
        parse_built_from(&entries.iter().map(|e| e.to_string()).collect::<Vec<_>>())
    }

    #[test]
    fn a_record_names_each_shard_once_and_in_full() {
        let digest = "0a".repeat(32);
        let one = format!("0 25 {digest}");
        let two = format!("100  7 {digest}");
        let record = parse(&[&one, &two]).unwrap();
        let held: Vec<_> = record.shards.iter().map(|s| (s.first_id, s.rows)).collect();
        assert_eq!(held, [(0, 25), (100, 7)]);
        assert!(parse(&[]).unwrap_err().contains("requires built_from"));
        assert!(parse(&[&one, &one]).unwrap_err().contains("twice"));
        for wrong in [
            "",
            "0 25",
            &format!("0 0 {digest}"),
            &format!("x 25 {digest}"),
            &format!("0 25 {}", digest.to_uppercase()),
            &format!("0 25 {}", &digest[1..]),
            &format!("0 25 {digest} 3"),
        ] {
            assert!(parse(&[wrong]).unwrap_err().contains("is not"), "{wrong:?}");
        }
    }

    #[test]
    fn a_relayed_refusal_is_still_one() {
        let refused = out_of_date_status("why");
        assert!(is_out_of_date(&refused));
        let relayed = Status::with_metadata(
            refused.code(),
            format!("relay child 1: {}", refused.message()),
            refused.metadata().clone(),
        );
        assert!(is_out_of_date(&relayed));
        assert!(!is_out_of_date(&Status::failed_precondition("other")));
    }
}
