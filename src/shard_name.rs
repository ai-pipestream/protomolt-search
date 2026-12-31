//! The shard a call is meant for: named by the caller in the call's metadata,
//! and held against its own by the node that gets the call.
//!
//! An address says where a node listens, not which shard it is: a shard map
//! can be wrong, and another node can come up on a freed port. The name says
//! which shard was meant, and a node that is another one refuses the call
//! before it reads or stores anything.

use prost::Message;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Request, Status};

use crate::pb::ShardIdentity;
use crate::write_outcome::nothing_stored;

/// Binary metadata entry holding the [`ShardIdentity`] a call is meant for.
pub const SHARD_METADATA: &str = "x-protomolt-shard-bin";

impl std::fmt::Display for ShardIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the shard whose ids start at {}", self.slot_offset)?;
        if self.collection.is_empty() {
            return Ok(());
        }
        write!(f, " in collection {:?}", self.collection)
    }
}

/// Name the shard that the call with this metadata is meant for.
pub(crate) fn name(metadata: &mut MetadataMap, shard: &ShardIdentity) {
    let value = MetadataValue::from_bytes(&shard.encode_to_vec());
    metadata.insert_bin(SHARD_METADATA, value);
}

/// `message` as a call meant for `shard`.
pub(crate) fn meant_for<T>(shard: &ShardIdentity, message: T) -> Request<T> {
    let mut request = Request::new(message);
    name(request.metadata_mut(), shard);
    request
}

/// Refuse a call that names another shard than `own`. The refusal is
/// UNAVAILABLE, as the shard that was meant is not at this address: a caller
/// treats it as it does a shard that is down.
pub(crate) fn check(metadata: &MetadataMap, own: &ShardIdentity) -> Result<(), Status> {
    for value in metadata.get_all_bin(SHARD_METADATA) {
        let bytes = value
            .to_bytes()
            .map_err(|error| malformed(&error.to_string()))?;
        let meant = ShardIdentity::decode(bytes).map_err(|error| malformed(&error.to_string()))?;
        if meant != *own {
            let refusal = format!("the call is meant for {meant}, but this node is {own}");
            return Err(nothing_stored(Status::unavailable(refusal)));
        }
    }
    Ok(())
}

fn malformed(error: &str) -> Status {
    Status::invalid_argument(format!("metadata {SHARD_METADATA} names no shard: {error}"))
}

/// Hold a node's answer to the shard it was asked as. A node that states no
/// shard does not check the calls it gets, so it might take a write that is
/// meant for another shard.
pub(crate) fn confirm(stated: Option<&ShardIdentity>, meant: &ShardIdentity) -> Result<(), String> {
    match stated {
        Some(stated) if stated == meant => Ok(()),
        Some(stated) => Err(format!("it is {stated}, not {meant}")),
        None => Err(format!(
            "it does not say which shard it is, so nothing would stop a write meant for {meant} \
             from reaching another one; it is a relay, or an older version that has to be \
             upgraded"
        )),
    }
}

/// Names the shard on every call of a client.
#[cfg(feature = "net")]
#[derive(Clone)]
pub(crate) struct NamesShard(pub(crate) ShardIdentity);

#[cfg(feature = "net")]
impl tonic::service::Interceptor for NamesShard {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        name(request.metadata_mut(), &self.0);
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    fn shard(collection: &str, slot_offset: u64) -> ShardIdentity {
        ShardIdentity {
            collection: collection.into(),
            slot_offset,
        }
    }

    #[test]
    fn a_call_is_taken_by_the_shard_it_names_and_by_no_other() {
        for own in [shard("", 0), shard("", 7), shard("a", 0), shard("a", 7)] {
            for meant in [shard("", 0), shard("", 7), shard("a", 0), shard("a", 7)] {
                let request = meant_for(&meant, ());
                match check(request.metadata(), &own) {
                    Ok(()) => assert_eq!(meant, own),
                    Err(refusal) => {
                        assert_ne!(meant, own);
                        assert_eq!(refusal.code(), Code::Unavailable);
                    }
                }
            }
        }
    }

    /// The first shard of the unnamed dataset encodes to no bytes at all, and
    /// naming it is still not the same as naming none.
    #[test]
    fn naming_the_first_shard_is_not_naming_none() {
        let request = meant_for(&shard("", 0), ());
        assert!(request.metadata().contains_key(SHARD_METADATA));
        assert!(check(request.metadata(), &shard("", 7)).is_err());
        assert!(check(Request::new(()).metadata(), &shard("", 7)).is_ok());
    }

    #[test]
    fn a_refusal_names_both_shards() {
        let request = meant_for(&shard("law", 1_000), ());
        let refusal = check(request.metadata(), &shard("", 0)).unwrap_err();
        assert_eq!(
            refusal.message(),
            "the call is meant for the shard whose ids start at 1000 in collection \"law\", but \
             this node is the shard whose ids start at 0"
        );
    }

    /// A second name, added on the way, does not hide behind the first.
    #[test]
    fn every_name_a_call_carries_is_checked() {
        let mut request = meant_for(&shard("", 7), ());
        let other = MetadataValue::from_bytes(&shard("", 8).encode_to_vec());
        request.metadata_mut().append_bin(SHARD_METADATA, other);
        assert!(check(request.metadata(), &shard("", 7)).is_err());
    }

    #[test]
    fn a_name_that_cannot_be_read_is_refused() {
        let mut request = Request::new(());
        let value = MetadataValue::from_bytes(&[0xff, 0xff]);
        request.metadata_mut().insert_bin(SHARD_METADATA, value);
        let refusal = check(request.metadata(), &shard("", 0)).unwrap_err();
        assert_eq!(refusal.code(), Code::InvalidArgument);
    }

    #[test]
    fn only_the_shard_that_was_meant_confirms() {
        let meant = shard("", 7);
        assert_eq!(confirm(Some(&meant), &meant), Ok(()));
        let other = confirm(Some(&shard("", 8)), &meant).unwrap_err();
        assert!(other.contains("start at 8, not the shard"), "{other}");
        let silent = confirm(None, &meant).unwrap_err();
        assert!(
            silent.contains("does not say which shard it is"),
            "{silent}"
        );
    }
}
