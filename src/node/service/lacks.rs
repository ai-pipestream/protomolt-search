//! The rows that a closed shard should have, and whether an image brings them.

use tonic::Status;

use crate::config::normalize_addr;
use crate::node::RepositoryManifest;
use crate::pb::{LogPosition, ShardReplicaRole, ShardReplicaState};

/// What the control plane knows of a shard whose node lost its files.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Lacks {
    pub(crate) node_id: String,
    /// The name that the shard goes on under, whatever image it gets.
    pub(crate) first_log_id: String,
    /// Every copy that can have rows of it, the lost one here as last reported.
    pub(crate) copies: Vec<ShardReplicaState>,
}

/// Where an operator's image is from, and what they say about it.
#[derive(Clone, Debug, Default)]
pub(crate) struct GivenBy {
    /// The node that sent it.
    pub(crate) peer: Option<String>,
    pub(crate) accepts_loss: bool,
}

impl Lacks {
    /// Refuse an image that lacks a record which a copy had, or can lack one. The
    /// operator can give those records up when no other node has them.
    pub(in crate::node) fn check(
        &self,
        image: &RepositoryManifest,
        given: &GivenBy,
    ) -> Result<(), Status> {
        let Some(why) = self.why_not(image, given) else {
            return Ok(());
        };
        let elsewhere = self.copies.iter().find(|it| it.node_id != self.node_id);
        let way_out = match elsewhere {
            Some(copy) => format!(
                "Node {:?} has a copy. Install the image of a copy that has every record, or make \
                 one of them the primary with ForcePromoteReplica",
                copy.node_id
            ),
            None if given.accepts_loss => return Ok(()),
            None => "To go on without what is missing, repeat the call with accept_record_loss"
                .to_string(),
        };
        Err(Status::failed_precondition(format!(
            "the image does not have all that this shard had: {why}. {way_out}"
        )))
    }

    fn why_not(&self, image: &RepositoryManifest, given: &GivenBy) -> Option<String> {
        if image.unsealed_rows > 0 {
            return Some(format!(
                "its source held {} rows that it had not flushed",
                image.unsealed_rows
            ));
        }
        let peer = given.peer.clone().map(normalize_addr);
        let is_peer =
            |it: &&ShardReplicaState| Some(&normalize_addr(it.addr.clone())) == peer.as_ref();
        if self
            .copies
            .iter()
            .find(is_peer)
            .is_some_and(|it| self.is_whole(it))
        {
            return None;
        }
        self.copies.iter().find_map(|copy| lacks_of(image, copy))
    }

    /// Whether `copy`, on another node, has what every other one is known to have had.
    fn is_whole(&self, copy: &ShardReplicaState) -> bool {
        let has_all_of = |other: &ShardReplicaState| match (&copy.log_position, &other.log_position)
        {
            (Some(own), Some(others)) => crate::control_plane::has_all_of(own, others),
            _ => false,
        };
        let is_primary = copy.role() == ShardReplicaRole::Primary;
        let mut others = self.copies.iter().filter(|it| it.node_id != copy.node_id);
        copy.node_id != self.node_id
            && copy.ready
            && (is_primary || others.all(|other| has_no_record(other) || has_all_of(other)))
    }
}

fn has_no_record(copy: &ShardReplicaState) -> bool {
    copy.rows == 0 && copy.log_position.as_ref().is_some_and(|it| it.clock == 0)
}

/// What `image` lacks of `copy`, or why nobody can tell.
fn lacks_of(image: &RepositoryManifest, copy: &ShardReplicaState) -> Option<String> {
    if has_no_record(copy) {
        return None;
    }
    let of_the_image = LogPosition {
        wal_generation: image.wal_generation,
        clock: image.wal_high_watermark,
        log_id: image.wal_log_id.clone(),
        made_from: None,
    };
    let known = copy.log_position.as_ref();
    let had = format!(
        "{} rows, and the copy on node {:?} had {}",
        image.live_rows, copy.node_id, copy.rows
    );
    match known {
        Some(known)
            if image.wal_clocked && crate::control_plane::has_all_of(&of_the_image, known) =>
        {
            None
        }
        Some(known) if known.log_id == image.wal_log_id => Some(format!(
            "it ends at record {} of the log, and the copy on node {:?} had read up to record {}",
            image.wal_high_watermark, copy.node_id, known.clock
        )),
        _ => Some(format!(
            "it is from a log that the control plane does not know, so nobody can tell which \
             records it lacks. It has {had}"
        )),
    }
}

#[cfg(test)]
#[path = "lacks_tests.rs"]
mod tests;
