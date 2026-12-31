//! The rows that a closed shard should have, and whether an image brings them.

use tonic::Status;

use crate::config::normalize_addr;
use crate::node::RepositoryManifest;
use crate::pb::{LogPosition, ShardReplicaRole, ShardReplicaState};

/// What the control plane knows of a shard whose node lost its files.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Lacks {
    pub(crate) node_id: String,
    /// The name that the shard goes on under, whatever image it gets. Nothing if `copies`
    /// are of several shards and nobody has said which one counts: the image says it then.
    pub(crate) first_log_id: Option<String>,
    /// Every copy that can have rows of it, the lost one here as last reported.
    pub(crate) copies: Vec<ShardReplicaState>,
}

/// What an operator can do about the copy of a node whose files are lost, too.
pub(crate) const IF_IT_IS_LOST: &str =
    "If the files of that node are lost as well, run give-up-copy for the shard there. If the \
     machine is gone, do that on a new one which has its node id and an empty disk";

/// Who knows what a closed shard lacks, and is told when it goes on without that.
#[tonic::async_trait]
pub(crate) trait KnowsTheRows: Send + Sync {
    /// What the shard lacks by all that the control plane knows now. Nothing if it is
    /// the one that it should be.
    async fn lacks_now(&self) -> Result<Option<Lacks>, String>;

    /// Note that an operator gave the missing rows up, so that the shard is open.
    fn goes_on_without(&self) -> Result<(), String>;
}

/// Where an operator's image is from, and what they say about it.
#[derive(Clone, Debug, Default)]
pub(crate) struct GivenBy {
    /// The node that sent it.
    pub(crate) peer: Option<String>,
    pub(crate) accepts_loss: bool,
    /// What the shard lacks, if the plane was asked for this image.
    pub(crate) asked: Option<Lacks>,
}

impl Lacks {
    /// What the shard of node `node_id` lacks if `copies` can have rows of it, and `primary`
    /// is the plane's. That one is a copy of the shard that counts, unless it is the lost
    /// one here and no other node has rows of it: then it can have begun anew itself.
    pub(crate) fn of(
        node_id: &str,
        mut copies: Vec<ShardReplicaState>,
        primary: Option<&ShardReplicaState>,
    ) -> Self {
        let is_elsewhere = |it: &ShardReplicaState| it.node_id != node_id;
        let counts = |primary: &&ShardReplicaState| {
            copies.iter().any(|it| {
                is_elsewhere(it)
                    && it.first_log_id() == primary.first_log_id()
                    && (it.rows > 0 || it.node_id == primary.node_id)
            })
        };
        let decided = primary.filter(counts);
        let decided = decided.map(|it| it.first_log_id().to_string());
        if let Some(counting) = &decided {
            copies.retain(|it| can_be_of(it, counting));
        }
        let first = copies.first().map(|it| it.first_log_id().to_string());
        let only = first.filter(|first| copies.iter().all(|it| it.first_log_id() == first));
        Self {
            node_id: node_id.into(),
            first_log_id: decided.or(only),
            copies,
        }
    }

    /// Whether a shard that names `first_log_id` can be the one that is missing.
    pub(in crate::node) fn can_be(&self, first_log_id: &str) -> bool {
        match &self.first_log_id {
            Some(known) => known == first_log_id,
            None => (self.copies.iter()).any(|it| it.first_log_id() == first_log_id),
        }
    }

    /// What is missing if it is the shard that `image` is of. The lost copy here counts
    /// in any case: nobody has given its rows up.
    fn as_of(&self, image: &RepositoryManifest) -> Result<(String, Self), Status> {
        if let Some(known) = &self.first_log_id {
            return Ok((known.clone(), self.clone()));
        }
        let named = &image.wal_first_log_id;
        if !self.can_be(named) {
            return Err(Status::failed_precondition(format!(
                "the image is of none of the shards that this one can have been, and the control \
                 plane does not know which of them counts: {}. Install an image of one of them, \
                 or make a copy the primary with ForcePromoteReplica. {IF_IT_IS_LOST}",
                self.elsewhere()
            )));
        }
        let may_be_of_it =
            |it: &&ShardReplicaState| it.node_id == self.node_id || can_be_of(it, named);
        let copies = self.copies.iter().filter(may_be_of_it).cloned().collect();
        let of_it = Self {
            node_id: self.node_id.clone(),
            first_log_id: Some(named.clone()),
            copies,
        };
        Ok((named.clone(), of_it))
    }

    /// Which other nodes have copies, for an operator.
    pub(crate) fn elsewhere(&self) -> String {
        let others = self.copies.iter().filter(|it| it.node_id != self.node_id);
        let each = others.map(|it| format!("node {:?} has {} rows", it.node_id, it.rows));
        each.collect::<Vec<_>>().join(", ")
    }

    /// The first log that the shard names with `image`. An image that lacks a record
    /// which a copy had, or can lack one, is refused. The operator can give those records
    /// up when no other node has them. Then the shard is another one: a node that still
    /// has them, and that nobody knew of, must not replace them with this image.
    pub(in crate::node) fn first_log_with(
        &self,
        image: &RepositoryManifest,
        given: &GivenBy,
    ) -> Result<String, Status> {
        let (first_log_id, missing) = self.as_of(image)?;
        let Some(why) = missing.why_not(image, given) else {
            return Ok(first_log_id);
        };
        let is_elsewhere = |it: &&ShardReplicaState| it.node_id != self.node_id;
        let of_it = missing.copies.iter().find(is_elsewhere);
        let way_out = match of_it.or_else(|| self.copies.iter().find(is_elsewhere)) {
            // Making that one the primary would drop the shard that the image is of.
            Some(copy) if of_it.is_none() => format!(
                "No other node has a copy of this shard. Node {:?} has {} rows of another one with \
                 the same name. Find out first which of the two counts. If it is that \
                 one, install its image instead. If it is this one, run give-up-copy for the \
                 shard there, and repeat the call with accept_record_loss",
                copy.node_id, copy.rows
            ),
            Some(copy) => format!(
                "Node {:?} has a copy. Install the image of a copy that has every record, or make \
                 one of them the primary with ForcePromoteReplica. {}",
                copy.node_id, IF_IT_IS_LOST
            ),
            None if given.accepts_loss => {
                return crate::wal::new_log_id()
                    .map_err(|error| Status::internal(format!("name the shard anew: {error}")))
            }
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

/// Whether `copy` can have rows of the shard that names `first_log_id`. One whose node did
/// not say can, unlike one that states another name or none.
fn can_be_of(copy: &ShardReplicaState, first_log_id: &str) -> bool {
    let stated = copy.first_log_id.as_ref();
    stated.is_none_or(|name| name == first_log_id)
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
        // The image stands in its log under the names it had before restarts,
        // and has every record of the logs its source had taken in.
        earlier: image
            .wal_earlier_logs
            .iter()
            .cloned()
            .map(Into::into)
            .collect(),
        took_in: image.wal_took_in.iter().cloned().map(Into::into).collect(),
        quiet_since: None,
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
