//! A shard from the node's configuration that is not the one that the plane knows.
//!
//! A node opens such a shard with what is on the disk. When the disk is new, or not
//! mounted, that is nothing, and the shard begins anew. It must not stand for the
//! one that the cluster has: a search would find nothing in it, and the good copies
//! would take their rows from it. A placed shard whose files are gone is not opened
//! at all ([`super::closed`]).

use crate::node::{KnowsTheRows, Lacks, NodeServiceImpl, IF_IT_IS_LOST};
use crate::pb::{ClusterPlan, HealthResponse, ShardReplicaRole, ShardReplicaState};
use crate::slot_range::rows_of;

use std::sync::{Arc, Weak};

use super::files::leave_mark;
use super::state::GIVEN_UP_DIR;
use super::{Inner, NodeAgent, ServedShard};

/// Close a new shard from the configuration until its agent has read whether the plane
/// knows of its rows. Nobody may find it empty before that, and the plane can be away.
/// Call it before the shard listens. A shard without a range is left alone, because the
/// plane does not know it.
pub fn wait_for_the_plan(shard_id: &str, hash_range: Option<(u64, u64)>, node: &NodeServiceImpl) {
    if hash_range.is_some() && node.is_new() {
        node.close_until_known(format!(
            "shard {shard_id:?} has no files here, and its node has not read yet whether the \
             control plane knows of its rows. Try again once the node has reached it"
        ));
    }
}

/// Whether a shard that names the first log `own` lacks the rows of the one that
/// names `known`. One that began with rows from before its first log names none, and
/// nothing can be said of it.
pub(super) fn is_another(own: &str, known: &str) -> bool {
    !own.is_empty() && own != known
}

/// Fail if the image is of a shard that began anew, for a copy that has the rows of
/// the one before. They can be the last ones that there are. An image that does not say
/// which shard it is of can be of another one as well.
pub(super) fn check_same_shard(
    shard_id: &str,
    node: &NodeServiceImpl,
    image: &str,
) -> Result<(), String> {
    let own = node.first_log_id();
    if image == own {
        return Ok(());
    }
    let why = match image.is_empty() {
        true => "does not say with which log it began, so it may lack the rows",
        false => "began anew without the rows",
    };
    Err(format!(
        "the primary of shard {shard_id:?} {why} that the copy here has, so the copy keeps them. \
         If they are not needed any more, give it up"
    ))
}

/// `shard` is the one that it should be. The plane hears of it by `first_log_id`, so an
/// image that is installed from now on must not give it another one.
fn goes_on_as(shard: &ServedShard, first_log_id: &str) -> Result<(), String> {
    match shard.node.is_the_one(first_log_id) {
        true => Ok(()),
        false => Err(format!(
            "shard {:?} got an image while its node looked at it, which looks again",
            shard.shard_id
        )),
    }
}

/// The agent of a closed shard. The shard does not keep it alive.
struct AgentOf {
    agent: Weak<Inner>,
    shard_id: String,
}

impl AgentOf {
    fn agent(&self) -> Result<NodeAgent, String> {
        let inner = self.agent.upgrade();
        let inner = inner.ok_or("the agent of this node has ended")?;
        Ok(NodeAgent { inner })
    }
}

#[tonic::async_trait]
impl KnowsTheRows for AgentOf {
    async fn lacks_now(&self) -> Result<Option<Lacks>, String> {
        let agent = self.agent()?;
        let plan = agent.plan().await?;
        let shard = agent.served(&self.shard_id);
        let shard = shard.ok_or("the node serves this shard no more")?;
        let is_empty = shard.node.is_empty();
        agent.begun_anew(&self.shard_id, &plan, &shard.node.first_log_id(), is_empty)
    }

    fn goes_on_without(&self) -> Result<(), String> {
        let given_up = self.agent()?.root()?.join(GIVEN_UP_DIR);
        leave_mark(&given_up.join(&self.shard_id)).map_err(|error| error.to_string())
    }
}

impl NodeAgent {
    /// Close `shard` if it began anew while `plan` has a copy of the one that it
    /// should be, and open it if not. Returns whether it is closed.
    pub(super) fn close_if_begun_anew(
        &self,
        shard: &ServedShard,
        plan: &ClusterPlan,
        health: &HealthResponse,
    ) -> Result<bool, String> {
        let first_log_id = &health.wal_first_log_id;
        if shard.placed.is_some() {
            // Its rows came with an image, so it is the one that this is from.
            return Ok(false);
        }
        let is_empty = rows_of(health) == 0;
        let lacks = self.begun_anew(&shard.shard_id, plan, first_log_id, is_empty)?;
        let Some(lacks) = lacks else {
            goes_on_as(shard, first_log_id)?;
            shard.node.close_for(None);
            return Ok(false);
        };
        let reason = why_closed(&shard.shard_id, &lacks, rows_of(health));
        if shard.node.closed_for().is_none() {
            eprintln!("node {:?}: {reason}", self.inner.config.node_id);
        }
        let agent = AgentOf {
            agent: Arc::downgrade(&self.inner),
            shard_id: shard.shard_id.clone(),
        };
        shard
            .node
            .close_without_rows(reason, lacks, Arc::new(agent));
        Ok(true)
    }

    /// What the node says of its copy `record`, which [`Self::close_if_begun_anew`]
    /// has closed. The plane still knows from the last report what the copy had. Once
    /// that is given up, another one can take over.
    pub(super) fn without_its_rows(
        &self,
        shard: &ServedShard,
        record: &ShardReplicaState,
    ) -> ShardReplicaState {
        let is_given_up = self.is_given_up(&shard.shard_id);
        let closed = shard.node.closed_for().filter(|_| !is_given_up);
        ShardReplicaState {
            ready: false,
            closed: closed.unwrap_or_default(),
            removed: is_given_up,
            given_up: is_given_up,
            ..record.clone()
        }
    }

    /// Give the copy the name of its shard, if it has none and `plan` has one with a name
    /// that is in the same log. A node of a version before the names has made such a copy
    /// from an image that had one.
    pub(super) fn name_by_its_log(
        &self,
        shard: &ServedShard,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let Some(placed) = shard.placed.as_ref().filter(|it| it.installed) else {
            return Ok(());
        };
        if !shard.node.first_log_id().is_empty() {
            return Ok(());
        }
        let own = placed.cursor();
        let is_beside = |it: &&ShardReplicaState| {
            let position = it.log_position.as_ref();
            it.shard_id == shard.shard_id
                && !it.first_log_id().is_empty()
                && position.is_some_and(|it| crate::control_plane::are_of_one_shard(&own, it))
        };
        match plan.replicas.iter().find(is_beside) {
            Some(it) => shard.node.take_name(it.first_log_id()),
            None => Ok(()),
        }
    }

    /// Without a copy on record this is a new shard. That the plane has a record of the
    /// one here proves nothing while another node has rows of another one: the plane can
    /// have lost its records, and this node can have reported first. An operator can say
    /// that the one here is lost for good ([`super::give_up_copy`]), and then the others
    /// count.
    pub(super) fn begun_anew(
        &self,
        shard_id: &str,
        plan: &ClusterPlan,
        first_log_id: &str,
        is_empty: bool,
    ) -> Result<Option<Lacks>, String> {
        let node_id = &self.inner.config.node_id;
        let is_given_up = self.is_given_up(shard_id);
        let is_here = |copy: &&ShardReplicaState| &copy.node_id == node_id;
        // A plane of a version before the names keeps none, also of what this node says. A
        // shard has got its rows only while it was open, so the record is of this one.
        let is_own =
            |copy: &ShardReplicaState| copy.first_log_id.is_none() && !is_empty && is_here(&copy);
        let is_same = |copy: &&ShardReplicaState| {
            is_own(copy) || !is_another(first_log_id, copy.first_log_id())
        };
        // A copy that waits for its first image has no rows and names nothing.
        let is_one = |copy: &&ShardReplicaState| copy.rows > 0 || !copy.first_log_id().is_empty();
        let counts = |copy: &&ShardReplicaState| {
            !copy.removed && is_one(copy) && !(is_given_up && is_here(copy))
        };
        let copies = plan.replicas.iter().filter(|it| it.shard_id == shard_id);
        let is_known_here = copies.clone().any(|it| is_here(&it) && is_same(&it));
        let is_known = copies.clone().any(|it| is_same(&it));
        let has_rows_elsewhere = |copy: &ShardReplicaState| !is_here(&copy) && copy.rows > 0;
        // Another node has rows of this very shard, so a third one can't close it.
        let is_copied = (copies.clone()).any(|it| is_same(&it) && has_rows_elsewhere(it));
        // A copy without a name is older than the names. It can be one of the shard here
        // that got its image from a node of an earlier version, so it closes only a shard
        // that has no rows to lose.
        let is_other = |copy: &ShardReplicaState| match &copy.first_log_id {
            Some(name) => !name.is_empty() || is_empty,
            None => false,
        };
        let has_other_rows = |copy: &&ShardReplicaState| has_rows_elsewhere(copy) && is_other(copy);
        let is_primary = |copy: &&ShardReplicaState| copy.role() == ShardReplicaRole::Primary;
        let primary = copies.clone().find(is_primary);
        let others = copies.filter(|it| !is_same(it)).filter(counts);
        let others: Vec<_> = match (is_copied, is_known) {
            (true, _) => Vec::new(),
            (false, true) => others.filter(has_other_rows).cloned().collect(),
            (false, false) => others.cloned().collect(),
        };
        if others.is_empty() && is_given_up && is_known_here {
            // The plane has the new shard, and that one can be lost, too.
            self.forget_removal(shard_id)?;
        }
        Ok((!others.is_empty()).then(|| Lacks::of(node_id, others, primary)))
    }
}

/// What an operator reads about a shard with `rows` rows that is not the one which the
/// others are copies of.
fn why_closed(shard_id: &str, lacks: &Lacks, rows: u64) -> String {
    let node_id = &lacks.node_id;
    let elsewhere = lacks.elsewhere();
    let found = match rows {
        0 => format!(
            "node {node_id:?} found no files of shard {shard_id:?} and began it anew, without the \
             rows that the control plane knows of. If its disk is not mounted, mount it and start \
             the node again. If the files are lost, install an image of another copy or of a \
             backup here"
        ),
        _ => format!(
            "shard {shard_id:?} on node {node_id:?} has {rows} rows, but began anew, without the \
             rows that the control plane knows of"
        ),
    };
    let way_out = match elsewhere.is_empty() {
        true => "To go on with what is here, run give-up-copy for it on this node".to_string(),
        false => format!(
            "Of the one before, {elsewhere}: make such a copy the primary with \
             ForcePromoteReplica. If the rows of one are not needed, move its files away and run \
             give-up-copy for it there. {IF_IT_IS_LOST}"
        ),
    };
    format!("{found}. {way_out}")
}
