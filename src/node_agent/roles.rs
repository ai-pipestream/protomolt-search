//! Which copy here takes the rows of clients. The worker's round and the lead
//! loop both set that, one at a time per shard, and neither by a plan older
//! than the one the last decision went by: the worker can close a shard for a
//! move between the lead loop's reading of a plan and its opening of the shard.
//!
//! The lead loop does only what makes a promoted copy take writes, and nothing
//! that waits for another node: a copy of another shard, or a catch-up with a
//! primary that does not answer, can keep the worker's round for long.
//!
//! The plane numbers the plans of one control state in the order it makes
//! them, so a plan with a lower revision than the last decision is one that was
//! asked for before the plan of that decision, and it loses, whenever it comes.
//! A plane that starts over with an empty state draws a new state id: its
//! plans win from the first one on, and those of the state before never again.
//! A state restored from an older backup keeps its id and hands out lower
//! revisions: each plan loses, the shard's health says so, and the way out is
//! to start the agent again (issue 355).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tokio::sync::{Mutex, OwnedMutexGuard};

use super::moves::closes_for;
use super::NodeAgent;
use crate::pb::ClusterPlan;

/// The records of all shards here, by shard.
pub(super) type Records = BTreeMap<String, Arc<Mutex<SetBy>>>;

/// The control states that this agent has followed: the one it follows now,
/// and those it has left, whose plans never win again. On disk beside the
/// shards ([`FOLLOWED_FILE`]), written before a plan of a new state decides
/// anything: an agent that starts again does not follow a state it had left,
/// whichever plane answers first. The revisions stay in memory, so an agent
/// that starts again after a restore from a backup follows the restored state.
#[derive(Default, Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Followed {
    now: String,
    left: BTreeSet<String>,
}

/// The file of [`Followed`] under the agent's root.
const FOLLOWED_FILE: &str = "control-states.toml";

/// The plan by which the role of a shard was decided last.
#[derive(Default)]
pub(super) struct SetBy {
    history: String,
    revision: u64,
    /// The last plan that lost, while none has won since.
    lost: Option<u64>,
}

/// The role of one shard, held for a decision.
pub(super) struct Role {
    shard_id: String,
    set_by: OwnedMutexGuard<SetBy>,
}

/// Why `plan` may not decide a role that `set_by` decided last, if it may not.
/// A plan of a new state makes `followed` follow that, once `keep` has
/// written it down.
fn why_it_loses(
    plan: &ClusterPlan,
    set_by: &SetBy,
    followed: &mut Followed,
    keep: impl FnOnce(&Followed) -> Result<(), String>,
) -> Option<String> {
    let (history, revision) = (&plan.control_history, plan.control_revision);
    if history.is_empty() {
        return Some(format!(
            "plan {revision} names no control state; a control plane that predates state ids \
             sends it, and its plans are not followed"
        ));
    }
    if followed.left.contains(history) {
        return Some(format!(
            "plan {revision} comes from control state {history}, which this agent has left for \
             {}",
            followed.now
        ));
    }
    if *history != followed.now {
        let mut next = followed.clone();
        if !next.now.is_empty() {
            next.left.insert(std::mem::take(&mut next.now));
        }
        next.now.clone_from(history);
        if let Err(error) = keep(&next) {
            return Some(format!(
                "plan {revision} of a new control state {history}: {error}"
            ));
        }
        *followed = next;
    }
    if set_by.history != *history || revision >= set_by.revision {
        return None;
    }
    Some(format!(
        "plan {revision} of control state {history} is older than plan {}, which the agent acted \
         on last, as after a restore of the control plane from an older backup",
        set_by.revision
    ))
}

impl Role {
    /// Whether `plan` may decide the role: it comes from the control state that
    /// the agent follows, or from a new one, and it is not older than the plan
    /// of the last decision there. When two plans in a row lose, the shard's
    /// health says so, and the log once: one that was under way while a newer
    /// one decided loses alone, and the next plan wins.
    pub(super) fn admits(&mut self, plan: &ClusterPlan, agent: &NodeAgent) -> bool {
        let node = agent.served(&self.shard_id).map(|shard| shard.node);
        let why = {
            let mut followed = agent.inner.followed.lock().expect("followed lock");
            match agent.followed(&mut followed) {
                Ok(followed) => {
                    let keep = |next: &Followed| agent.keep_followed(next);
                    why_it_loses(plan, &self.set_by, followed, keep)
                }
                Err(error) => Some(error),
            }
        };
        let Some(why) = why else {
            if self.set_by.lost.take().is_some() {
                node.inspect(|node| node.refuse_plans(None));
            }
            return true;
        };
        if self.set_by.lost.replace(plan.control_revision).is_some() {
            let why = format!(
                "the agent takes no plan for shard {:?}: {why}. Acting on such a plan could make \
                 a second copy the primary. Start the agent again once the plane is the one to \
                 follow",
                self.shard_id
            );
            let said = node.as_ref().and_then(|node| node.plan_refused()).is_some();
            if !said {
                eprintln!("node {:?}: {why}", agent.inner.config.node_id);
            }
            node.inspect(|node| node.refuse_plans(Some(why)));
        }
        false
    }

    /// `plan` has decided the role, whether that changed anything or not.
    pub(super) fn decided(&mut self, plan: &ClusterPlan) {
        self.set_by.history.clone_from(&plan.control_history);
        self.set_by.revision = plan.control_revision;
    }
}

impl NodeAgent {
    /// The control states followed so far, from disk the first time.
    fn followed<'a>(&self, held: &'a mut Option<Followed>) -> Result<&'a mut Followed, String> {
        if held.is_none() {
            let path = self.root()?.join(FOLLOWED_FILE);
            let followed = match std::fs::read_to_string(&path) {
                Ok(text) => toml::from_str(&text)
                    .map_err(|error| format!("read {}: {error}", path.display()))?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Followed::default(),
                Err(error) => return Err(format!("read {}: {error}", path.display())),
            };
            *held = Some(followed);
        }
        Ok(held.as_mut().expect("read above"))
    }

    fn keep_followed(&self, followed: &Followed) -> Result<(), String> {
        let root = self.root()?;
        let text = toml::to_string(followed).map_err(|error| format!("encode: {error}"))?;
        super::state::publish_toml(&root, &root.join(FOLLOWED_FILE), &text)
    }

    /// The role of `shard_id`, once no one else decides it. Other shards are
    /// decided meanwhile. Whoever holds it calls no other data node: a node
    /// that does not answer would hold up the shard's role that long.
    pub(super) async fn role_of(&self, shard_id: &str) -> Role {
        Role {
            shard_id: shard_id.to_string(),
            set_by: self.role_record(shard_id).lock_owned().await,
        }
    }

    /// [`Self::role_of`] when no one decides it now.
    fn try_role_of(&self, shard_id: &str) -> Option<Role> {
        let set_by = self.role_record(shard_id).try_lock_owned().ok()?;
        Some(Role {
            shard_id: shard_id.to_string(),
            set_by,
        })
    }

    fn role_record(&self, shard_id: &str) -> Arc<tokio::sync::Mutex<SetBy>> {
        let mut records = self.inner.roles.lock().expect("roles lock");
        Arc::clone(records.entry(shard_id.to_string()).or_default())
    }

    /// One pass of the lead loop: read the plan, and let clients write to each
    /// copy here that it makes the primary and that no move closes. The node
    /// runs this beside its worker, on the same interval.
    pub async fn lead_once(&self) -> Result<(), String> {
        self.lead_by(&self.plan().await?).await
    }

    /// Let the copy of the shard of `role` take rows of clients when `plan` may
    /// decide its role.
    async fn lead_one(&self, mut role: Role, plan: &ClusterPlan, failed: &mut Vec<String>) {
        if !role.admits(plan, self) {
            return;
        }
        let shard_id = role.shard_id.clone();
        let Some(shard) = self.served(&shard_id) else {
            return;
        };
        let led = self.take_the_lead(&shard, plan).await;
        // Also after a failure: an older plan must not undo a lead that got
        // part of the way. No path does today (each error of take_the_lead
        // comes before the shard's role changes), so this is defence.
        role.decided(plan);
        if let Err(error) = led {
            failed.push(format!("lead {shard_id:?}: {error}"));
        }
    }

    /// [`Self::lead_once`] by `plan`, which can be older than the one that
    /// decided a role here last: that shard is left as it is.
    ///
    /// A shard whose role someone else decides now does not hold up the others:
    /// it waits for the end of the pass, and one that leads already is left to
    /// the next pass.
    pub(super) async fn lead_by(&self, plan: &ClusterPlan) -> Result<(), String> {
        let node_id = &self.inner.config.node_id;
        let mut failed = Vec::new();
        let mut busy = Vec::new();
        for shard_id in self.shard_ids() {
            let closes = closes_for(node_id, &shard_id, plan).is_some();
            if closes || !self.is_primary_of(&shard_id, plan) {
                continue;
            }
            match self.try_role_of(&shard_id) {
                Some(role) => self.lead_one(role, plan, &mut failed).await,
                None => busy.push(shard_id),
            }
        }
        for shard_id in busy {
            let leads = self
                .served(&shard_id)
                .is_some_and(|shard| shard.node.leads_now());
            if !leads {
                let role = self.role_of(&shard_id).await;
                self.lead_one(role, plan, &mut failed).await;
            }
        }
        match failed.is_empty() {
            true => Ok(()),
            false => Err(failed.join("; ")),
        }
    }
}
