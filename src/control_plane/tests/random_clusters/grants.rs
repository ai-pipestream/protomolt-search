//! Which node takes the writes of a shard, by the lease that it goes by.

use super::*;

/// What every node asks for.
const LEASE: u64 = 10_000;

impl Node {
    /// Whether it takes a client's write for the shard, as far as its lease goes.
    pub(super) fn may_write(&self, shard_id: &str, now: u64) -> bool {
        let grant = grant_of(&self.lease, shard_id);
        grant.is_some_and(|outlasts| outlasts || now < self.asked + self.lease.lease_ms)
    }

    /// Whether the write of a client gets into the copy.
    fn lets_clients_in(&self, shard_id: &str, now: u64) -> bool {
        let is_open = |held: &ShardReplicaState| held.ready && held.closed_for == 0;
        let writes = self.writes.get(shard_id);
        self.disk.get(shard_id).is_some_and(is_open)
            && !writes.is_some_and(|writes| writes.follows)
            && self.may_write(shard_id, now)
    }

    /// Whether `plan` has something for the node that it goes by another lease for.
    fn is_due(&self, shard_id: &str, plan: &ClusterPlan) -> bool {
        let node_id = &self.lease.node_id;
        match grant_of(&self.lease, shard_id) {
            None => moves::is_primary(plan, node_id, shard_id),
            Some(outlasts) => {
                let mut copies = plan.replicas.iter();
                let mut actions = plan.actions.iter();
                let is_other = |one: &ShardReplicaState| {
                    one.shard_id == shard_id && one.node_id != *node_id && !one.removed
                };
                let is_copy = |one: &PlacementAction| {
                    one.shard_id == shard_id && one.kind() == PlacementActionKind::CopyReplica
                };
                outlasts && (copies.any(is_other) || actions.any(is_copy))
            }
        }
    }

    /// Whether the node loses something with `next` that the plane counts on.
    fn gives_back(&self, next: &NodeLease) -> bool {
        let mut grants = self.lease.write_grants.iter();
        grants.any(|had| {
            let has = grant_of(next, &had.shard_id);
            has.is_none_or(|outlasts| had.outlasts_lease && !outlasts)
        })
    }
}

fn grant_of(lease: &NodeLease, shard_id: &str) -> Option<bool> {
    let mut grants = lease.write_grants.iter();
    let grant = grants.find(|grant| grant.shard_id == shard_id);
    grant.map(|grant| grant.outlasts_lease)
}

impl Cluster {
    /// The node renews its lease, or takes another one if the plane no longer has
    /// that. The answer can get lost. Then the node goes by the one before.
    pub(super) fn renew(&mut self, at: usize, capacity: Option<NodeCapacity>) {
        loop {
            let node = &self.nodes[at];
            let request = RenewNodeLeaseRequest {
                collection: String::new(),
                node_id: node.lease.node_id.clone(),
                lease_token: node.lease.lease_token,
                capacity: capacity.clone(),
                lease_ms: LEASE,
                grants_revision: node.lease.control_revision,
            };
            let renewed = self.plane.renew(request, self.now);
            let next = renewed.unwrap_or_else(|_| self.register(at));
            if self.is_unheard() {
                self.tell(format!("{} hears no answer,", next.node_id));
                return;
            }
            let node = &mut self.nodes[at];
            let gives_back = node.gives_back(&next);
            (node.lease, node.asked) = (next, self.now);
            if !gives_back {
                return;
            }
        }
    }

    fn register(&mut self, at: usize) -> NodeLease {
        let plan = self.plan();
        let held = &self.nodes[at].lease;
        let mut nodes = plan.nodes.iter();
        let on_record = nodes.find(|node| node.node_id == held.node_id);
        let is_lost = on_record.is_none_or(|node| node.state() == ClusterNodeState::Expired);
        let request = RegisterNodeRequest {
            collection: String::new(),
            node_id: held.node_id.clone(),
            addr: format!("http://{}", held.node_id),
            capacity: Some(NodeCapacity {
                disk_bytes: 1_000,
                failure_domain: held.node_id.clone(),
                ..Default::default()
            }),
            lease_ms: LEASE,
            grants_revision: held.control_revision,
        };
        self.nodes[at].losses += usize::from(is_lost);
        self.plane.register(request, self.now).unwrap()
    }

    /// The node starts again. It asks for a lease until it has one, before it takes
    /// a write and before it says what it has.
    pub(super) fn start(&mut self, at: usize) {
        let node = &mut self.nodes[at];
        node.round.clear();
        (node.seen, node.done) = (None, None);
        node.lease.control_revision = 0;
        let lease = self.register(at);
        let node = &mut self.nodes[at];
        (node.lease, node.asked) = (lease, self.now);
    }

    /// The node has just read `plan`, and renews its lease when that says so.
    pub(super) fn take_what_is_due(&mut self, at: usize, plan: &ClusterPlan) {
        let node = &self.nodes[at];
        let mut shard_ids = node.disk.keys();
        if shard_ids.any(|shard_id| node.is_due(shard_id, plan)) {
            self.renew(at, None);
        }
    }

    /// Whether the node of `primary` is lost and has never said that it knew of
    /// another copy. It could have gone on without a lease for all that the plane
    /// can tell, and the plan says that this one has to come back.
    pub(super) fn waits_for_a_lost_writer(
        &self,
        primary: &ShardReplicaState,
        plan: &ClusterPlan,
    ) -> bool {
        let mut nodes = self.nodes.iter();
        let mut refused = plan.refused_actions.iter();
        !nodes.any(|node| node.lease.node_id == primary.node_id)
            && refused.any(|refused| {
                refused.shard_id == primary.shard_id
                    && refused.reason.contains("has to come back first")
            })
    }

    /// No node takes a write for a shard that another one has.
    pub(super) fn assert_one_writer(&self) {
        let plan = self.plan();
        for node in &self.nodes {
            for shard_id in node.disk.keys() {
                let primaries = plan.replicas.iter().filter(|one| {
                    one.shard_id == *shard_id && one.role() == ShardReplicaRole::Primary
                });
                for primary in primaries.filter(|one| one.node_id != node.lease.node_id) {
                    assert!(
                        !node.lets_clients_in(shard_id, self.now),
                        "{} takes writes for {shard_id}, and {} has it\n{}",
                        node.lease.node_id,
                        primary.node_id,
                        self.told
                    );
                }
            }
        }
    }
}
