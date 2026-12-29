//! The leases of the nodes.

use super::*;

impl Cluster {
    /// The node renews its lease, or takes another one if the plane no longer has
    /// that.
    pub(super) fn renew(&mut self, at: usize) {
        let held = &self.nodes[at].lease;
        let request = RenewNodeLeaseRequest {
            node_id: held.node_id.clone(),
            lease_token: held.lease_token,
            lease_ms: 10_000,
            ..Default::default()
        };
        let renewed = self.plane.renew(request, self.now);
        self.nodes[at].lease = renewed.unwrap_or_else(|_| self.register(at));
    }

    fn register(&mut self, at: usize) -> NodeLease {
        let id = self.nodes[at].lease.node_id.clone();
        let plan = self.plan();
        let on_record = plan.nodes.iter().find(|node| node.node_id == id);
        let is_lost = on_record.is_none_or(|node| node.state() == ClusterNodeState::Expired);
        self.nodes[at].losses += usize::from(is_lost);
        register(&self.plane, &id, &format!("http://{id}"), &id, self.now)
    }

    /// The node starts again. It asks for a lease before it says what it has, and
    /// the plane does not go by what it has said before.
    pub(super) fn start(&mut self, at: usize) {
        let node = &mut self.nodes[at];
        node.round.clear();
        (node.seen, node.done) = (None, None);
        self.nodes[at].lease = self.register(at);
    }
}
