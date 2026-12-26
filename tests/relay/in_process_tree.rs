//! The leaves and relays of a tree served in this process, for the tests
//! that wait out a relay's shard timeout on a paused clock.

use super::child_loss::leaf_node;
use super::*;
use common::faulty_node::serve_faulty_in_process;
use common::in_process_node::serve_in_process;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::link::NodeLink;
use pipestream_search::relay::RelayService;

/// The shard timeout of a relay a silent child holds up.
pub(super) const RELAY_TIMEOUT_MS: u32 = 300;

/// The limits of a relay that goes on without a child after
/// [`RELAY_TIMEOUT_MS`].
pub(super) fn relay_limits() -> FanoutLimits {
    FanoutLimits {
        shard_timeout: std::time::Duration::from_millis(RELAY_TIMEOUT_MS.into()),
        ..Default::default()
    }
}

/// Every node of a tree by address, with the link that reaches it.
pub(super) struct InProcessTree {
    links: Vec<(String, NodeLink)>,
}

impl InProcessTree {
    /// A tree of the leaves [`leaves`] serves, each at its address with the
    /// faults a test switches.
    pub(super) fn with_leaves() -> (Self, [(String, Faults); N_LEAVES]) {
        let corpus = leaf_corpus();
        let mut tree = Self { links: Vec::new() };
        let leaves = std::array::from_fn(|leaf| {
            let faults = Faults::default();
            let node = leaf_node(&corpus, leaf);
            let (link, _task) = serve_faulty_in_process(node, faults.clone());
            (
                tree.serve(format!("in-process://leaf-{leaf}"), link),
                faults,
            )
        });
        (tree, leaves)
    }

    fn serve(&mut self, addr: String, link: NodeLink) -> String {
        self.links.push((addr.clone(), link));
        addr
    }

    /// A coordinator over nodes of the tree, given by address.
    pub(super) fn over(&self, children: &[&String]) -> CoordinatorServiceImpl {
        let children = children.iter().map(|child| child.to_string()).collect();
        self.links.iter().fold(
            CoordinatorServiceImpl::new(children),
            |over, (addr, link)| over.with_link(addr, link.clone()),
        )
    }

    /// Serve a relay that fans out through `coordinator`. Returns its
    /// address.
    pub(super) fn relay(&mut self, name: &str, coordinator: CoordinatorServiceImpl) -> String {
        let relay = RelayService::new(std::sync::Arc::new(coordinator));
        let relay = relay.into_server(pipestream_search::MAX_MESSAGE_BYTES);
        let (link, _task) = serve_in_process(relay);
        self.serve(format!("in-process://relay-{name}"), link)
    }
}
