//! The connections of this node to its peers.

use super::*;
use crate::http2::Keepalive;

type PeerClient = RaftTransportClient<Channel>;

/// The pings on the connections to a peer.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Pings {
    pub(crate) for_calls: Keepalive,
    /// A ping waits behind the chunk that is being sent. Its time must be that of a
    /// chunk, or a slow line would never bring a whole one over.
    pub(crate) for_snapshots: Keepalive,
}

/// The library asks for a network of its own for each vote and each read barrier, and
/// gives the peer one heartbeat interval to answer. The TLS handshake of a new
/// connection would have to fit in there as well, for every admission. So all short
/// calls to a peer go over one connection.
pub(super) struct Connections {
    client_tls: ClientTls,
    limits: TransportLimits,
    /// A peer whose machine is gone closes nothing. Its connection ends when a ping
    /// stays unanswered, and the next call dials again.
    pings: Pings,
    for_calls: Mutex<BTreeMap<NodeId, (String, PeerClient)>>,
}

impl Connections {
    pub(super) fn new(client_tls: ClientTls, limits: TransportLimits, pings: Pings) -> Self {
        Self {
            client_tls,
            limits,
            pings,
            for_calls: Mutex::default(),
        }
    }

    pub(super) fn limits(&self) -> &TransportLimits {
        &self.limits
    }

    /// The connection for short calls to `target`, which is at `addr` now.
    pub(super) fn for_calls(&self, target: NodeId, addr: &str) -> Result<PeerClient, String> {
        let mut dialed = self.for_calls.lock().expect("peer connections lock");
        if let Some((_, client)) = dialed.get(&target).filter(|(at, _)| at == addr) {
            return Ok(client.clone());
        }
        let client = self.dial(addr, self.pings.for_calls)?;
        dialed.insert(target, (addr.to_string(), client.clone()));
        Ok(client)
    }

    /// A connection for the chunks of snapshots to the peer at `addr`.
    pub(super) fn for_snapshots(&self, addr: &str) -> Result<PeerClient, String> {
        self.dial(addr, self.pings.for_snapshots)
    }

    /// A connection of its own, dialed with the first call and again after a failure.
    fn dial(&self, addr: &str, keepalive: Keepalive) -> Result<PeerClient, String> {
        let url = secure_url(addr, Some(&self.client_tls));
        let endpoint = Endpoint::from_shared(url).map_err(|e| format!("raft peer address: {e}"))?;
        let connect_timeout = Duration::from_millis(self.limits.connect_timeout_ms);
        let endpoint = crate::http2::calling(endpoint, keepalive);
        let endpoint = apply_client_tls(endpoint, Some(&self.client_tls))?;
        let channel = crate::http2::dialing(endpoint, connect_timeout);
        Ok(RaftTransportClient::new(channel)
            .max_decoding_message_size(self.limits.max_message_bytes)
            .max_encoding_message_size(self.limits.max_message_bytes))
    }
}
