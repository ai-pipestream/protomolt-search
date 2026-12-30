//! The connections of this node to its peers.

use super::*;
use crate::http2::Keepalive;

type PeerClient = RaftTransportClient<Channel>;

/// The library asks for a network of its own for each vote and each read barrier, and
/// gives the peer one heartbeat interval to answer. The TLS handshake of a new
/// connection would have to fit in there as well, for every admission. So all short
/// calls to a peer go over one connection.
pub(super) struct Connections {
    client_tls: ClientTls,
    limits: TransportLimits,
    /// A peer whose machine is gone closes nothing. Its connection ends when a ping
    /// stays unanswered, and the next call dials again.
    keepalive: Keepalive,
    for_calls: Mutex<BTreeMap<NodeId, (String, PeerClient)>>,
}

impl Connections {
    pub(super) fn new(
        client_tls: ClientTls,
        limits: TransportLimits,
        keepalive: Keepalive,
    ) -> Self {
        Self {
            client_tls,
            limits,
            keepalive,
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
        let client = self.dial(addr)?;
        dialed.insert(target, (addr.to_string(), client.clone()));
        Ok(client)
    }

    /// A connection of its own, dialed with the first call and again after a failure.
    pub(super) fn dial(&self, addr: &str) -> Result<PeerClient, String> {
        let url = secure_url(addr, Some(&self.client_tls));
        let endpoint = Endpoint::from_shared(url).map_err(|e| format!("raft peer address: {e}"))?;
        let connect_timeout = Duration::from_millis(self.limits.connect_timeout_ms);
        let endpoint = crate::http2::calling(endpoint, self.keepalive)
            .connect_timeout(connect_timeout)
            .tcp_nodelay(true);
        let endpoint = apply_client_tls(endpoint, Some(&self.client_tls))?;
        Ok(RaftTransportClient::new(endpoint.connect_lazy())
            .max_decoding_message_size(self.limits.max_message_bytes)
            .max_encoding_message_size(self.limits.max_message_bytes))
    }
}
