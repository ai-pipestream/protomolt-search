//! An agent of a test that ends before another one opens its shards again.

use std::net::TcpListener;
use std::time::{Duration, Instant};

use pipestream_search::node_agent::NodeAgent;

/// Stop `agent`, and return once the ports of its placed `shards` are free.
/// `NodeAgent::stop` alone returns while their servers still end, and an agent
/// that opens the shards then finds the ports taken.
pub async fn stop_agent(agent: &NodeAgent, shards: &[&str]) {
    agent.stop();
    for shard in shards {
        let addr = agent.shard_addr(shard).expect("the agent has the shard");
        let host = addr.strip_prefix("http://").expect("an http:// address");
        let began = Instant::now();
        while let Err(error) = TcpListener::bind(host) {
            let waited = began.elapsed();
            assert!(waited < Duration::from_secs(5), "{shard}: {error}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
