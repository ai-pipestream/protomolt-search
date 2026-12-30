//! A shard that goes round three nodes that are emptied in turn.

use std::path::Path;

use tonic::transport::Channel;

use super::closed_tests::over;
use super::host::node_health;
use super::lifecycle_tests::channel_to;
use super::moves_tests::{lose, on_record_as_primary};
use super::split::retry_tests::{add_rows, agent_with, directory, fill, ROWS};
use super::{NodeAgent, PlacedShard};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::{DrainNodeRequest, ShardReplicaRole};

/// The plane client, its clock and the agents of `a`, `b` and `c`.
type Three = (
    ClusterControlClient<Channel>,
    DurableControlPlane,
    [NodeAgent; 3],
);

/// The plane with three nodes registered, and shard s0 on `b` the way the plane
/// has it after a copy: `b`'s file describes a finished copy that leads, and the
/// plane's record names `b` the primary. No placement action made this copy, so
/// the record is set with ForcePromoteReplica; there is no other copy to lose
/// records to.
async fn three_with_s0_on_b(dir: &Path) -> Three {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 3,
        split_rows: u64::MAX,
        compact_segments: u32::MAX,
        merge_rows: 0,
        ..Default::default()
    });
    let clock = plane.with_a_still_clock();
    let plane = channel_to(ClusterControlService::new(clock.clone()).into_server(1 << 20));
    let mut control = ClusterControlClient::new(plane.clone());
    let agents = ["a", "b", "c"].map(|node_id| {
        let agent = agent_with(&dir.join(node_id), node_id, "http://plane", Vec::new());
        over(plane.clone(), agent.inner.config.clone())
    });
    for agent in &agents {
        agent.inner.disk.set((1 << 40, 1 << 30)).unwrap();
    }
    let [a, b, c] = &agents;
    let placed = PlacedShard {
        shard_id: "s0".into(),
        hash_hi: u64::MAX,
        slot_limit: Some(1 << 20),
        ready: true,
        leads: true,
        open: true,
        ..Default::default()
    };
    let addr = b.serve_placed(placed).await.unwrap();
    b.takes_writes_for(&["s0"]);
    fill(&addr).await;
    b.register().await.unwrap();
    b.report_all().await.unwrap();
    on_record_as_primary(&mut control, "s0", "b").await;
    a.register().await.unwrap();
    c.register().await.unwrap();
    (control, clock, agents)
}

/// What each node holds of s0 after step `nth`.
async fn print_copies(nth: usize, agents: &[NodeAgent]) {
    for agent in agents {
        let placed = agent.placed("s0").map(|it| {
            (
                it.image_of,
                it.cursor_generation,
                it.cursor_clock,
                it.source_generation,
            )
        });
        let Some(addr) = agent.shard_addr("s0") else {
            println!("step {nth} {}: no copy", agent.node_id());
            continue;
        };
        let health = node_health(&addr, Default::default()).await.unwrap();
        println!(
            "step {nth} {}: {placed:?} log {} rows {}",
            agent.node_id(),
            health.wal_generation,
            health.document_slots
        );
    }
}

/// Three nodes, each with a copy, that are emptied and come back in turn, and one
/// of them is away for a while. A copy that is removed and made again has a log
/// with the number of the one before, and `b` has read that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_goes_round_nodes_that_are_emptied_in_turn() {
    let dir = directory("in-turn");
    let (mut control, clock, agents) = three_with_s0_on_b(&dir).await;
    let [a, b, c] = &agents;
    let rounds = async |nodes: &[&NodeAgent]| {
        let mut said = Vec::new();
        for agent in nodes.repeat(6) {
            let reported = agent.report_all().await.map(|_| ());
            for done in [reported, agent.run_once().await] {
                if let Err(error) = done {
                    said.push(format!("{}: {error}", agent.node_id()));
                }
            }
        }
        said
    };
    let primary = async || {
        let mut copies = c.plan().await.unwrap().replicas;
        copies.retain(|copy| copy.role() == ShardReplicaRole::Primary);
        assert_eq!(copies.len(), 1);
        copies.remove(0)
    };
    rounds(&[b, a, c]).await;
    let mut taken = 0;
    // Who is emptied, who takes over, who is there, and who is lost before.
    let steps: [(&NodeAgent, &str, &[&NodeAgent], bool); 4] = [
        (b, "a", &[a, c], false),
        (a, "c", &[c], true),
        (c, "a", &[a, b], false),
        (a, "b", &[b, c], false),
    ];
    for (nth, (emptied, to, others, is_b_lost)) in steps.into_iter().enumerate() {
        if is_b_lost {
            lose(&clock, b, &[a, c]).await;
        }
        for row in 0..2 {
            let addr = primary().await.addr;
            let row = format!("row {row} of step {nth}");
            add_rows(&addr, &[row]).await.unwrap();
            taken += 1;
        }
        let request = DrainNodeRequest {
            node_id: emptied.node_id().into(),
            lease_token: emptied.lease().unwrap().lease_token,
            collection: String::new(),
        };
        control.drain_node(request).await.unwrap();
        let there: Vec<_> = [emptied]
            .into_iter()
            .chain(others.iter().copied())
            .collect();
        let said = rounds(&there).await;
        println!("step {nth}: {said:#?}");
        let last = said.last();
        assert!(emptied.shard_ids().is_empty(), "step {nth}: {last:?}");
        let now = primary().await;
        assert_eq!(
            (now.node_id.as_str(), now.rows),
            (to, ROWS + taken),
            "{nth}"
        );
        emptied.register().await.unwrap();
        if is_b_lost {
            b.register().await.unwrap();
        }
        let said = rounds(&[a, b, c]).await;
        println!("step {nth}, all are back: {said:#?}");
        print_copies(nth, &agents).await;
    }
    for agent in &agents {
        agent.stop();
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
