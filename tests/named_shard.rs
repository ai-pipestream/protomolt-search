//! A call that names the shard it is meant for, held against the node that
//! gets it: every RPC of a node refuses the call when it is another shard.

mod common;

use common::start_empty_node;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::ShardIdentity;
use prost::Message;
use tonic::metadata::MetadataValue;
use tonic::{Code, Request, Status};

const PROTO: &str = include_str!("../proto/ai/protomolt/search/v1/search.proto");

/// The RPCs of `NodeService`, read from the contract, so that a new one is
/// tested without being added here.
fn node_rpcs() -> Vec<&'static str> {
    let service = PROTO.split("\nservice NodeService {").nth(1).unwrap();
    let service = service.split("\n}\n").next().unwrap();
    let rpcs = service.lines().filter_map(|line| {
        let declared = line.trim().strip_prefix("rpc ")?;
        declared.split('(').next()
    });
    rpcs.collect()
}

fn shard(collection: &str, slot_offset: u64) -> ShardIdentity {
    ShardIdentity {
        collection: collection.into(),
        slot_offset,
    }
}

/// Call `rpc` with one empty message, meant for `shard`.
async fn call(addr: &str, rpc: &str, shard: &ShardIdentity) -> Result<(), Status> {
    let channel = tonic::transport::Endpoint::from_shared(addr.to_string()).unwrap();
    let mut client = tonic::client::Grpc::new(channel.connect().await.unwrap());
    let mut request = Request::new(());
    let name = MetadataValue::from_bytes(&shard.encode_to_vec());
    let metadata = request.metadata_mut();
    metadata.insert_bin("x-protomolt-shard-bin", name);
    client.ready().await.unwrap();
    let path = format!("/ai.protomolt.search.v1.NodeService/{rpc}");
    let codec = tonic_prost::ProstCodec::<(), ()>::default();
    let answer = client.unary(request, path.parse().unwrap(), codec).await;
    answer.map(|_| ())
}

fn refused_for_its_name(answer: &Result<(), Status>) -> bool {
    let Err(status) = answer else { return false };
    status.code() == Code::Unavailable && status.message().contains("the call is meant for")
}

#[tokio::test]
async fn every_rpc_of_a_node_refuses_a_call_meant_for_another_shard() {
    let own = shard("law", 1_000);
    let (addr, _server) = start_empty_node(NodeConfig {
        collection: own.collection.clone(),
        slot_offset: own.slot_offset,
        ..Default::default()
    })
    .await;
    let rpcs = node_rpcs();
    assert!(rpcs.len() > 40, "{rpcs:?}");
    assert!(rpcs.contains(&"IngestMapped") && rpcs.contains(&"Health"));
    for rpc in rpcs {
        for other in [shard("law", 0), shard("", 1_000), shard("", 0)] {
            let answer = call(&addr, rpc, &other).await;
            assert!(refused_for_its_name(&answer), "{rpc} {other:?}: {answer:?}");
        }
        let answer = call(&addr, rpc, &own).await;
        assert!(!refused_for_its_name(&answer), "{rpc}: {answer:?}");
    }
}
