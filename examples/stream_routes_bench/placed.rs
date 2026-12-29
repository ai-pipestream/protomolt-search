//! A relay whose shards are placed by a tree, and a filter that rules out the
//! first half of them.

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::start_relay_over;
use pipestream_search::placement::{Placement, PlacementNodeConfig, PlacementTreeConfig};
use pipestream_search::relay::RelayService;

use super::shard::SHARD_COLUMN;

pub struct PlacedRelay {
    pub addr: String,
    pub filter: String,
    _relay: RelayService,
}

pub async fn start_relay(shards: &[String]) -> Result<PlacedRelay, String> {
    let half = shards.len() / 2;
    if half == 0 {
        return Err("--over=relay wants at least two shards".into());
    }
    let leaf = |name: &str, cel: Option<String>, shards: usize| PlacementNodeConfig {
        name: name.into(),
        cel,
        shards: shards as u32,
        ..Default::default()
    };
    let tree = PlacementTreeConfig {
        column: "placement".into(),
        level_bits: 0,
        nodes: vec![
            leaf("low", Some(format!("{SHARD_COLUMN} < {half}")), half),
            leaf("high", None, shards.len() - half),
        ],
    };
    let placement = Placement::validate(&tree).map_err(|e| e.to_string())?;
    let code = |name| placement.leaf_by_name(name).map(|leaf| leaf.code);
    let codes = (0..shards.len())
        .map(|shard| code(if shard < half { "low" } else { "high" }))
        .collect();
    let ranges = vec![Some((0, u64::MAX)); shards.len()];
    let below = CoordinatorServiceImpl::new(shards.to_vec())
        .with_topology_generation(1)
        .with_hot_topology_placed(ranges, Some((tree, codes)))?;
    let (addr, relay, _) = start_relay_over(below).await;
    Ok(PlacedRelay {
        addr,
        filter: format!("{SHARD_COLUMN} >= {half}"),
        _relay: relay,
    })
}
