//! The serving path: a collapse scan answers for the rows it could score,
//! and a coordinator claims colocation only when every shard it consulted
//! did, through a relay or not.

use super::fleet::*;
use super::*;

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::pb::search_service_server::SearchService as _;
use pipestream_search::pb::{QueryStatus, SearchRequest, SearchResponse};
use pipestream_search::placement::{Placement, PlacementNodeConfig, PlacementTreeConfig};
use pipestream_search::segments::SegmentCatalog;

/// A coordinator over the shards at `addrs`, on the unary path or on the
/// streaming one.
fn coordinator(addrs: &[&str], stream: bool) -> CoordinatorServiceImpl {
    let addrs = addrs.iter().map(|addr| addr.to_string()).collect();
    CoordinatorServiceImpl::new(addrs).with_stream_search(stream)
}

/// A collapse search through `coordinator` over the rows `filter` admits:
/// every row when it is empty.
async fn collapse_through(coordinator: &CoordinatorServiceImpl, filter: &str) -> SearchResponse {
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: K,
        vector: chunk_vector(0),
        collapse_parents: true,
        filter: filter.to_string(),
        ..Default::default()
    };
    let response = coordinator.search(Request::new(request)).await.unwrap();
    response.into_inner()
}

/// A collapse search over the shards at `addrs`, on the unary path and on
/// the streaming one.
async fn collapse(addrs: &[&str]) -> [SearchResponse; 2] {
    [
        collapse_through(&coordinator(addrs, false), "").await,
        collapse_through(&coordinator(addrs, true), "").await,
    ]
}

/// Whether the fleet at `addrs` claims colocation: `[unary, streaming]`.
async fn claims(addrs: &[&str]) -> [bool; 2] {
    collapse(addrs)
        .await
        .map(|response| response.parents_colocated)
}

/// A relay serving `children` as one shard.
async fn relay_over(children: &[&str]) -> (String, NodeTask) {
    let children = children.iter().map(|child| child.to_string()).collect();
    let (addr, _relay, handle) = pipestream_search::harness::start_relay(children).await;
    (addr, handle)
}

/// `coordinator` placed by year: its shard 0 holds the rows before 2000
/// and its shard 1 the rest, so a filter on later years skips shard 0.
fn placed_by_year(coordinator: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
    let leaf = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.to_string(),
        cel: cel.map(str::to_string),
        shards: 1,
        ..Default::default()
    };
    let tree = PlacementTreeConfig {
        column: "placement".to_string(),
        level_bits: 0,
        nodes: vec![leaf("old", Some("year < 2000")), leaf("rest", None)],
    };
    let placement = Placement::validate(&tree).unwrap();
    let codes = ["old", "rest"].map(|name| Some(placement.leaf_by_name(name).unwrap().code));
    coordinator
        .with_topology_generation(1)
        .with_shard_pruning(true)
        .with_hot_topology_placed(vec![Some((0, u64::MAX)); 2], Some((tree, codes.to_vec())))
        .unwrap()
}

/// Rewrite the shard's published manifest so every sealed segment claims
/// the proof it sealed without, as a stale or damaged bit would.
fn force_proof(index_path: &Path) {
    let manifest = SegmentCatalog::manifest_path(&segments_root(index_path));
    let mut set: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
    let segments = set["segments"].as_array_mut().unwrap();
    assert!(!segments.is_empty(), "nothing sealed to force");
    for segment in segments {
        assert_eq!(segment["parents_colocated"], false);
        segment["parents_colocated"] = true.into();
    }
    std::fs::write(&manifest, serde_json::to_vec_pretty(&set).unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fleet_claims_colocation_only_while_every_shard_proves_it() {
    let dir = tempdir("fleet-routed");
    let paths = [dir.join("shard-0.tv"), dir.join("shard-1.tv")];
    let mut shards = [
        start_shard(Some(&paths[0]), 0).await,
        start_shard(Some(&paths[1]), 1).await,
    ];
    // As routed ingest places them: each parent's chunks all reach one
    // shard under its key.
    for row in 0..8 {
        let p = row as u64 % 4;
        shards[p as usize % 2].chunk(p, true, row).await;
    }
    // Shard 0 answers from a sealed segment, shard 1 from its tail.
    shards[0].client.flush(FlushRequest {}).await.unwrap();
    let addrs = [shards[0].addr.clone(), shards[1].addr.clone()];
    let flat = [addrs[0].as_str(), addrs[1].as_str()];
    let (relay, relay_task) = relay_over(&flat).await;
    assert_eq!(claims(&flat).await, [true, true], "routed shards prove it");
    assert_eq!(
        claims(&[relay.as_str()]).await,
        [true, true],
        "and through a relay"
    );

    // One raw lineage row in shard 1's tail: the next scan serves a row
    // whose parent may hold rows elsewhere, and says so.
    shards[1].chunk(9, false, 8).await;
    assert_eq!(claims(&flat).await, [false, false], "one shard cannot");
    assert_eq!(
        claims(&[relay.as_str()]).await,
        [false, false],
        "nor its relay"
    );
    assert_eq!(
        claims(&flat[..1]).await,
        [true, true],
        "shard 0 alone still proves its own rows"
    );
    relay_task.abort();
    for shard in shards {
        shard.handle.abort();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forced_bit_on_one_shard_does_not_claim_a_split_parent_whole() {
    let dir = tempdir("fleet-forced");
    let paths = [dir.join("shard-0.tv"), dir.join("shard-1.tv")];
    let mut shards = [
        start_shard(Some(&paths[0]), 0).await,
        start_shard(Some(&paths[1]), 1).await,
    ];
    // Raw lineage ingest splits parent 7 over both shards; each also
    // holds a parent of its own.
    let mut split = BTreeSet::new();
    for (row, shard) in shards.iter_mut().enumerate() {
        split.insert(shard.chunk(7, false, row).await);
        shard.chunk(row as u64, false, 2 + row).await;
        shard.client.flush(FlushRequest {}).await.unwrap();
        assert!(!catalog(&paths[row]).parents_colocated());
    }
    assert_eq!(split.len(), 2, "one chunk of parent 7 on each shard");

    // Shard 0 comes back claiming the proof it never had.
    let [stale, honest] = shards;
    stale.handle.abort();
    let _ = stale.handle.await;
    drop(stale.client);
    force_proof(&paths[0]);
    let (forced, forced_task) = common::start_opened_node(shard_config(Some(&paths[0]), 0)).await;
    assert_eq!(
        claims(&[forced.as_str()]).await,
        [true, true],
        "the forced bit serves"
    );

    let fleet = [forced.as_str(), honest.addr.as_str()];
    let (relay, relay_task) = relay_over(&fleet).await;
    for addrs in [&fleet[..], &[relay.as_str()][..]] {
        let [unary, streamed] = collapse(addrs).await;
        assert!(!unary.parents_colocated, "shard 1 refuses the claim");
        assert!(!streamed.parents_colocated, "shard 1 refuses the claim");
        // Collapse still returns the split parent once, with its chunk
        // from each shard.
        let group = streamed
            .groups
            .iter()
            .find(|group| group.parent_id == parent_id(7))
            .expect("parent 7 is returned");
        let chunks: BTreeSet<u64> = group.chunks.iter().map(|hit| hit.vector_id).collect();
        assert_eq!(chunks, split);
        assert_eq!(unary.hits.len(), 3, "three parents, each returned once");
    }
    relay_task.abort();
    forced_task.abort();
    honest.handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parent_keyed_onto_two_shards_is_split_unseen() {
    let dir = tempdir("fleet-miskeyed");
    let mut shards = [
        start_shard(Some(&dir.join("shard-0.tv")), 0).await,
        start_shard(Some(&dir.join("shard-1.tv")), 1).await,
    ];
    // Against routed ingest's convention, parent 7's chunks reach both
    // shards under its key. No node checks where a key routes, so each
    // shard answers for its rows.
    let mut split = BTreeSet::new();
    for (row, shard) in shards.iter_mut().enumerate() {
        split.insert(shard.chunk(7, true, row).await);
    }
    let fleet = [shards[0].addr.as_str(), shards[1].addr.as_str()];
    let [unary, streamed] = collapse(&fleet).await;
    assert!(unary.parents_colocated, "the claim rests on the convention");
    assert!(streamed.parents_colocated, "on the streaming path too");
    assert_eq!(unary.hits.len(), 1, "the unary path returns parent 7 once");
    let chunks = streamed.groups[0].chunks.iter().map(|hit| hit.vector_id);
    assert_eq!(
        chunks.collect::<BTreeSet<u64>>(),
        split,
        "parent 7 is split"
    );
    for shard in shards {
        shard.handle.abort();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_the_filter_skips_is_left_out_of_the_claim() {
    let dir = tempdir("fleet-placed");
    let mut shards = [
        start_shard(Some(&dir.join("shard-0.tv")), 0).await,
        start_shard(Some(&dir.join("shard-1.tv")), 1).await,
    ];
    // Parent 0's routed chunks are on shard 1 and one raw chunk of it
    // sits on shard 0, so shard 0 cannot answer for its rows.
    shards[0].dated_chunk(0, false, 0, Some(1990)).await;
    for row in 1..5 {
        let p = row as u64 % 2;
        shards[1].dated_chunk(p, true, row, Some(2015)).await;
    }
    let fleet = [shards[0].addr.as_str(), shards[1].addr.as_str()];
    let placed = placed_by_year(coordinator(&fleet, false));
    let (relay, _relay, relay_task) = pipestream_search::harness::start_relay_over(placed).await;
    for stream in [false, true] {
        let flat = placed_by_year(coordinator(&fleet, stream));
        let relayed = coordinator(&[relay.as_str()], stream);
        for through in [&flat, &relayed] {
            let every_row = collapse_through(through, "").await;
            assert_eq!(every_row.hits.len(), 2, "parent 0 is returned once");
            assert!(!every_row.parents_colocated, "shard 0 is consulted");
            // The filter skips shard 0: its chunk of parent 0 is neither
            // served nor covered by the claim.
            let recent = collapse_through(through, "year >= 2010").await;
            assert_eq!(recent.hits.len(), 2, "both of shard 1's parents");
            assert!(recent.parents_colocated, "only shard 1 is consulted");
        }
    }
    relay_task.abort();
    for shard in shards {
        shard.handle.abort();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_collapse_scan_answers_for_its_rows() {
    let dir = tempdir("fleet-plain");
    let mut shard = start_shard(Some(&dir.join("shard-0.tv")), 0).await;
    for row in 0..4 {
        shard.chunk(row as u64 % 2, true, row).await;
    }
    assert_eq!(shard_answers(&mut shard.client, true).await, [true; 3]);
    assert_eq!(
        shard_answers(&mut shard.client, false).await,
        [false; 3],
        "a plain scan tags no parents and vouches for none"
    );
    for stream in [false, true] {
        let request = SearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            k: K,
            vector: chunk_vector(0),
            ..Default::default()
        };
        let plain = coordinator(&[shard.addr.as_str()], stream)
            .search(Request::new(request))
            .await
            .unwrap();
        assert!(!plain.into_inner().parents_colocated, "nor does its fleet");
    }
    shard.handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_that_went_on_without_a_shard_claims_no_colocation() {
    let dir = tempdir("fleet-partial");
    let faults = common::faulty_node::Faults::default();
    let node = NodeServiceImpl::new(None, shard_config(Some(&dir.join("shard-1.tv")), 1));
    let (addr, handle) = common::faulty_node::serve_faulty(node, faults.clone()).await;
    let mut shards = [
        start_shard(Some(&dir.join("shard-0.tv")), 0).await,
        calibrated(addr, handle).await,
    ];
    for row in 0..8 {
        let p = row as u64 % 4;
        shards[p as usize % 2].chunk(p, true, row).await;
    }
    let addrs = [shards[0].addr.clone(), shards[1].addr.clone()];
    let flat = [addrs[0].as_str(), addrs[1].as_str()];
    let (relay, relay_task) = relay_over(&flat).await;
    assert_eq!(claims(&flat).await, [true, true], "both shards prove it");
    assert_eq!(claims(&[relay.as_str()]).await, [true, true]);

    // Shard 1 fails its scans. Shard 0 still proves its own rows, but the
    // answer lacks a shard it consulted, so it claims nothing. The last
    // cases lose the shard at the backend read, so no search asks it:
    // that is still not a shard the filter ruled out.
    faults.refuse("SearchShard", tonic::Code::Unavailable);
    faults.refuse("StreamSearch", tonic::Code::Unavailable);
    for (fleet, stream, lost_early) in [
        (&flat[..], false, false),
        (&flat[..], true, false),
        (&[relay.as_str()], false, false),
        (&[relay.as_str()], true, false),
        (&flat[..], true, true),
        (&flat[..], false, true),
    ] {
        if lost_early {
            faults.refuse("GetVectorBackend", tonic::Code::Unavailable);
        }
        let asked_before = ["StreamSearch", "SearchShard"].map(|rpc| faults.calls(rpc));
        let partial = coordinator(fleet, stream).with_allow_partial_results(true);
        let response = collapse_through(&partial, "").await;
        let case = format!(
            "{} shards, streaming {stream}, lost early {lost_early}",
            fleet.len()
        );
        assert_eq!(response.status, QueryStatus::Warn as i32, "{case}");
        assert!(!response.hits.is_empty(), "{case}");
        assert!(!response.parents_colocated, "{case}");
        let asked = ["StreamSearch", "SearchShard"].map(|rpc| faults.calls(rpc));
        let searched = (asked[0] > asked_before[0], asked[1] > asked_before[1]);
        let expected = (stream && !lost_early, !stream && !lost_early);
        assert_eq!(searched, expected, "{case}");
    }
    relay_task.abort();
    for shard in shards {
        shard.handle.abort();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_without_a_segment_catalog_proves_nothing() {
    let mut shard = start_shard(None, 0).await;
    for row in 0..4 {
        shard.chunk(row as u64 % 2, true, row).await;
    }
    assert_eq!(
        claims(&[shard.addr.as_str()]).await,
        [false, false],
        "routed rows on an in-memory shard carry no persisted proof"
    );
    shard.handle.abort();
}
