//! The serving path: a collapse scan answers for the rows it served, and a
//! coordinator claims colocation only when every shard it consulted did,
//! through a relay or not.

use super::*;

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::pb::search_service_server::SearchService as _;
use pipestream_search::pb::{
    search_shard_request, search_shard_response, stream_search_request, stream_search_response,
    AddVectorsRequest, IntegerValue, SearchRequest, SearchResponse, SearchShardRequest,
    StartShardSearch, StartStreamSearch, StreamSearchRequest,
};
use pipestream_search::placement::{Placement, PlacementNodeConfig, PlacementTreeConfig};
use pipestream_search::segments::SegmentCatalog;

const DIM: usize = 8;
/// Shard `n` assigns global ids from `n * STRIDE`.
const STRIDE: u64 = 1_000;
/// More parents than any fleet here holds, so no floor rises and a
/// streamed group lists every chunk of its parent.
const K: u32 = 16;
/// The integer column the placed fleet splits its shards by.
const YEAR: &str = "year";

type NodeTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// One served shard of a fleet.
struct Shard {
    addr: String,
    client: NodeServiceClient<Channel>,
    handle: NodeTask,
}

/// Shard `n`'s configuration: persisted at `path` when it has one.
fn shard_config(path: Option<&Path>, n: u64) -> NodeConfig {
    NodeConfig {
        slot_offset: n * STRIDE,
        integer_fields: vec![YEAR.to_string()],
        ..match path {
            Some(path) => config(path),
            None => NodeConfig {
                analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                ..Default::default()
            },
        }
    }
}

/// The vector of chunk `row`: seeded, so every run scores alike.
fn chunk_vector(row: usize) -> Vec<f32> {
    common::unit_vectors(row + 1, DIM, 0xF1EE_7C01)[row * DIM..].to_vec()
}

/// Start shard `n` empty, locked to the calibration every shard shares.
async fn start_shard(path: Option<&Path>, n: u64) -> Shard {
    let (addr, handle) = common::start_empty_node(shard_config(path, n)).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    let sample = common::unit_vectors(64, DIM, 0xC0_10CA7E);
    let (shift, scale) = common::fit_calibration(DIM, 4, &sample);
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, &shift, &scale,
        ))
        .await
        .unwrap();
    Shard {
        addr,
        client,
        handle,
    }
}

impl Shard {
    /// One chunk of parent `p`: its document, routed by the parent's key
    /// when `routed`, then its vector. Returns the chunk's global id.
    async fn chunk(&mut self, p: u64, routed: bool, row: usize) -> u64 {
        self.dated_chunk(p, routed, row, None).await
    }

    /// [`Shard::chunk`], with the chunk's year when it has one.
    async fn dated_chunk(&mut self, p: u64, routed: bool, row: usize, year: Option<i64>) -> u64 {
        let doc = AddDocumentsRequest {
            text: format!("opinion {p} chunk {row} court"),
            analysis: Some(body_spec()),
            lineage: Some(DocLineage {
                parent_id: parent_id(p),
                ..Default::default()
            }),
            integers: Vec::from_iter(year.map(|value| IntegerValue {
                field: YEAR.to_string(),
                value,
            })),
            ..Default::default()
        };
        let id = append_doc(&mut self.client, doc, routed.then(|| opinion_key(p))).await;
        self.client
            .add_vectors(tokio_stream::iter([AddVectorsRequest {
                materialized_rows: Vec::new(),
                vectors: chunk_vector(row),
                dim: DIM as u32,
            }]))
            .await
            .unwrap();
        id
    }
}

/// The shard's own answers to one scan of all its rows: `[SearchShard,
/// StreamSearch]`.
async fn shard_answers(client: &mut NodeServiceClient<Channel>, collapse: bool) -> [bool; 2] {
    let start = search_shard_request::Payload::Start(StartShardSearch {
        vector: chunk_vector(0),
        k: K,
        collapse_parents: collapse,
        ..Default::default()
    });
    let request = SearchShardRequest {
        payload: Some(start),
    };
    let scan = client.search_shard(tokio_stream::iter([request])).await;
    let mut scan = scan.unwrap().into_inner();
    let mut done = None;
    while let Some(frame) = scan.message().await.unwrap() {
        if let Some(search_shard_response::Payload::Done(share)) = frame.payload {
            done = Some(share.parents_colocated);
        }
    }
    let start = stream_search_request::Payload::Start(StartStreamSearch {
        vector: chunk_vector(0),
        collapse_parents: collapse,
        ..Default::default()
    });
    let request = StreamSearchRequest {
        payload: Some(start),
    };
    let scan = client.stream_search(tokio_stream::iter([request])).await;
    let mut scan = scan.unwrap().into_inner();
    let mut summary = None;
    while let Some(frame) = scan.message().await.unwrap() {
        if let Some(stream_search_response::Payload::Summary(end)) = frame.payload {
            summary = Some(end.parents_colocated);
        }
    }
    [done.expect("a Done"), summary.expect("a summary")]
}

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
    // Routed ingest: each parent's chunks all reach one shard under its key.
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
        // The answer never depended on the bit: parent 7's group still
        // lists its chunk from each shard.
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
async fn a_shard_the_filter_skips_has_nothing_to_prove() {
    let dir = tempdir("fleet-placed");
    let mut shards = [
        start_shard(Some(&dir.join("shard-0.tv")), 0).await,
        start_shard(Some(&dir.join("shard-1.tv")), 1).await,
    ];
    // Shard 0 holds one raw lineage row and cannot prove its parents
    // whole; shard 1's rows are routed.
    shards[0].dated_chunk(9, false, 0, Some(1990)).await;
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
            assert!(!every_row.parents_colocated, "shard 0 is consulted");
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
    assert_eq!(shard_answers(&mut shard.client, true).await, [true, true]);
    assert_eq!(
        shard_answers(&mut shard.client, false).await,
        [false, false],
        "a plain scan tags no parents and vouches for none"
    );
    for stream in [false, true] {
        let request = SearchRequest {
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
