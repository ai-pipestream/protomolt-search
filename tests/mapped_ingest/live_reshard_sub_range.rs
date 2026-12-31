//! Live reshard of one shard of a two-shard map: the children tile the
//! source's own range, and the published map keeps everything else.

use super::live_and_replay_reshard::{
    map_shard, mock_analyzer, serve_coordinator, spawn_live_reshard_children, write_live_map,
};
use super::*;

use pipestream_search::coordinator::stable_routing_hash;
use pipestream_search::derived::DerivedColumnConfig;
use pipestream_search::replication::source_range_in;
use pipestream_search::reshard::split_stable_logs_ranged;

const MID: u64 = u64::MAX / 2;
const SIBLING_RANGE: (u64, u64) = (0, MID);
const SOURCE_RANGE: (u64, u64) = (MID + 1, u64::MAX);
const CHILD_RANGES: [(u64, u64); 2] = [(MID + 1, MID + MID / 2), (MID + MID / 2 + 1, u64::MAX)];
const SOURCE_SLOT_OFFSET: u64 = 10_000;
const CHILD_SLOT_OFFSETS: [u64; 2] = [20_000, 30_000];

/// Documents `start..end` under stable keys that route into the source's
/// range, alternating between the two children.
fn source_range_documents(start: usize, end: usize) -> Vec<IngestMappedRequest> {
    let routed = (start..end).map(|i| {
        let (lo, hi) = CHILD_RANGES[i % 2];
        let stable_key = (0u32..)
            .map(|salt| format!("law.v1.Case/case-{i}-{salt}").into_bytes())
            .find(|key| (lo..=hi).contains(&stable_routing_hash(key)))
            .expect("some salt routes into the child");
        IngestMappedRequest {
            payload: Some(ingest_mapped_request::Payload::RoutedDocument(
                RoutedMappedDocument {
                    stable_key,
                    document: doc(i).encode(),
                },
            )),
        }
    });
    std::iter::once(IngestMappedRequest {
        payload: Some(ingest_mapped_request::Payload::Bind(bind())),
    })
    .chain(routed)
    .collect()
}

/// A wal-backed node at `slot_offset`; returns its address and its task.
async fn start_shard(
    index_path: std::path::PathBuf,
    slot_offset: u64,
    analysis: &str,
) -> (String, impl Drop) {
    let (addr, task) = start_empty_node(NodeConfig {
        index_path: Some(index_path),
        slot_offset,
        wal: true,
        wal_buckets: 8,
        ..case_node_config(analysis.to_string())
    })
    .await;
    (addr, AbortOnDrop(task))
}

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn ranged_baseline(
    source_path: &std::path::Path,
    out_dir: &std::path::Path,
    analysis: &str,
) -> StableReshardOutput {
    let generation = resolve_gen(&pipestream_search::wal::wal_dir(source_path)).unwrap();
    let fields = ["body".to_string(), "meta_author".to_string()];
    split_stable_logs_ranged(
        &[generation],
        &CHILD_RANGES,
        out_dir,
        &CHILD_SLOT_OFFSETS,
        false,
        Some(&fields),
        mock_analyzer(analysis).as_mut(),
    )
    .unwrap()
}

/// The two-shard map the coordinator runs on, with a derived column.
fn live_map(sibling: &str, source: &str) -> ShardMap {
    ShardMap {
        generation: 1,
        shards: vec![
            map_shard(sibling, 0, SIBLING_RANGE),
            map_shard(source, SOURCE_SLOT_OFFSET, SOURCE_RANGE),
        ],
        placement: None,
        derived: vec![DerivedColumnConfig {
            name: "decade".into(),
            kind: "i64".into(),
            expression: "year / 10".into(),
            disclosure: "inputs".into(),
        }],
    }
}

/// `(addr, slot_offset, hash_lo, hash_hi)` of a shard map entry.
type Entry = (String, Option<u64>, Option<u64>, Option<u64>);

/// Every entry, in map order.
fn entries(map: &ShardMap) -> Vec<Entry> {
    map.shards
        .iter()
        .map(|shard| {
            assert_eq!((shard.replica.as_ref(), shard.placement), (None, None));
            (
                shard.addr.clone(),
                shard.slot_offset,
                shard.hash_lo,
                shard.hash_hi,
            )
        })
        .collect()
}

/// A cutover whose child names the sibling's endpoint refuses, and leaves
/// the map file and the coordinator as they were: nothing is frozen, so
/// the cutover that follows goes through.
async fn assert_refused_before_the_freeze(
    coordinator_addr: &str,
    state: &LiveReshardState,
    root: &std::path::Path,
    sibling: &str,
) {
    let map_path = root.join("shard-map.toml");
    let before = std::fs::read(&map_path).unwrap();
    let mut colliding = state.clone();
    colliding.children[1].replica = Some(sibling.to_string());
    let state_path = root.join("refused-state.toml");
    let error = atomic_live_cutover(coordinator_addr, &colliding, &state_path, &map_path)
        .await
        .expect_err("a child at the sibling's endpoint is not a map the coordinator serves");
    assert!(error.contains("duplicate topology endpoint"), "{error}");
    assert!(!error.contains("write-frozen"), "{error}");
    assert_eq!(std::fs::read(&map_path).unwrap(), before);
    assert!(!state_path.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_reshard_of_one_shard_of_two_keeps_the_sibling_and_the_derived_columns() {
    let (analysis, _mock) = start_mock_analysis().await;
    let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("tvmapped_live_sub_range_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let (sibling, _sibling) = start_shard(root.join("sibling.tv"), 0, &analysis).await;
    let source_path = root.join("source.tv");
    let (source, _source) = start_shard(source_path.clone(), SOURCE_SLOT_OFFSET, &analysis).await;
    seed_calibration(&source).await;
    let mut source_client = NodeServiceClient::connect(source.clone()).await.unwrap();
    let ingest = tokio_stream::iter(source_range_documents(0, 4));
    source_client.ingest_mapped(ingest).await.unwrap();
    source_client.flush(FlushRequest {}).await.unwrap();

    let baseline = ranged_baseline(&source_path, &root.join("children"), &analysis);
    let (children, child_tasks) =
        spawn_live_reshard_children(&baseline.images.children, &analysis).await;
    let _children: Vec<_> = child_tasks.into_iter().map(AbortOnDrop).collect();
    let before = live_map(&sibling, &source);
    let map_path = root.join("shard-map.toml");
    write_live_map(&map_path, &before);
    let (hash_lo, hash_hi) = source_range_in(&before, &source).unwrap();
    assert_eq!((hash_lo, hash_hi), SOURCE_RANGE);
    let live_source = LiveSource {
        addr: source.clone(),
        hash_lo,
        hash_hi,
        cutoff: baseline.source_cutoffs[0].clone(),
    };
    let state = initialize_live_reshard(live_source, 1, 2, children)
        .await
        .unwrap();
    let ingest = tokio_stream::iter(source_range_documents(4, 6));
    source_client.ingest_mapped(ingest).await.unwrap();

    let coordinator = CoordinatorServiceImpl::new(vec![sibling.clone(), source.clone()])
        .with_topology_generation(1)
        .with_bm25(Some(analysis), Default::default())
        .with_hot_topology(vec![Some(SIBLING_RANGE), Some(SOURCE_RANGE)])
        .unwrap();
    let (coordinator_addr, coordinator_task) = serve_coordinator(coordinator.clone()).await;
    let _coordinator = AbortOnDrop(coordinator_task);
    assert_refused_before_the_freeze(&coordinator_addr, &state, &root, &sibling).await;
    let state_path = root.join("live-state.toml");
    let done = atomic_live_cutover(&coordinator_addr, &state, &state_path, &map_path)
        .await
        .unwrap();

    let rows: Vec<u64> = done
        .children
        .iter()
        .map(|child| child.base_vectors + child.applied_vectors)
        .collect();
    assert_eq!(rows, [3, 3], "the baseline and the tail, split by key");
    let published = load_shard_map(&map_path).unwrap();
    assert_eq!(published.generation, 2);
    assert_eq!(published.derived, before.derived);
    let child = |i: usize| {
        let (lo, hi) = CHILD_RANGES[i];
        let slot_offset = Some(CHILD_SLOT_OFFSETS[i]);
        (
            done.children[i].addr.clone(),
            slot_offset,
            Some(lo),
            Some(hi),
        )
    };
    let mut want = entries(&before);
    want.splice(1..=1, [child(0), child(1)]);
    assert_eq!(entries(&published), want);
    assert_eq!(coordinator.current_topology_generation(), 2);
    let routes = coordinator.current_topology_routes();
    let served: Vec<_> = routes.iter().map(|route| route.addr.clone()).collect();
    let mapped: Vec<_> = want.iter().map(|entry| entry.0.clone()).collect();
    assert_eq!(served, mapped);
    std::fs::remove_dir_all(root).ok();
}
