//! A live reshard of a bound source that gives a child no baseline row: the
//! Bind record is below the cutoff, so the tail never carries it, and the
//! child must come out of the baseline bound like the source. So must the
//! empty leaf of an offline placement tree split.

use super::live_and_replay_reshard::{
    map_shard, mock_analyzer, serve_coordinator, spawn_live_reshard_children,
    split_mapped_baseline, write_live_map, NodeTask,
};
use super::*;

use pipestream_search::coordinator::stable_routing_hash;
use pipestream_search::harness::start_opened_node;
use pipestream_search::node::{segments_root, NodeServiceImpl};
use pipestream_search::placement::{PlacementNodeConfig, PlacementTreeConfig};
use pipestream_search::postings::StoredBinding;
use pipestream_search::reshard::split_placement_tree_logs;
use pipestream_search::segments::SegmentCatalog;

/// A document and the child, 0 or 1, its stable key routes to.
type Routed = (usize, usize);

/// Document `i` under a stable key in the hash half of child `child`.
fn routed_document((i, child): Routed) -> RoutedMappedDocument {
    let stable_key = (0u32..)
        .map(|salt| format!("law.v1.Case/case-{i}-{salt}").into_bytes())
        .find(|key| (stable_routing_hash(key) >> 63) as usize == child)
        .expect("some salt routes to the child");
    RoutedMappedDocument {
        stable_key,
        document: doc(i).encode(),
    }
}

/// A mapped write to one shard: the bind, then `documents`.
fn mapped_write(documents: &[Routed]) -> Vec<IngestMappedRequest> {
    std::iter::once(ingest_mapped_request::Payload::Bind(bind()))
        .chain(
            documents
                .iter()
                .map(|&row| ingest_mapped_request::Payload::RoutedDocument(routed_document(row))),
        )
        .map(|payload| IngestMappedRequest {
            payload: Some(payload),
        })
        .collect()
}

/// A mapped write to the coordinator at topology generation 2.
fn coordinated_write(documents: &[Routed]) -> Vec<RoutedIngestMappedRequest> {
    std::iter::once(routed_ingest_mapped_request::Payload::Bind(
        RoutedMappedBind {
            collection: String::new(),
            required_topology_generation: 2,
            bind: Some(bind()),
        },
    ))
    .chain(
        documents
            .iter()
            .map(|&row| routed_ingest_mapped_request::Payload::Document(routed_document(row))),
    )
    .map(|payload| RoutedIngestMappedRequest {
        payload: Some(payload),
    })
    .collect()
}

type Client = NodeServiceClient<tonic::transport::Channel>;

/// Bind a shard, or hold its binding to the same mapping, and write
/// `documents` to it.
async fn write_documents(client: &mut Client, documents: &[Routed]) {
    client
        .ingest_mapped(tokio_stream::iter(mapped_write(documents)))
        .await
        .unwrap();
}

/// The binding in the log of the shard at `index_path`.
fn logged_binding(index_path: &std::path::Path) -> Option<StoredBinding> {
    let generation = resolve_gen(&pipestream_search::wal::wal_dir(index_path)).unwrap();
    pipestream_search::reshard::read_generation_binding(&generation).unwrap()
}

/// The binding in the catalog of the shard at `index_path`.
fn catalog_binding(index_path: &std::path::Path) -> Option<StoredBinding> {
    let catalog = SegmentCatalog::open(segments_root(index_path)).unwrap();
    catalog.snapshot().binding().cloned()
}

fn assert_bound(images: &[ChildImage]) {
    for image in images {
        assert_eq!(
            catalog_binding(&image.vector_path),
            Some(expected_binding()),
            "the child over {:#x}..={:#x} with {} rows",
            image.hash_lo,
            image.hash_hi,
            image.num_documents
        );
    }
}

/// Two documents, both on child 1: child 0 has no baseline row.
const ONE_SIDED: &[Routed] = &[(0, 1), (1, 1)];

/// A bound source holding some documents, and the baseline cut from it.
struct Reshard {
    root: std::path::PathBuf,
    analysis: String,
    source: String,
    source_client: Client,
    baseline: StableReshardOutput,
    tasks: Vec<NodeTask>,
}

impl Reshard {
    async fn cut(name: &str, analysis: String, documents: &[Routed]) -> Self {
        Self::cut_from(name, case_node_config(analysis), documents).await
    }

    /// [`Self::cut`] from a source under `settings`.
    async fn cut_from(name: &str, settings: NodeConfig, documents: &[Routed]) -> Self {
        let analysis = settings.analysis_addr.clone().unwrap();
        let root = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("tvmapped_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let source_path = root.join("source.tv");
        let (source, task) = start_empty_node(NodeConfig {
            index_path: Some(source_path.clone()),
            wal: true,
            wal_buckets: 8,
            ..settings
        })
        .await;
        seed_calibration(&source).await;
        let mut source_client = NodeServiceClient::connect(source.clone()).await.unwrap();
        write_documents(&mut source_client, documents).await;
        source_client.flush(FlushRequest {}).await.unwrap();
        assert_eq!(logged_binding(&source_path), Some(expected_binding()));
        let cut = split_mapped_baseline(&source_path, &root.join("children"), &analysis);
        for (child, image) in cut.images.children.iter().enumerate() {
            let routed = documents.iter().filter(|row| row.1 == child).count() as u64;
            assert_eq!((image.num_documents, image.num_vectors), (routed, routed));
        }
        Self {
            root,
            analysis,
            source,
            source_client,
            baseline: cut,
            tasks: vec![task],
        }
    }

    /// Serve the children and start the tail at the baseline's cutoff.
    async fn start_tail(&mut self) -> LiveReshardState {
        let (children, tasks) =
            spawn_live_reshard_children(&self.baseline.images.children, &self.analysis).await;
        self.tasks.extend(tasks);
        let source = LiveSource {
            addr: self.source.clone(),
            hash_lo: 0,
            hash_hi: u64::MAX,
            cutoff: self.baseline.source_cutoffs[0].clone(),
        };
        initialize_live_reshard(source, 1, 2, children)
            .await
            .unwrap()
    }

    /// Cut over to the children; returns the coordinator's address.
    async fn cut_over(&mut self, state: &LiveReshardState) -> String {
        let coordinator = CoordinatorServiceImpl::new(vec![self.source.clone()])
            .with_topology_generation(1)
            .with_bm25(Some(self.analysis.clone()), Default::default())
            .with_hot_topology(vec![Some((0, u64::MAX))])
            .unwrap();
        let (addr, task) = serve_coordinator(coordinator).await;
        self.tasks.push(task);
        let map_path = self.root.join("shard-map.toml");
        let map = ShardMap {
            generation: 1,
            shards: vec![map_shard(&self.source, 0, (0, u64::MAX))],
            placement: None,
            derived: Vec::new(),
        };
        write_live_map(&map_path, &map);
        let state_path = self.root.join("live-state.toml");
        let done = atomic_live_cutover(&addr, state, &state_path, &map_path)
            .await
            .unwrap();
        assert!(
            done.children
                .iter()
                .all(|child| child.applied_documents > 0),
            "the tail gives every child a row"
        );
        addr
    }

    fn finish(self) {
        for task in &self.tasks {
            task.abort();
        }
        std::fs::remove_dir_all(&self.root).ok();
    }
}

/// Reshard a source holding `documents`, tail a row into each child, cut over,
/// and write a mapped document to each child through the coordinator.
async fn mapped_writes_follow_the_cutover(name: &str, documents: &[Routed]) {
    let (analysis, _mock) = start_mock_analysis().await;
    let mut reshard = Reshard::cut(name, analysis, documents).await;
    let state = reshard.start_tail().await;
    write_documents(&mut reshard.source_client, &[(2, 0), (3, 1)]).await;
    let coordinator = reshard.cut_over(&state).await;

    let written = SearchServiceClient::connect(coordinator)
        .await
        .unwrap()
        .routed_ingest_mapped(tokio_stream::iter(coordinated_write(&[(4, 0), (5, 1)])))
        .await
        .expect("each child takes the source's mapped writes")
        .into_inner();
    let mut added: Vec<_> = written.shards.iter().map(|shard| shard.added).collect();
    added.sort_unstable();
    assert_eq!((written.added, added), (2, vec![1, 1]));
    assert_bound(&reshard.baseline.images.children);
    reshard.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_children_of_an_empty_bound_source_take_mapped_writes() {
    mapped_writes_follow_the_cutover("live_empty_source", &[]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_whose_sibling_took_every_baseline_row_takes_mapped_writes() {
    mapped_writes_follow_the_cutover("live_empty_child", ONE_SIDED).await;
}

/// The log of a child that started empty holds everything the child does,
/// so whatever replays it, a second split here, must find the binding.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_that_started_empty_passes_the_binding_on_when_it_splits() {
    let (analysis, _mock) = start_mock_analysis().await;
    let mut reshard = Reshard::cut("live_empty_child_again", analysis, ONE_SIDED).await;
    let state = reshard.start_tail().await;
    write_documents(&mut reshard.source_client, &[(2, 0), (3, 0)]).await;
    catch_up_children_once(&state).await.unwrap();

    let child = reshard.baseline.images.children[0].vector_path.clone();
    let again = split_mapped_baseline(
        &child,
        &reshard.root.join("grandchildren"),
        &reshard.analysis,
    );
    let rows: u64 = again.images.children.iter().map(|c| c.num_documents).sum();
    assert_eq!(rows, 2);
    assert_bound(&again.images.children);
    reshard.finish();
}

/// The children restart twice: before the first tailed row, and after a
/// tail whose cursor was never written, which then runs again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_child_stays_bound_through_restarts_and_a_retried_tail() {
    let (analysis, _mock) = start_mock_analysis().await;
    let mut reshard = Reshard::cut("live_empty_child_restart", analysis, ONE_SIDED).await;
    let empty = &reshard.baseline.images.children[0];
    let config = NodeConfig {
        index_path: Some(empty.vector_path.clone()),
        slot_offset: empty.slot_offset,
        wal: true,
        ..case_node_config(reshard.analysis.clone())
    };
    let empty = empty.vector_path.clone();
    for _ in 0..2 {
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(logged_binding(&empty), Some(expected_binding()));
        drop(node);
    }
    let state = reshard.start_tail().await;
    write_documents(&mut reshard.source_client, &[(2, 0), (3, 1)]).await;
    let tailed = catch_up_children_once(&state).await.unwrap();
    for task in reshard.tasks.drain(1..) {
        task.abort();
        let _ = task.await;
    }

    let (restarted, tasks) =
        spawn_live_reshard_children(&reshard.baseline.images.children, &reshard.analysis).await;
    reshard.tasks.extend(tasks);
    let addresses = |state: &LiveReshardState| {
        let mut state = state.clone();
        for (child, now) in state.children.iter_mut().zip(&restarted) {
            child.addr = now.addr.clone();
        }
        state
    };
    let retried = catch_up_children_once(&addresses(&state)).await.unwrap();
    assert_eq!(retried, addresses(&tailed));
    assert_eq!(logged_binding(&empty), Some(expected_binding()));
    let written = send(&restarted[0].addr, bind(), vec![doc(4).encode()])
        .await
        .expect("the child that started empty takes a mapped write");
    assert_eq!(written.added, 1);
    reshard.finish();
}

/// Split the source offline by year; the default leaf gets all its rows.
fn split_by_year(reshard: &Reshard) -> Vec<ChildImage> {
    let node = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.into(),
        cel: cel.map(str::to_string),
        shards: 1,
        ..Default::default()
    };
    let tree = PlacementTreeConfig {
        column: "leaf".into(),
        level_bits: 4,
        nodes: vec![node("recent", Some("year >= 2000")), node("old", None)],
    };
    let source = pipestream_search::wal::wal_dir(&reshard.root.join("source.tv"));
    split_placement_tree_logs(
        &[resolve_gen(&source).unwrap()],
        &tree,
        &reshard.root.join("leaves"),
        &[0, 10_000],
        None,
        Default::default(),
        mock_analyzer(&reshard.analysis).as_mut(),
    )
    .unwrap()
    .images
    .children
}

/// A placement tree split has no tail that could bind its leaves later: one
/// without rows would take whatever mapping is written to it first, and
/// refuse the source's from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_leaf_without_rows_takes_the_sources_mapping_and_no_other() {
    let (analysis, _mock) = start_mock_analysis().await;
    let mut settings = case_node_config(analysis);
    settings.integer_fields.push("leaf".into());
    // The other mapping lands the title in a field of its own.
    settings.bm25_fields.push("title".into());
    let mut reshard = Reshard::cut_from("tree_empty_leaf", settings.clone(), ONE_SIDED).await;
    let leaves = split_by_year(&reshard);
    let rows: Vec<_> = leaves.iter().map(|leaf| leaf.num_documents).collect();
    assert_eq!(rows, [0, 2]);

    let (empty, task) = start_opened_node(NodeConfig {
        index_path: Some(leaves[0].vector_path.clone()),
        wal: true,
        ..settings
    })
    .await;
    reshard.tasks.push(task);
    let empty = &empty;
    let other = MappedBind {
        body_path: "meta.author".into(),
        ..bind()
    };
    let refusal = send(empty, other, vec![]).await.unwrap_err();
    assert!(
        refusal.message().contains("bound to another mapping"),
        "{refusal}"
    );
    seed_calibration(empty).await;
    let written = send(empty, bind(), vec![doc(2).encode()]).await.unwrap();
    assert_eq!(written.added, 1);
    assert_bound(&leaves);
    reshard.finish();
}
