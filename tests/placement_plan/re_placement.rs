//! The re-placement split: a new tree evaluated at replay.

use super::*;

/// The tree the rows were logged under: one default leaf, "archive",
/// at root index 1 (a predicate nobody matches sits before it).
fn old_tree() -> PlacementTreeConfig {
    PlacementTreeConfig {
        column: "placement".into(),
        level_bits: BITS,
        nodes: vec![node("ancient", Some("year < 1500")), node("archive", None)],
    }
}

/// The new tree: year bands. "mid" sits at root index 1, the code the
/// archive rows carried, so the rows of 2000..2014 keep their code and
/// the others change it; "old" at index 2 is no leaf of the old tree.
fn band_tree() -> PlacementTreeConfig {
    PlacementTreeConfig {
        column: "placement".into(),
        level_bits: BITS,
        nodes: vec![
            node("recent", Some("year >= 2015")),
            node("mid", Some("year >= 2000")),
            node("old", None),
        ],
    }
}

fn band_of(year: i64) -> usize {
    if year >= 2015 {
        0
    } else if year >= 2000 {
        1
    } else {
        2
    }
}

/// Row `i`'s year: 1980..2029 cycling; every ninth row carries no code.
fn band_year(i: usize) -> i64 {
    1980 + (i % 50) as i64
}

/// A WAL-backed shard whose rows carry `year` and the old tree's default
/// code (every ninth row carries none), analyzed natively so the
/// children can be served and queried without a sidecar; with a vector
/// of `corpus` each, or with words only.
async fn banded_shard(dir: &Path, corpus: &[f32], with_vectors: bool) -> PathBuf {
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &corpus[..DIM * 64]);
    let index_path = dir.join("archive.tv");
    let (addr, _handle) = start_empty_node(NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        index_path: Some(index_path.clone()),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        wal: true,
        wal_buckets: 4,
        integer_fields: vec!["year".to_string(), "placement".to_string()],
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, BIT_WIDTH, &shift, &scale,
        ))
        .await
        .unwrap();
    let archive = Placement::validate(&old_tree())
        .unwrap()
        .leaf_by_name("archive")
        .unwrap()
        .code;
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        for i in 0..N {
            let mut integers = vec![IntegerValue {
                field: "year".into(),
                value: band_year(i),
            }];
            if !i.is_multiple_of(9) {
                integers.push(IntegerValue {
                    field: "placement".into(),
                    value: archive,
                });
            }
            tx.send(AddDocumentsRequest {
                text: format!("opinion {i} decided in {}", band_year(i)),
                analysis: Some(body_spec()),
                integers,
                ..Default::default()
            })
            .await
            .unwrap();
        }
    });
    let added = client
        .add_documents(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner()
        .added;
    assert_eq!(added as usize, N);
    if with_vectors {
        add_banded_vectors(&client, corpus).await;
    }
    assert!(
        client
            .flush(FlushRequest {})
            .await
            .unwrap()
            .into_inner()
            .written
    );
    index_path
}

/// A vector of `corpus` for each of the shard's [`N`] rows.
async fn add_banded_vectors(client: &NodeServiceClient<tonic::transport::Channel>, corpus: &[f32]) {
    let (tx, rx) = mpsc::channel(8);
    let vectors = corpus.to_vec();
    tokio::spawn(async move {
        for chunk in vectors.chunks(50 * DIM) {
            let batch = AddVectorsRequest::vectors_only(chunk.to_vec(), 0, TEST_MODEL);
            tx.send(batch).await.unwrap();
        }
    });
    let added = pipestream_search::harness::add_vectors(client, ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner()
        .added;
    assert_eq!(added as usize, N);
}

async fn count_where(c: &CoordinatorServiceImpl, cel: &str, pruning_expected: u32) -> Vec<u64> {
    use pipestream_search::pb::{selection_query, FilterQuery, QueryRequest, SelectionQuery};
    let response = SearchService::query(
        c,
        Request::new(QueryRequest {
            request_id: "bands".into(),
            k: N as u32,
            profile: true,
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Filter(FilterQuery {
                    id: "f".into(),
                    predicate: Some(pipestream_search::pb::filter_query::Predicate::Cel(
                        cel.to_string(),
                    )),
                })),
            }),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let skipped = response
        .profile
        .as_ref()
        .map(|p| p.shards_skipped)
        .unwrap_or_default();
    assert_eq!(skipped, pruning_expected, "{cel}: shards skipped");
    let mut ids: Vec<u64> = response.hits.iter().map(|h| h.doc_id).collect();
    ids.sort_unstable();
    ids
}

/// A shard logged under [`old_tree`] and split under [`band_tree`].
struct Banded {
    dir: super::dir::TestDir,
    /// The source's log.
    gen: PathBuf,
    tree: PlacementTreeConfig,
    children: Vec<reshard::TreeChild>,
    /// The rows of each band, counted from their years.
    expected: [u64; 3],
}

impl Banded {
    async fn new(name: &str) -> Self {
        Self::made(name, true).await
    }

    async fn made(name: &str, with_vectors: bool) -> Self {
        let dir = tempdir(name);
        let corpus = unit_vectors(N, DIM, 0x9A1E_0002);
        let index_path = banded_shard(&dir, &corpus, with_vectors).await;
        let gen = reshard::resolve_gen(&pipestream_search::wal::wal_dir(&index_path)).unwrap();
        let tree = band_tree();
        let children = reshard::tree_children(&Placement::validate(&tree).unwrap()).unwrap();
        let mut expected = [0u64; 3];
        for i in 0..N {
            expected[band_of(band_year(i))] += 1;
        }
        Self {
            dir,
            gen,
            tree,
            children,
            expected,
        }
    }

    /// Split the log under `tree` into `<dir>/<out>`.
    fn split(
        &self,
        tree: &PlacementTreeConfig,
        out: &str,
        slot_offsets: &[u64],
    ) -> Result<reshard::TreeReshardOutput, String> {
        reshard::split_placement_tree_logs(
            std::slice::from_ref(&self.gen),
            tree,
            &self.dir.join(out),
            slot_offsets,
            None,
            reshard::TreeSplitOptions::default(),
            &mut replay_analyzer(NATIVE_ANALYSIS_BACKEND),
        )
    }

    /// The split into one child per band.
    fn bands(&self) -> reshard::TreeReshardOutput {
        self.split(&self.tree, "bands", &[0, 1_000, 2_000]).unwrap()
    }

    /// Child `index` is a catalog of one segment per non-empty bucket, and
    /// each segment's sealed summary shows the rewritten code and a year
    /// range inside the band.
    fn assert_child(&self, out: &reshard::TreeReshardOutput, index: usize) {
        let child = &out.images.children[index];
        assert_eq!(child.num_documents, self.expected[index], "child {index}");
        assert_eq!(child.num_vectors, self.expected[index], "child {index}");
        assert_eq!(child.slot_offset, index as u64 * 1_000);
        assert!(child.row_parent_ids.is_empty());
        let bands = self.dir.join("bands");
        assert_eq!(child.vector_path, bands.join(format!("shard-{index}.tv")));
        let root = pipestream_search::node::segments_root(&child.vector_path);
        let set = pipestream_search::segments::OpenedSegmentSet::open(&root).unwrap();
        assert_eq!(set.len(), out.segments[index], "child {index} segments");
        assert!(set.len() > 1, "child {index} sealed one segment per bucket");
        let code = self.children[index].code;
        let (lo, hi) = [(2015, i64::MAX), (2000, 2014), (i64::MIN, 1999)][index];
        let mut rows = 0u64;
        let mut next_label = 0u64;
        for i in 0..set.len() {
            let meta = set.metadata(i);
            assert_eq!(meta.base_label, next_label, "segment {i} of child {index}");
            next_label = meta.end_label_exclusive().unwrap();
            rows += meta.rows;
            assert!(meta.rows as u64 <= out.peak_replay_rows);
            let summary = meta.summary.as_ref().unwrap();
            let column = |name: &str| {
                let found = summary.int_columns.iter().find(|c| c.name == name);
                found.unwrap_or_else(|| panic!("segment {i} of child {index} has no {name}"))
            };
            let placement = column("placement");
            assert_eq!((placement.min, placement.max), (code, code));
            let year = column("year");
            assert!(
                year.min >= lo && year.max <= hi,
                "child {index} years {}..{}",
                year.min,
                year.max
            );
        }
        assert_eq!(rows, self.expected[index]);
        assert!(next_label <= 1_000);
    }

    /// The children of `out`, each served pinned to its leaf of the new tree.
    async fn serve(&self, out: &reshard::TreeReshardOutput) -> Vec<String> {
        let mut addrs = Vec::new();
        for (image, child) in out.images.children.iter().zip(&self.children) {
            let (addr, _server) = pipestream_search::harness::start_opened_node(NodeConfig {
                index_path: Some(image.vector_path.clone()),
                slot_offset: image.slot_offset,
                analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                integer_fields: vec!["year".to_string(), "placement".to_string()],
                placement_column: Some("placement".into()),
                placement_leaf: Some(child.code),
                placement_tree: Some(std::sync::Arc::new(
                    PinnedLeaf::pin(&self.tree, "placement", child.code).unwrap(),
                )),
                vector_embedding: pipestream_search::harness::test_embedding(DIM),
                ..Default::default()
            })
            .await;
            addrs.push(addr);
        }
        addrs
    }

    /// A coordinator over the served children with the new tree.
    fn coordinator(
        &self,
        addrs: &[String],
        generation: u64,
        pruning: bool,
    ) -> CoordinatorServiceImpl {
        let codes = self.children.iter().map(|c| Some(c.code)).collect();
        CoordinatorServiceImpl::new(addrs.to_vec())
            .with_bm25(
                Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                Default::default(),
            )
            .with_topology_generation(generation)
            .with_shard_pruning(pruning)
            .with_hot_topology_placed(
                vec![Some((0, u64::MAX)); 3],
                Some((self.tree.clone(), codes)),
            )
            .unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_re_placement_split_puts_each_row_in_its_new_leaf() {
    let banded = Banded::new("replace").await;
    let children = &banded.children;
    let leaves: Vec<_> = children
        .iter()
        .map(|c| (c.leaf.as_str(), c.hash_lo, c.hash_hi))
        .collect();
    let whole = (0, u64::MAX);
    assert_eq!(
        leaves,
        ["recent", "mid", "old"].map(|leaf| (leaf, whole.0, whole.1))
    );
    let out = banded.bands();
    assert_eq!(&out.children, children);
    let bands = banded.dir.join("bands");
    assert!(!bands.join("spill").exists(), "spill removed");
    assert!(!bands.join("work").exists(), "work removed");

    // Every row is in the band its year names; the rows that changed
    // code are the ones outside 2000..2014 plus the codeless rows in it.
    let changed = |i: &usize| band_of(band_year(*i)) != 1 || i.is_multiple_of(9);
    assert_eq!(out.placed, banded.expected.to_vec());
    assert_eq!(out.moved as usize, (0..N).filter(changed).count());

    // The default layout: the spill keeps the source's four buckets, and
    // the largest replay is one bucket, not one child.
    assert_eq!(out.spill_bucket_count, 4);
    let largest_child = *banded.expected.iter().max().unwrap();
    assert!(
        out.peak_replay_rows < largest_child,
        "peak replay {} is not below the largest child {largest_child}",
        out.peak_replay_rows
    );
    assert_eq!(out.images.children.len(), 3);
    for index in 0..3 {
        banded.assert_child(&out, index);
    }
    let map = reshard::tree_shard_map_toml(&out, &banded.tree).unwrap();
    let parsed: pipestream_search::config::ShardMap = toml::from_str(&map).unwrap();
    assert_eq!(parsed.placement.as_ref(), Some(&banded.tree));
    let mapped: Vec<_> = parsed
        .shards
        .iter()
        .map(|s| (s.slot_offset, s.placement))
        .collect();
    let expected: Vec<_> = (0u64..)
        .zip(children)
        .map(|(i, c)| (Some(i * 1_000), Some(c.code as u64)))
        .collect();
    assert_eq!(mapped, expected);
}

/// The children served pinned with the new tree, under a coordinator with
/// the same tree: the rewritten codes are what the column holds, and the band
/// predicates prune.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_children_of_a_re_placement_split_serve_their_bands() {
    let banded = Banded::new("replace-serve").await;
    let out = banded.bands();
    let addrs = banded.serve(&out).await;
    let coordinator = |pruning| banded.coordinator(&addrs, out.images.generation, pruning);
    let pruned = coordinator(true);
    let plain = coordinator(false);
    for (child, rows) in banded.children.iter().zip(&banded.expected) {
        let under = count_where(&pruned, &format!("placement == {}", child.code), 2).await;
        assert_eq!(under.len() as u64, *rows, "leaf {}", child.leaf);
    }
    // "year < 1995": recent and mid cannot hold a row; "year < 2005":
    // recent cannot; "year >= 2015": no leaf's own predicate contradicts
    // it (old is the default and carries none). The answer is the same
    // with pruning off.
    for (cel, skipped) in [("year < 1995", 2), ("year < 2005", 1), ("year >= 2015", 0)] {
        let with = count_where(&pruned, cel, skipped).await;
        let without = count_where(&plain, cel, 0).await;
        assert_eq!(with, without, "{cel}");
        assert!(!with.is_empty(), "{cel}");
    }

    // A served band refuses a direct row from another band by name, and
    // a child's code is not a leaf of the old tree, so serving it under
    // the old map is refused at startup.
    let mut client = NodeServiceClient::connect(addrs[0].clone()).await.unwrap();
    let row = AddDocumentsRequest {
        text: "a 1990 opinion sent to the recent band".into(),
        analysis: Some(body_spec()),
        integers: vec![IntegerValue {
            field: "year".into(),
            value: 1990,
        }],
        ..Default::default()
    };
    let refused = client.add_documents(tokio_stream::iter([row])).await;
    let err = refused.unwrap_err();
    let message = err.message();
    assert!(
        message.contains("node \"recent\" (year >= 2015) is false")
            && message.contains("leaf \"old\""),
        "{message}"
    );
    let err = PinnedLeaf::pin(&old_tree(), "placement", banded.children[2].code).unwrap_err();
    assert!(err.contains("is not a leaf"), "{err}");
}

/// The wrong number of slot offsets, a leaf with a shard count the hash space
/// cannot tile, rows without a key under a leaf of two shards, and a slot
/// stride that a child outgrows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_re_placement_split_that_cannot_place_every_row_is_refused() {
    let banded = Banded::new("replace-refused").await;
    let err = banded
        .split(&banded.tree, "offsets", &[0, 1_000])
        .unwrap_err();
    assert!(err.contains("one slot offset per child"), "{err}");
    let mut three = band_tree();
    three.nodes[0].shards = 3;
    let err = reshard::tree_children(&Placement::validate(&three).unwrap()).unwrap_err();
    assert!(err.contains("\"recent\" has 3 shards"), "{err}");
    let mut two = band_tree();
    two.nodes[0].shards = 2;
    let tiles = reshard::tree_children(&Placement::validate(&two).unwrap()).unwrap();
    assert_eq!(tiles.len(), 4);
    assert_eq!((tiles[0].hash_lo, tiles[0].hash_hi), (0, u64::MAX / 2));
    assert_eq!(
        (tiles[1].hash_lo, tiles[1].hash_hi),
        (u64::MAX / 2 + 1, u64::MAX)
    );
    let err = banded
        .split(&two, "two", &[0, 1_000, 2_000, 3_000])
        .unwrap_err();
    assert!(
        err.contains("carries no stable key") && err.contains("\"recent\", which has 2 shards"),
        "{err}"
    );
    let err = banded
        .split(&banded.tree, "narrow", &[0, 10, 2_000])
        .unwrap_err();
    assert!(err.contains("past the next child's offset 10"), "{err}");
}

/// A split of a shard with words only records no embedding in its
/// children, so each opens under any model, as the shard did.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_children_of_a_shard_with_words_only_record_no_embedding() {
    let banded = Banded::made("words-only-children", false).await;
    let out = banded.bands();
    for (index, child) in out.images.children.iter().enumerate() {
        assert_eq!(child.num_documents, banded.expected[index], "child {index}");
        assert_eq!(child.num_vectors, 0, "child {index}");
        let root = pipestream_search::node::segments_root(&child.vector_path);
        let set = pipestream_search::segments::OpenedSegmentSet::open(&root).unwrap();
        assert_eq!(set.embedding(), None, "child {index}");
        pipestream_search::node::NodeServiceImpl::open(
            NodeConfig {
                index_path: Some(child.vector_path.clone()),
                slot_offset: child.slot_offset,
                analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
                integer_fields: vec!["year".to_string(), "placement".to_string()],
                vector_embedding: Some(pipestream_search::harness::embedding("model-b", DIM)),
                ..Default::default()
            },
            None,
        )
        .unwrap_or_else(|error| panic!("child {index} under model-b: {error}"));
    }
}

/// A split of a shard with vectors whose log records no model, as a log
/// from before the record, is refused: no child would say which model made
/// its vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_of_vectors_whose_log_records_no_model_is_refused() {
    let banded = Banded::new("children-without-a-model").await;
    let mut log = pipestream_search::wal::read_manifest(&banded.gen).unwrap();
    assert!(!log.vector_embedding.is_empty());
    log.vector_embedding.clear();
    pipestream_search::wal::write_manifest(&banded.gen, &log).unwrap();
    let refused = banded
        .split(&banded.tree, "bands", &[0, 1_000, 2_000])
        .unwrap_err();
    assert!(refused.contains("records no embedding"), "{refused}");
}
