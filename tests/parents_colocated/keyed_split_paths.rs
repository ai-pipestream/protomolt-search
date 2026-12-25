//! The ranged stable split and the segmented split: a parent whose
//! chunks disagree on their key costs its children the proof, and
//! nothing else does.

use super::*;

/// The source parent whose two chunks arrive under different keys.
const SPLIT_PARENT: u64 = PARENTS;

fn quarter(key: &str) -> usize {
    (pipestream_search::coordinator::stable_routing_hash(key.as_bytes()) >> 62) as usize
}

/// Two keys that route to different quarters of the hash space.
fn disagreeing_keys() -> [String; 2] {
    let first = "split-0".to_string();
    let second = (1..64)
        .map(|i| format!("split-{i}"))
        .find(|key| quarter(key) != quarter(&first))
        .expect("some key routes to another quarter");
    [first, second]
}

/// The routed corpus plus one parent whose two chunks disagree on their
/// key and sit in different WAL buckets, so no single bucket shows the
/// disagreement; returns the shard's WAL generation.
async fn seed_disagreeing_parent(dir: &Path) -> PathBuf {
    let path = dir.join("shard.tv");
    let (addr, handle) = common::start_empty_node(config(&path)).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    ingest_corpus(&mut client, true).await;
    let wal_bucket = |id: u64| reshard::bucket_of(id, config(&path).wal_buckets as usize);
    let [first_key, second_key] = disagreeing_keys();
    let first = append_split_chunk(&mut client, first_key).await;
    let mut last = first;
    while wal_bucket(last + 1) == wal_bucket(first) {
        let text = format!("filler row {last} court");
        last = append(&mut client, text, None, Some(format!("{last}-filler"))).await;
    }
    let second = append_split_chunk(&mut client, second_key).await;
    assert_ne!(wal_bucket(first), wal_bucket(second));
    client.flush(FlushRequest {}).await.unwrap();
    handle.abort();
    reshard::resolve_gen(&pipestream_search::wal::wal_dir(&path)).unwrap()
}

async fn append_split_chunk(client: &mut NodeServiceClient<Channel>, key: String) -> u64 {
    let text = format!("split opinion under {key} court");
    append(client, text, Some(parent_id(SPLIT_PARENT)), Some(key)).await
}

fn image_parents(image: &reshard::ChildImage) -> Vec<u64> {
    let Some(path) = image.bm25_path.as_deref() else {
        return Vec::new();
    };
    reader_parents(&Bm25Reader::open(path).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ranged_split_clears_only_the_children_a_parent_straddles() {
    let dir = tempdir("ranged");
    let gen = seed_disagreeing_parent(&dir).await;
    let ranges: Vec<(u64, u64)> = (0..4u64)
        .map(|i| (i << 62, ((i + 1) << 62).wrapping_sub(1)))
        .collect();
    let output = reshard::split_stable_logs_ranged(
        std::slice::from_ref(&gen),
        &ranges,
        &dir.join("split"),
        &[4_000, 5_000, 6_000, 7_000],
        false,
        None,
        &mut native_analyzer,
    )
    .unwrap();
    let straddled: BTreeSet<usize> = disagreeing_keys().iter().map(|key| quarter(key)).collect();
    let mut proven = 0;
    for (child, image) in output.images.children.iter().enumerate() {
        if image.num_documents == 0 {
            continue;
        }
        let set = catalog(&image.vector_path);
        let holds = parents_of(&set).contains(&parent_id(SPLIT_PARENT));
        assert_eq!(holds, straddled.contains(&child), "child {child}");
        assert_eq!(set.parents_colocated(), !holds, "child {child}");
        assert_eq!(image.parents_colocated, !holds, "child {child}");
        proven += usize::from(!holds);
    }
    assert!(proven > 0, "a child the parent does not straddle keeps it");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segmented_split_keeps_parents_whole_across_wal_buckets() {
    let dir = tempdir("segmented");
    let gen = seed_disagreeing_parent(&dir).await;
    let out_dir = dir.join("split");
    let request = SplitRequest::new(std::slice::from_ref(&gen), 4, &out_dir).slot_stride(1_000);
    let output = reshard::split_logs_segmented_with(&request, &mut native_analyzer).unwrap();

    let mut homes: BTreeMap<u64, BTreeSet<usize>> = BTreeMap::new();
    let mut segments_of: BTreeMap<u64, usize> = BTreeMap::new();
    for segment in &output.segments {
        let parents: BTreeSet<u64> = image_parents(&segment.image).into_iter().collect();
        let holds = parents.contains(&parent_id(SPLIT_PARENT));
        // The disagreeing parent routes outside the online hash space,
        // so the segments holding it cannot promise where its next
        // keyed chunk lands; every other segment can.
        assert_eq!(segment.image.parents_colocated, !holds);
        for parent in parents.into_iter().filter(|&parent| parent != u64::MAX) {
            homes
                .entry(parent)
                .or_default()
                .insert(segment.logical_shard);
            *segments_of.entry(parent).or_default() += 1;
        }
    }
    assert_eq!(homes.len() as u64, PARENTS + 1);
    for (parent, shards) in &homes {
        assert_eq!(shards.len(), 1, "parent {parent} split over {shards:?}");
    }
    // Only the scan over every bucket sees this parent's two keys: each
    // of its chunks is alone in its bucket, where its key looks agreed.
    assert_eq!(
        segments_of[&parent_id(SPLIT_PARENT)],
        2,
        "the disagreeing parent's chunks share a WAL bucket: {segments_of:?}"
    );
    for p in 0..PARENTS {
        let home = *homes[&parent_id(p)].first().unwrap();
        assert_eq!(home, quarter(&opinion_key(p)), "parent {p}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
