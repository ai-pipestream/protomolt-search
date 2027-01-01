//! Logs of different models are not merged into one shard.

use super::*;

/// Two logs that differ only in the model their vectors came from are not
/// merged: the merged shard would hold vectors of two models under one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn logs_of_two_models_are_not_merged() {
    let dir = tempdir("merge-two-models");
    let path = shard(&dir, "one");
    filled_shard(&path, "model-a").await;
    let wal = pipestream_search::wal::wal_dir(&path);
    let (_, first) = pipestream_search::wal::latest_gen(&wal).unwrap().unwrap();
    let other = dir.join("other.wal").join(first.file_name().unwrap());
    std::fs::create_dir_all(&other).unwrap();
    for entry in std::fs::read_dir(&first).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), other.join(entry.file_name())).unwrap();
    }
    let mut log = pipestream_search::wal::read_manifest(&other).unwrap();
    let model_b = embedding("model-b", DIM);
    log.vector_embedding = prost::Message::encode_to_vec(&model_b);
    pipestream_search::wal::write_manifest(&other, &log).unwrap();
    let analyze: &mut pipestream_search::reshard::Analyzer = &mut |_| panic!("nothing is analyzed");
    let refused = pipestream_search::reshard::merge(
        &[first, other],
        &dir.join("merged"),
        None,
        false,
        None,
        analyze,
    );
    let Err(refused) = refused else {
        panic!("logs of two models merged")
    };
    assert!(refused.contains("configuration differs"), "{refused}");
}
