//! Moved from `reshard.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

/// A generation whose manifest records preexisting state (an installed
/// snapshot image, or logging enabled on an already-populated shard) is
/// not full history: both reshard entry points must refuse it before
/// doing any work.
#[test]
fn reshard_refuses_a_log_with_preexisting_state() {
    let dir = tempdir("preexisting");
    let mut manifest = pipestream_search::wal::WalManifest {
        generation: 1,
        preexisting_vectors: 123,
        ..bare_manifest(4)
    };
    manifest.set_backend_config(
        pipestream_search::vector::embedded_turbovec_config(BIT_WIDTH, &[0.0; DIM], &[1.0; DIM])
            .unwrap(),
    );
    let writer = pipestream_search::wal::WalWriter::create(&dir, manifest).unwrap();
    let gen = writer.dir().to_path_buf();
    drop(writer);

    let mut analyze = |_docs: &[(
        &str,
        Option<&AnalysisSpec>,
        pipestream_search::analyzer::SessionLayers,
    )]|
     -> Result<Vec<AnalyzedDoc>, String> {
        unreachable!("reshard must refuse before analyzing anything")
    };
    let out_dir = dir.join("out");
    let req =
        reshard::SplitRequest::new(std::slice::from_ref(&gen), 2, &out_dir).slot_stride(25_000_000);
    let err = reshard::split_logs_with(&req, &mut analyze)
        .expect_err("split must refuse preexisting state");
    assert!(err.contains("preexisting"), "{err}");
    let err = reshard::merge(&[gen], &out_dir, None, false, None, &mut analyze)
        .expect_err("merge must refuse preexisting state");
    assert!(err.contains("preexisting"), "{err}");
}
