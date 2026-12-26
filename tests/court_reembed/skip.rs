//! `--skip-list`: the listed chunks are left out of the vectors and of a
//! check, the record saves the list's count and digest, and any other chunk
//! without a vector, or a listed chunk the source lacks, still stops the run.

use super::*;

fn run_skipping(dir: &Path, mode: &str, list: &str) -> std::process::Output {
    let path = dir.join("skip.txt");
    std::fs::write(&path, list).unwrap();
    Command::new(reembed_bin())
        .arg(format!("--chunks={}", dir.join("chunks.ndjson").display()))
        .arg(mode)
        .arg(format!("--skip-list={}", path.display()))
        .arg(format!("--model-dir={}", dir.display()))
        .arg(format!("--model-name={MODEL}"))
        .arg("--threads=2")
        .output()
        .expect("run court_reembed")
}

fn output_arg(dir: &Path) -> String {
    format!("--output={}", dir.join("embeddings.bin").display())
}

#[test]
fn the_listed_chunks_are_left_out_and_the_record_names_the_list() {
    let dir = scratch("skip");
    write_model(&dir);
    let chunks = write_chunks(&dir, &["appeal", "zzz", "court", "qqq", "denied"]);
    let list = "1 no words the model knows\n3 no words the model knows\n";
    let out = run_skipping(&dir, &output_arg(&dir), list);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    for part in [
        "left out: chunk 1: no words the model knows",
        "left out: chunk 3: no words the model knows",
        "3 kept + 2 left out = 5 chunks in the source",
    ] {
        assert!(stderr.contains(part), "{part} missing from {stderr}");
    }
    let embeddings = dir.join("embeddings.bin");
    let (_, reader) = EmbeddingReader::open(&embeddings).unwrap();
    let keys: Vec<(u64, u32)> = reader
        .map(|r| r.map(|r| (r.opinion_id, r.ordinal)).unwrap())
        .collect();
    let kept: Vec<(u64, u32)> = [0, 2, 4]
        .iter()
        .map(|&i| (chunks[i].opinion_id, chunks[i].ordinal))
        .collect();
    assert_eq!(keys, kept);
    let record = Provenance::read(&embeddings).unwrap().unwrap();
    assert_eq!(record.records, 3);
    let skipped = record.skipped.expect("the record names the skip list");
    assert_eq!(skipped.count, 2);
    assert_eq!(skipped.sha256, sha256_of(&dir.join("skip.txt")));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn an_unlisted_chunk_without_a_vector_still_stops_the_run() {
    let dir = scratch("skip-unlisted");
    write_model(&dir);
    write_chunks(&dir, &["appeal", "zzz", "court", "qqq"]);
    let out = run_skipping(&dir, &output_arg(&dir), "1 no words the model knows\n");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains("chunk 3 "), "{stderr}");
    assert!(!dir.join("embeddings.bin").exists());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_listed_chunk_the_source_lacks_stops_the_run() {
    let dir = scratch("skip-absent");
    write_model(&dir);
    write_chunks(&dir, &["appeal", "zzz", "court"]);
    let list = "1 no words the model knows\n9 from another corpus\n";
    let out = run_skipping(&dir, &output_arg(&dir), list);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(
        stderr.contains("1 chunk(s) on the skip list are not in the source, first chunk 9"),
        "{stderr}"
    );
    assert!(!dir.join("embeddings.bin").exists());
    assert!(!Provenance::path_for(&dir.join("embeddings.bin")).exists());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_check_with_the_skip_list_reports_the_rest() {
    let dir = scratch("skip-check");
    write_model(&dir);
    write_chunks(&dir, &["appeal", "zzz", "court", "qqq"]);
    let report = dir.join("unusable.txt");
    let mode = format!("--check-report={}", report.display());
    let out = run_skipping(&dir, &mode, "1 no words the model knows\n");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(
        stderr.contains("1 of 3 chunks have no usable vector"),
        "{stderr}"
    );
    assert!(
        stderr.contains("3 kept + 1 left out = 4 chunks"),
        "{stderr}"
    );
    let listed = std::fs::read_to_string(&report).unwrap();
    assert!(listed.starts_with("chunk 3 "), "{listed}");
    assert_eq!(listed.lines().count(), 1);
    let _ = std::fs::remove_dir_all(dir);
}
