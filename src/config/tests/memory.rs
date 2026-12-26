use super::{args, config_flag, temp_file};
use crate::config::parse;

#[test]
fn scan_memory_is_one_byte_count_and_only_for_mapped_images() {
    let path = temp_file(
        "pipestream_search_scan_memory",
        r#"
role = "node"
scan_memory_bytes = 5000000000

[[shards]]
index = "/data/a.tv"
"#,
    );
    let node = ["--role=node", "--index=/data/a.tv"];
    let file = config_flag(&path);
    let bytes = |pairs: &[&str]| parse(&args(pairs)).map(|cfg| cfg.scan_memory_bytes);
    assert_eq!(bytes(&node), Ok(None));
    assert_eq!(bytes(&[&file]), Ok(Some(5_000_000_000)));
    assert_eq!(bytes(&[&file, "--scan-memory-bytes=0"]), Ok(Some(0)));
    for bad in ["-1", "4GB", ""] {
        let error = bytes(&[node[0], node[1], &format!("--scan-memory-bytes={bad}")]).unwrap_err();
        assert!(error.contains("invalid --scan-memory-bytes"), "{error}");
    }
    let error = bytes(&[&file, "--vector-mmap=false"]).unwrap_err();
    assert!(error.contains("--vector-mmap=false"), "{error}");
    let _ = std::fs::remove_file(path);
}

#[test]
fn write_memory_is_one_positive_byte_count() {
    let path = temp_file(
        "pipestream_search_write_memory",
        r#"
role = "node"
write_memory_bytes = 2000000000

[[shards]]
index = "/data/a.tv"
"#,
    );
    let file = config_flag(&path);
    let bytes = |pairs: &[&str]| parse(&args(pairs)).map(|cfg| cfg.write_memory_bytes);
    assert_eq!(bytes(&["--role=node", "--index=/data/a.tv"]), Ok(None));
    assert_eq!(bytes(&[&file]), Ok(Some(2_000_000_000)));
    assert_eq!(
        bytes(&[&file, "--write-memory-bytes=5000000000"]),
        Ok(Some(5_000_000_000))
    );
    for (bad, reason) in [
        ("0", "must be positive"),
        ("-1", "invalid --write-memory-bytes"),
        ("2GB", "invalid --write-memory-bytes"),
    ] {
        let error = bytes(&[&file, &format!("--write-memory-bytes={bad}")]).unwrap_err();
        assert!(error.contains(reason), "{error}");
    }
    let _ = std::fs::remove_file(path);
}
