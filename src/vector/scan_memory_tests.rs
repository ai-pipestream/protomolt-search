use super::*;

/// Files under a stand-in root: path and text.
type Files<'a> = &'a [(&'a str, &'a str)];

fn root(tag: &str, files: Files<'_>) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("scan-memory-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    for (path, text) in files {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    root
}

#[test]
fn usable_memory_is_the_smaller_of_the_machine_and_its_container() {
    const MACHINE: (&str, &str) = ("proc/meminfo", "MemFree: 5 kB\nMemTotal:  8000 kB\n");
    const V2: &str = "sys/fs/cgroup/memory.max";
    const V1: &str = "sys/fs/cgroup/memory/memory.limit_in_bytes";
    let cases: [(&str, Files<'_>, Option<u64>); 6] = [
        ("none", &[], None),
        ("machine", &[MACHINE], Some(8_192_000)),
        ("v2", &[MACHINE, (V2, "1000\n")], Some(1000)),
        ("v2-max", &[MACHINE, (V2, "max\n")], Some(8_192_000)),
        ("v1", &[MACHINE, (V1, "2000\n")], Some(2000)),
        (
            "v1-none",
            &[MACHINE, (V1, "9223372036854771712\n")],
            Some(8_192_000),
        ),
    ];
    for (tag, files, expected) in cases {
        let root = root(tag, files);
        assert_eq!(usable_memory(&root), expected, "{tag}");
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[test]
fn the_report_warns_only_when_the_images_do_not_fit() {
    let memory = ScanMemory::with_limit(0);
    assert_eq!(memory.limit_bytes(), Some(0));
    assert!(!memory.startup_report().contains("WARNING"));
    assert_eq!(ScanMemory::with_limit(u64::MAX).limit_bytes(), None);
}
