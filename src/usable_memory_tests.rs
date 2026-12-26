use super::*;

const MACHINE: (&str, &str) = ("proc/meminfo", "MemFree: 5 kB\nMemTotal:  8000 kB\n");
const WHOLE: u64 = 8_192_000;
const V2_MOUNT: &str = "30 23 0:26 / /sys/fs/cgroup rw,nosuid shared:4 - cgroup2 cgroup2 rw\n";
const V1_MOUNT: &str = "36 25 0:31 / /sys/fs/cgroup/cpu rw shared:9 - cgroup cgroup rw,cpu\n\
     45 25 0:33 / /sys/fs/cgroup/memory rw shared:12 - cgroup cgroup rw,memory\n";

/// Usable memory under a stand-in root that holds the machine's 8,000 kB,
/// these groups and mounts, and `files`.
fn usable(tag: &str, group: &str, mounts: &str, files: &[(&str, &str)]) -> Option<u64> {
    let root = std::env::temp_dir().join(format!("usable-memory-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let fixed = [
        MACHINE,
        ("proc/self/cgroup", group),
        ("proc/self/mountinfo", mounts),
    ];
    for (path, text) in fixed.iter().chain(files) {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    let usable = usable_memory_under(&root);
    let _ = std::fs::remove_dir_all(&root);
    usable
}

#[test]
fn a_host_that_says_nothing_has_no_known_memory() {
    let nowhere = std::env::temp_dir().join("usable-memory-no-such-root");
    assert_eq!(usable_memory_under(&nowhere), None);
}

#[test]
fn a_container_with_its_own_namespace_is_limited_at_the_mount_point() {
    for (tag, limit, expected) in [("max", "max\n", WHOLE), ("set", "1000\n", 1000)] {
        let files = [("sys/fs/cgroup/memory.max", limit)];
        assert_eq!(usable(tag, "0::/\n", V2_MOUNT, &files), Some(expected));
    }
    let v1 = [("sys/fs/cgroup/memory/memory.limit_in_bytes", "2000\n")];
    let group = "5:cpu:/\n4:memory:/\n";
    assert_eq!(usable("v1", group, V1_MOUNT, &v1), Some(2000));
}

#[test]
fn a_service_is_limited_by_its_own_group_and_those_above_it() {
    let group = "0::/system.slice/node.service\n";
    let service = "sys/fs/cgroup/system.slice/node.service/memory.max";
    let slice = "sys/fs/cgroup/system.slice/memory.max";
    for (tag, own, above, expected) in [
        ("own", "3000\n", "max\n", 3000),
        ("above", "max\n", "4000\n", 4000),
        ("lowest", "3000\n", "2500\n", 2500),
        ("neither", "max\n", "max\n", WHOLE),
    ] {
        let files = [(service, own), (slice, above)];
        assert_eq!(usable(tag, group, V2_MOUNT, &files), Some(expected));
    }
    let high = "sys/fs/cgroup/system.slice/node.service/memory.high";
    let files = [(service, "3000\n"), (high, "2000\n")];
    assert_eq!(usable("high", group, V2_MOUNT, &files), Some(2000));
    // Version 1 writes a number no machine has where there is no limit.
    let files = [
        ("sys/fs/cgroup/memory/a/b/memory.limit_in_bytes", "5000\n"),
        (
            "sys/fs/cgroup/memory/memory.limit_in_bytes",
            "9223372036854771712\n",
        ),
    ];
    let group = "9:cpu,cpuacct:/x\n4:memory:/a/b\n0::/a/b\n";
    assert_eq!(usable("v1-own", group, V1_MOUNT, &files), Some(5000));
}

/// Version 1 containers see the host's name for their group, mounted as the
/// top of the tree.
#[test]
fn a_container_without_a_namespace_finds_its_group_at_the_mount_point() {
    let mounts =
        "45 25 0:33 /docker/a\\134x2db /sys/fs/cgroup/memory ro - cgroup cgroup rw,memory\n";
    let files = [
        ("sys/fs/cgroup/memory/memory.limit_in_bytes", "6000\n"),
        ("sys/fs/cgroup/memory/in/memory.limit_in_bytes", "5500\n"),
    ];
    let usable = |tag: &str, group: &str| usable(tag, group, mounts, &files);
    assert_eq!(usable("top", "4:memory:/docker/a\\x2db\n"), Some(6000));
    assert_eq!(usable("in", "4:memory:/docker/a\\x2db/in\n"), Some(5500));
    // A group the mount does not show.
    assert_eq!(usable("outside", "4:memory:/other\n"), Some(6000));
    assert_eq!(usable("up", "4:memory:/docker/a\\x2db/../c\n"), Some(6000));
}
