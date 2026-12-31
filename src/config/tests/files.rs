use super::{args, config_flag, temp_file, with};
use crate::config::{parse, Role};

#[test]
fn vector_backend_is_provider_neutral_and_can_vary_per_shard() {
    let path = temp_file(
        "pipestream_search_backends",
        r#"
role = "node"
vector_backend = "default-provider"

[[shards]]
index = "/data/a.vector"

[[shards]]
index = "/data/b.vector"
vector_backend = "shard-provider"
"#,
    );
    let cfg = parse(&args(&[&config_flag(&path)])).unwrap();
    let _ = std::fs::remove_file(path);
    assert_eq!(cfg.shards[0].vector_backend, "default-provider");
    assert_eq!(cfg.shards[1].vector_backend, "shard-provider");
    let cli = parse(&args(&[
        "--role=node",
        "--index=/data/c.vector",
        "--vector-backend=cli-provider",
    ]))
    .unwrap();
    assert_eq!(cli.shards[0].vector_backend, "cli-provider");
}

#[test]
fn toml_file_multi_shard() {
    let path = temp_file(
        "pipestream_search_cfg",
        r#"
role = "both"
coord_listen = "0.0.0.0:51050"
nodes = ["host-a:50051", "host-b:50052"]
chunk_blocks = 16
floor_sharing = false
max_message_mib = 32
max_search_message_mib = 2
max_concurrent_streams = 64

[[shards]]
listen = "0.0.0.0:50051"
index = "/data/shard-0.tv"
slot_offset = 0

[[shards]]
listen = "0.0.0.0:50052"
index = "/data/shard-1.tv"
slot_offset = 20000
slot_limit = 40000
"#,
    );
    let cfg = parse(&args(&[&config_flag(&path)])).unwrap();
    let _ = std::fs::remove_file(&path);
    assert_eq!(cfg.role, Role::Both);
    assert_eq!(cfg.coord_listen.port(), 51050);
    assert_eq!(
        cfg.node_addrs,
        ["http://host-a:50051", "http://host-b:50052"]
    );
    assert_eq!(cfg.shards.len(), 2);
    assert_eq!(cfg.shards[1].listen.port(), 50052);
    assert_eq!(cfg.shards[1].slot_offset, 20000);
    assert_eq!(cfg.shards[0].slot_limit, None);
    assert_eq!(cfg.shards[1].slot_limit, Some(40000));
    assert_eq!(
        cfg.shards[1].index_path.as_deref(),
        Some(std::path::Path::new("/data/shard-1.tv"))
    );
    assert_eq!(cfg.chunk_blocks, 16);
    assert!(!cfg.share_floors);
    assert_eq!(cfg.max_message_bytes, 32 * 1024 * 1024);
    assert_eq!(cfg.max_search_message_bytes, 2 * 1024 * 1024);
    assert_eq!(cfg.max_concurrent_streams, 64);
}

#[test]
fn cli_overrides_file() {
    let path = temp_file(
        "pipestream_search_ovr",
        "role = \"node\"\nchunk_blocks = 16\n\n[[shards]]\nindex = \"/data/a.tv\"\n",
    );
    let cfg = parse(&args(&[&config_flag(&path), "--chunk-blocks=99"])).unwrap();
    let _ = std::fs::remove_file(&path);
    assert_eq!(cfg.chunk_blocks, 99);
    assert_eq!(cfg.shards.len(), 1);
}

#[test]
fn every_shard_names_its_vector_field_itself_or_through_the_process() {
    let body = |top: &str, own: &str| {
        format!("role = \"node\"\nallow_plaintext = true\n{top}\n[[shards]]\nindex = \"/data/a.tv\"\n{own}\n[[shards]]\nindex = \"/data/b.tv\"\n")
    };
    let load = |stem: &str, text: String, flags: &[&str]| {
        let path = temp_file(stem, &text);
        let mut all = vec![config_flag(&path)];
        all.extend(flags.iter().map(|flag| flag.to_string()));
        all.extend(super::EMBEDDING.map(String::from));
        let result = parse(&all);
        let _ = std::fs::remove_file(path);
        result
    };
    let named = body("vector_field = \"title\"", "vector_field = \"body\"");
    let cfg = load("pipestream_search_vector_field", named, &[]).unwrap();
    assert_eq!(cfg.shards[0].vector_field, "body");
    assert_eq!(cfg.shards[1].vector_field, "title");
    let partial = body("", "vector_field = \"body\"");
    let error = load(
        "pipestream_search_vector_field_partial",
        partial.clone(),
        &[],
    )
    .unwrap_err();
    assert!(
        error.contains("shards[1]") && error.contains("--vector-field"),
        "{error}"
    );
    let cfg = load(
        "pipestream_search_vector_field_flag",
        partial,
        &["--vector-field=cli"],
    )
    .unwrap();
    assert_eq!(cfg.shards[1].vector_field, "cli");
    let empty = body("vector_field = \"\"", "");
    assert!(load("pipestream_search_vector_field_empty", empty, &[]).is_err());
    let cli = ["--role=node", "--allow-plaintext", "--demo-vectors=10"].map(String::from);
    assert!(parse(&cli).unwrap_err().contains("--vector-field"));
    let built_from = format!("--turbovec-cluster-built-from=0 1 {}", "0a".repeat(32));
    let clustered = [
        "--role=coordinator",
        "--allow-plaintext",
        "--nodes=10.0.0.1:1",
        "--turbovec-coordinator=10.0.0.2:1",
        &built_from,
    ]
    .map(String::from);
    assert!(parse(&clustered).unwrap_err().contains("--vector-field"));
}

/// Two shards on one index path would open one set of files twice.
#[test]
fn two_shards_on_one_index_fail() {
    let path = temp_file(
        "pipestream_search_shared_index",
        "role = \"node\"\n\n[[shards]]\nindex = \"/data/a.tv\"\ncollection = \"books\"\n\n\
         [[shards]]\nindex = \"/data/a.tv\"\ncollection = \"films\"\n",
    );
    let result = parse(&args(&[&config_flag(&path)]));
    let _ = std::fs::remove_file(&path);
    let error = result.unwrap_err();
    assert!(
        error.contains("shards[0] and shards[1] both use index /data/a.tv"),
        "{error}"
    );
}

/// One index reached by two spellings, or through a link, is one index.
#[cfg(unix)]
#[test]
fn two_spellings_of_one_index_fail() {
    let dir = std::env::temp_dir().join(format!("pipestream_spelling_{}", std::process::id()));
    std::fs::create_dir_all(dir.join("sub")).unwrap();
    std::os::unix::fs::symlink(&dir, dir.join("link")).unwrap();
    let d = dir.display();
    // The index not on disk yet (its directory is resolved), then an
    // index on disk reached through a link to it.
    for second in [
        format!("{d}/sub/../a.tv"),
        format!("{d}/./a.tv"),
        format!("{d}/link/a.tv"),
        format!("{d}/b.tv"),
    ] {
        if second.ends_with("b.tv") {
            std::fs::write(dir.join("a.tv"), b"").unwrap();
            std::os::unix::fs::symlink("a.tv", dir.join("b.tv")).unwrap();
        }
        let path = temp_file(
            "pipestream_search_spelled_index",
            &format!(
                "role = \"node\"\n\n[[shards]]\nindex = \"{d}/a.tv\"\ncollection = \"books\"\n\n\
                 [[shards]]\nindex = \"{second}\"\ncollection = \"films\"\n"
            ),
        );
        let result = parse(&args(&[&config_flag(&path)]));
        let _ = std::fs::remove_file(&path);
        let error = result.unwrap_err();
        assert!(
            error.contains("shards[0] and shards[1] both use index"),
            "{second}: {error}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn file_shard_needs_exactly_one_source() {
    let path = temp_file(
        "pipestream_search_bad",
        "role = \"node\"\n\n[[shards]]\nslot_offset = 7\n",
    );
    let result = parse(&args(&[&config_flag(&path)]));
    let _ = std::fs::remove_file(&path);
    assert!(result
        .unwrap_err()
        .contains("exactly one of index / demo_vectors"));
}

#[test]
fn durable_control_requires_a_coordinator_map_and_parses_policy() {
    let map = temp_file(
        "control-map",
        "generation = 4\n\n[[shards]]\naddr = \"node:50051\"\nslot_offset = 0\n",
    );
    let state = map.with_file_name(format!("control-state-{}.json", std::process::id()));
    let map_flag = format!("--shard-map={}", map.display());
    let state_flag = format!("--control-state={}", state.display());
    let cfg = parse(&args(&[
        "--role=coordinator",
        &map_flag,
        &state_flag,
        "--control-reconcile-ms=250",
        "--control-lease-ms=5000",
        "--control-replication-factor=3",
        "--control-split-rows=1000",
        "--control-merge-rows=100",
        "--control-compact-segments=6",
        "--control-compact-tombstone-ppm=50000",
    ]))
    .unwrap();
    assert_eq!(cfg.control_state_path.as_deref(), Some(state.as_path()));
    assert_eq!(cfg.control_reconcile_ms, 250);
    assert_eq!(cfg.control_lease_ms, 5_000);
    assert_eq!(cfg.control_replication_factor, 3);
    assert_eq!(cfg.control_split_rows, 1_000);
    assert_eq!(cfg.control_merge_rows, 100);
    assert_eq!(cfg.control_compact_segments, 6);
    assert_eq!(cfg.control_compact_tombstone_ppm, 50_000);
    let without_map = ["--role=coordinator", "--nodes=node:50051", &state_flag];
    assert!(parse(&args(&without_map)).is_err());
    let too_wide = "--control-compact-segments=4294967296";
    assert!(parse(&args(&[
        "--role=coordinator",
        &map_flag,
        &state_flag,
        too_wide
    ]))
    .is_err());
    let lease = "--control-lease-ms=10";
    assert!(parse(&args(&[
        "--role=coordinator",
        &map_flag,
        &state_flag,
        lease
    ]))
    .is_err());
    std::fs::remove_file(map).unwrap();
}

#[test]
fn shard_map_parses_replicas() {
    let path = temp_file(
        "pipestream_search_replicas",
        "[[shards]]\naddr = \"host-a:50051\"\nreplica = \"host-a2:50051\"\n\n\
         [[shards]]\naddr = \"host-b:50051\"\n",
    );
    let flag = format!("--shard-map={}", path.display());
    let cfg = parse(&args(&["--role=coordinator", &flag])).unwrap();
    let _ = std::fs::remove_file(&path);
    assert_eq!(
        cfg.replica_addrs,
        [Some("http://host-a2:50051".to_string()), None]
    );
    assert_eq!(cfg.replica_sync_ms, 1_000, "a replica turns catch-up on");
    assert_eq!(cfg.shard_map_reload_ms, 1_000, "a shard map is polled");
}

#[test]
fn shard_map_replaces_nodes() {
    let path = temp_file(
        "pipestream_search_shardmap",
        r#"
generation = 7

[[shards]]
addr = "host-a:50051"
slot_offset = 0
hash_lo = 0
hash_hi = 9223372036854775807

[[shards]]
addr = "host-b:50051"
slot_offset = 25000000
"#,
    );
    let flag = format!("--shard-map={}", path.display());
    let cfg = parse(&args(&["--role=coordinator", &flag])).unwrap();
    let map = cfg.shard_map.expect("shard map parsed");
    assert_eq!(map.generation, 7);
    assert_eq!(map.shards.len(), 2);
    assert_eq!(map.shards[1].slot_offset, Some(25_000_000));
    assert_eq!(map.shards[1].hash_lo, None);
    assert_eq!(
        cfg.node_addrs,
        ["http://host-a:50051", "http://host-b:50051"]
    );
    let error = parse(&args(&["--role=coordinator", &flag, "--nodes=a:1"])).unwrap_err();
    assert!(error.contains("replaces --nodes"), "{error}");
    let _ = std::fs::remove_file(&path);
    let error = parse(&args(&[
        "--role=coordinator",
        "--nodes=a:1",
        "--shard-map-reload-ms=5",
    ]))
    .unwrap_err();
    assert!(error.contains("requires --shard-map"), "{error}");
}

#[test]
fn named_collections_replace_the_top_level_dataset() {
    let path = temp_file(
        "pipestream_search_collections",
        r#"
role = "coordinator"
default_collection = "books"

[[collections]]
name = "books"
nodes = ["host-a:50051"]
bm25_k1 = 0.9

[[collections]]
name = "papers"
nodes = ["host-b:50051"]
"#,
    );
    let flag = config_flag(&path);
    let cfg = parse(&args(&[&flag, "--bm25-b=0.5"])).unwrap();
    assert_eq!(cfg.collections.len(), 2);
    assert_eq!(cfg.collections[0].node_addrs, ["http://host-a:50051"]);
    assert_eq!(
        (cfg.collections[0].bm25_k1, cfg.collections[0].bm25_b),
        (0.9, 0.5)
    );
    assert_eq!(cfg.collections[1].bm25_k1, 1.2);
    assert_eq!(cfg.default_collection.as_deref(), Some("books"));
    let error = parse(&args(&[&flag, "--nodes=host-c:50051"])).unwrap_err();
    assert!(error.contains("`collections` replaces --nodes"), "{error}");
    let error = parse(&args(&[&flag, "--relay"])).unwrap_err();
    assert!(error.contains("not multiplexed through a relay"), "{error}");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn dense_execution_policy_parses_v2_paths_and_refuses_v1_toml_at_load() {
    let top_file = temp_file(
        "pipestream_search_dense_policy_top",
        r#"
role = "coordinator"
nodes = ["host-a:50051"]
dense_execution_policy = "/etc/pipestream/policy.binpb"
"#,
    );
    let top_cfg = parse(&args(&[&config_flag(&top_file)])).unwrap();
    let _ = std::fs::remove_file(&top_file);
    assert_eq!(
        top_cfg.dense_execution_policy.as_deref(),
        Some(std::path::Path::new("/etc/pipestream/policy.binpb"))
    );

    let col_file = temp_file(
        "pipestream_search_dense_policy_collection",
        r#"
role = "coordinator"

[[collections]]
name = "books"
nodes = ["host-a:50051"]
dense_execution_policy = "/etc/pipestream/books-policy.binpb"
"#,
    );
    let col_cfg = parse(&args(&[&config_flag(&col_file)])).unwrap();
    let _ = std::fs::remove_file(&col_file);
    assert_eq!(
        col_cfg.collections[0].dense_execution_policy.as_deref(),
        Some(std::path::Path::new("/etc/pipestream/books-policy.binpb"))
    );

    let v1_toml = temp_file(
        "pipestream_search_dense_policy_v1_toml",
        "format_version = 1\npolicy_id = \"retired-v1\"\n",
    );
    let cli_cfg = parse(&args(&[
        "--role=coordinator",
        "--nodes=host-a:50051",
        &format!("--dense-execution-policy={}", v1_toml.display()),
    ]))
    .unwrap();
    let load_err = crate::dense_policy::DenseExecutionPolicy::load(
        cli_cfg.dense_execution_policy.as_deref().unwrap(),
    )
    .unwrap_err();
    let _ = std::fs::remove_file(&v1_toml);
    let version = format!("version-{}", crate::dense_policy::FORMAT_VERSION);
    assert!(load_err.contains(&version), "{load_err}");
}

#[test]
fn a_blank_dense_execution_policy_is_refused_everywhere() {
    let refused = |err: &str| err.contains("`dense_execution_policy` is blank");
    for (tag, body) in [
        (
            "top",
            "role = \"coordinator\"\nnodes = [\"host-a:50051\"]\ndense_execution_policy = \"\"\n",
        ),
        (
            "collection",
            "role = \"coordinator\"\n\n[[collections]]\nname = \"books\"\n\
             nodes = [\"host-a:50051\"]\ndense_execution_policy = \"  \"\n",
        ),
    ] {
        let path = temp_file(&format!("pipestream_search_blank_dense_policy_{tag}"), body);
        let err = parse(&args(&[&config_flag(&path)])).unwrap_err();
        let _ = std::fs::remove_file(&path);
        assert!(refused(&err), "{tag}: {err}");
    }
    let cli_err = parse(&args(&[
        "--role=coordinator",
        "--nodes=host-a:50051",
        "--dense-execution-policy=",
    ]))
    .unwrap_err();
    assert!(refused(&cli_err), "{cli_err}");
}

#[test]
fn the_safety_timeouts_and_partial_answers_are_read_from_the_file_and_yield_to_flags() {
    let node = ["--role=node", "--demo-vectors=10"];
    let path = temp_file(
        "pipestream_search_safety_timeouts",
        "shard_timeout_ms = 2500\nquery_timeout_ms = 9000\nversion_check_timeout_ms = 80\nallow_partial_results = false\n",
    );
    let from_file = parse(&with(&node, &[&config_flag(&path)])).unwrap();
    let overridden = parse(&with(
        &node,
        &[
            &config_flag(&path),
            "--shard-timeout-ms=700",
            "--allow-partial-results=true",
        ],
    ))
    .unwrap();
    let _ = std::fs::remove_file(&path);
    assert_eq!(from_file.shard_timeout_ms, 2500);
    assert_eq!(from_file.query_timeout_ms, 9000);
    assert!(!from_file.allow_partial_results);
    assert_eq!(from_file.version_check_timeout_ms, 80);
    assert_eq!(overridden.shard_timeout_ms, 700);
    assert_eq!(overridden.query_timeout_ms, 9000);
    assert!(overridden.allow_partial_results);

    for (stem, refused, names) in [
        (
            "pipestream_search_shard_timeout_zero",
            "shard_timeout_ms = 0\n",
            "--shard-timeout-ms must be 1 to 3600000, got 0",
        ),
        (
            "pipestream_search_query_timeout_long",
            "query_timeout_ms = 3600001\n",
            "--query-timeout-ms must be 1 to 3600000, got 3600001",
        ),
        (
            "pipestream_search_version_check_timeout_zero",
            "version_check_timeout_ms = 0\n",
            "--version-check-timeout-ms must be 1 to 3600000, got 0",
        ),
    ] {
        let path = temp_file(stem, refused);
        let parsed = parse(&with(&node, &[&config_flag(&path)]));
        let _ = std::fs::remove_file(&path);
        let error = parsed
            .err()
            .unwrap_or_else(|| panic!("{refused} was accepted"));
        assert!(error.to_string().contains(names), "{refused}: {error}");
    }
}

#[test]
fn every_shard_states_its_embedding_itself_or_through_the_process() {
    let body = |own: &str| {
        format!(
            "role = \"node\"\nallow_plaintext = true\nvector_field = \"v\"\n\
             [[shards]]\nindex = \"/data/a.tv\"\n{own}\n[[shards]]\nindex = \"/data/b.tv\"\n"
        )
    };
    let load = |stem: &str, text: String, flags: &[&str]| {
        let path = temp_file(stem, &text);
        let mut all = vec![config_flag(&path)];
        all.extend(flags.iter().map(|flag| flag.to_string()));
        let result = parse(&all);
        let _ = std::fs::remove_file(path);
        result
    };
    let own = "[shards.vector_embedding]\nmodel = \"own\"\ndims = 4\nsimilarity = \"cosine\"\nnormalize = true\n";
    let error = load("pipestream_search_embedding_partial", body(own), &[]).unwrap_err();
    assert!(
        error.contains("shards[1]") && error.contains("there is no default"),
        "{error}"
    );
    let cfg = load(
        "pipestream_search_embedding_flags",
        body(own),
        &super::EMBEDDING,
    )
    .unwrap();
    let first = &cfg.shards[0].vector_embedding;
    assert_eq!(
        (first.model.as_str(), first.dims, first.normalize),
        ("own", 4, true)
    );
    assert_eq!(
        first.similarity,
        crate::pb::VectorEmbeddingSimilarity::Cosine as i32
    );
    let second = &cfg.shards[1].vector_embedding;
    assert_eq!((second.model.as_str(), second.dims), ("test-model", 128));
    let half = ["--vector-embedding-model=m", "--vector-embedding-dims=8"];
    let error = load("pipestream_search_embedding_half", body(""), &half).unwrap_err();
    assert!(error.contains("all of"), "{error}");
    let mut misspelled = super::EMBEDDING.to_vec();
    misspelled[2] = "--vector-embedding-similarity=dot";
    let error = load("pipestream_search_embedding_dot", body(""), &misspelled).unwrap_err();
    assert!(error.contains("\"dot\" is not one of"), "{error}");
    let mut yes = super::EMBEDDING.to_vec();
    yes[3] = "--vector-embedding-normalize=yes";
    let error = load("pipestream_search_embedding_yes", body(""), &yes).unwrap_err();
    assert!(error.contains("true or false"), "{error}");
}

#[test]
fn the_embedding_stated_twice_by_table_and_flags_is_refused() {
    let text = "role = \"node\"\nallow_plaintext = true\nvector_field = \"v\"\n\
                [vector_embedding]\nmodel = \"m\"\ndims = 8\nsimilarity = \"dot_product\"\n\
                normalize = false\n[[shards]]\nindex = \"/data/a.tv\"\n";
    let path = temp_file("pipestream_search_embedding_twice", text);
    let mut all = vec![config_flag(&path)];
    all.extend(super::EMBEDDING.map(String::from));
    let result = parse(&all);
    let _ = std::fs::remove_file(path);
    let error = result.unwrap_err();
    assert!(error.contains("stated twice"), "{error}");
}

#[test]
fn a_shard_map_with_overlapping_slot_ranges_is_refused() {
    let map = |second_offset: u64| {
        let text = format!(
            "[[shards]]\naddr = \"host-a:50051\"\nreplica = \"host-a2:50051\"\n\
             slot_offset = 0\nslot_limit = 100\n\n\
             [[shards]]\naddr = \"host-b:50051\"\nslot_offset = {second_offset}\n\
             slot_limit = 200\n"
        );
        let path = temp_file("pipestream_search_slot_ranges", &text);
        let map = crate::config::load_shard_map(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        map
    };
    let adjacent = map(100);
    assert_eq!(adjacent.shards[0].slot_limit, Some(100));
    crate::coordinator::check_shard_map(&adjacent).unwrap();
    let error = crate::coordinator::check_shard_map(&map(50)).unwrap_err();
    assert!(
        error.contains(
            "shard map entry 1 (host-b:50051) starts at id 50, inside the range 0..100 of \
             shard map entry 0 (host-a:50051)"
        ),
        "{error}"
    );
}
