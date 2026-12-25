//! `examples/court_reembed` end to end on a made-up F16 model and three
//! chunks: each vector is the model run on its chunk's whole text, in the
//! chunks file's order, with the model record beside the file. A chunk the
//! model has no vector for stops the run, and an existing output is never
//! overwritten.

use std::path::{Path, PathBuf};
use std::process::Command;

use pipestream_search::demo::court::{Chunk, EmbeddingReader, Provenance};
use protomolt_embedder::StaticEmbedder;

#[path = "court_reembed/skip.rs"]
mod skip;

const MODEL: &str = "made-up/f16-model@1";

fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("court-reembed-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A WordPiece model of four pieces whose two-wide table is stored as F16
/// bits (1.0, 0.5, -0.25 and 2.0 are exact in F16).
fn write_model(dir: &Path) {
    let tokenizer = serde_json::json!({
        "normalizer": {"type": "BertNormalizer", "clean_text": true,
                        "handle_chinese_chars": true, "strip_accents": null, "lowercase": true},
        "pre_tokenizer": {"type": "BertPreTokenizer"},
        "added_tokens": [{"id": 0, "content": "[UNK]", "special": true}],
        "model": {"type": "WordPiece", "unk_token": "[UNK]",
                   "continuing_subword_prefix": "##", "max_input_chars_per_word": 100,
                   "vocab": {"[UNK]": 0, "appeal": 1, "court": 2, "denied": 3}}
    });
    std::fs::write(dir.join("tokenizer.json"), tokenizer.to_string()).unwrap();
    // [UNK] [2, 2], appeal [1, 0], court [0.5, -0.25], denied [0, 2].
    let bits: [u16; 8] = [
        0x4000, 0x4000, 0x3c00, 0x0000, 0x3800, 0xb400, 0x0000, 0x4000,
    ];
    let header = r#"{"embeddings":{"dtype":"F16","shape":[4,2],"data_offsets":[0,16]}}"#;
    let mut st = (header.len() as u64).to_le_bytes().to_vec();
    st.extend_from_slice(header.as_bytes());
    for b in bits {
        st.extend_from_slice(&b.to_le_bytes());
    }
    std::fs::write(dir.join("model.safetensors"), st).unwrap();
}

fn chunk(i: u64, text: &str) -> Chunk {
    Chunk {
        chunk_id: i,
        opinion_id: 500 + i / 2,
        cluster_id: 7,
        span_start: 0,
        span_end: text.len() as u32,
        ordinal: (i % 2) as u32,
        src_line: i / 2,
        text: text.to_string(),
    }
}

fn write_chunks(dir: &Path, texts: &[&str]) -> Vec<Chunk> {
    let chunks: Vec<Chunk> = texts
        .iter()
        .enumerate()
        .map(|(i, t)| chunk(i as u64, t))
        .collect();
    let lines: Vec<String> = chunks
        .iter()
        .map(|c| serde_json::to_string(c).unwrap())
        .collect();
    std::fs::write(dir.join("chunks.ndjson"), lines.join("\n") + "\n").unwrap();
    chunks
}

fn reembed_bin() -> PathBuf {
    let mut build = Command::new(env!("CARGO"));
    build.current_dir(env!("CARGO_MANIFEST_DIR")).args([
        "build",
        "--example",
        "court_reembed",
        "--message-format=json",
    ]);
    if !cfg!(debug_assertions) {
        build.arg("--release");
    }
    let out = build.output().expect("run cargo build");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|msg| msg["target"]["name"] == "court_reembed")
        .find_map(|msg| msg["executable"].as_str().map(PathBuf::from))
        .expect("cargo reported no court_reembed executable")
}

fn run(dir: &Path) -> std::process::Output {
    run_with(
        dir,
        &format!("--output={}", dir.join("embeddings.bin").display()),
    )
}

fn run_with(dir: &Path, mode: &str) -> std::process::Output {
    Command::new(reembed_bin())
        .arg(format!("--chunks={}", dir.join("chunks.ndjson").display()))
        .arg(mode)
        .arg(format!("--model-dir={}", dir.display()))
        .arg(format!("--model-name={MODEL}"))
        .arg("--threads=2")
        .output()
        .expect("run court_reembed")
}

fn sha256_of(path: &Path) -> String {
    turbo_sha256::sha256(&std::fs::read(path).unwrap()).to_hex()
}

#[test]
fn every_chunk_is_embedded_from_its_whole_text_with_a_model_record() {
    let dir = scratch("ok");
    write_model(&dir);
    let chunks = write_chunks(&dir, &["Appeal denied", "the court", "court court appeal"]);
    let out = run(&dir);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let model = StaticEmbedder::load(&dir).unwrap();
    let (dim, reader) = EmbeddingReader::open(&dir.join("embeddings.bin")).unwrap();
    assert_eq!(dim, 2);
    let records: Vec<_> = reader.map(Result::unwrap).collect();
    assert_eq!(records.len(), chunks.len());
    for (record, chunk) in records.iter().zip(&chunks) {
        assert_eq!(
            (record.opinion_id, record.ordinal),
            (chunk.opinion_id, chunk.ordinal)
        );
        assert_eq!(
            Some(record.vector.clone()),
            model.embed(&chunk.text),
            "{}",
            chunk.text
        );
    }
    // "the" is unknown, so "the court" is court's row alone, made unit.
    let (x, y) = (0.5f64, -0.25f64);
    let n = (x * x + y * y).sqrt();
    assert_eq!(records[1].vector, vec![(x / n) as f32, (y / n) as f32]);

    let record = Provenance::read(&dir.join("embeddings.bin"))
        .unwrap()
        .unwrap();
    assert_eq!(
        record,
        Provenance {
            model: MODEL.to_string(),
            dims: 2,
            records: 3,
            safetensors_sha256: sha256_of(&dir.join("model.safetensors")),
            tokenizer_sha256: sha256_of(&dir.join("tokenizer.json")),
            skipped: None,
        }
    );

    let again = run(&dir);
    let stderr = String::from_utf8_lossy(&again.stderr);
    assert!(
        !again.status.success() && stderr.contains("refusing to overwrite"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_chunk_the_model_has_no_vector_for_stops_the_run_by_name() {
    let dir = scratch("unknown");
    write_model(&dir);
    write_chunks(&dir, &["appeal", "zzz qqq", "court"]);
    let out = run(&dir);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    for part in ["chunk 1", "opinion 500", "ordinal 1", MODEL, "no vector"] {
        assert!(stderr.contains(part), "{part} missing from {stderr}");
    }
    assert!(!dir.join("embeddings.bin").exists());
    assert!(!Provenance::path_for(&dir.join("embeddings.bin")).exists());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_check_lists_every_unusable_chunk_and_writes_no_vectors() {
    let dir = scratch("check");
    write_model(&dir);
    write_chunks(&dir, &["appeal", "zzz", "court", "qqq www", "denied"]);
    let report = dir.join("unusable.txt");
    let out = run_with(&dir, &format!("--check-report={}", report.display()));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(
        stderr.contains("2 of 5 chunks have no usable vector"),
        "{stderr}"
    );
    let lines: Vec<String> = std::fs::read_to_string(&report)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(
        lines[0].starts_with("chunk 1 (opinion 500, ordinal 1"),
        "{lines:?}"
    );
    assert!(
        lines[1].starts_with("chunk 3 (opinion 501, ordinal 1"),
        "{lines:?}"
    );
    assert!(lines
        .iter()
        .all(|line| line.contains(MODEL) && line.contains("no vector")));
    assert!(!dir.join("embeddings.bin").exists());

    let both = Command::new(reembed_bin())
        .arg(format!("--chunks={}", dir.join("chunks.ndjson").display()))
        .arg(format!(
            "--check-report={}",
            dir.join("other.txt").display()
        ))
        .arg(format!("--output={}", dir.join("embeddings.bin").display()))
        .arg(format!("--model-dir={}", dir.display()))
        .arg(format!("--model-name={MODEL}"))
        .arg("--threads=1")
        .output()
        .unwrap();
    assert!(
        !both.status.success() && String::from_utf8_lossy(&both.stderr).contains("drop --output")
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// The record cannot be written: a directory stands where it goes. The run
/// fails, and no embeddings file is left that names no model.
#[test]
fn a_run_that_cannot_write_its_record_leaves_no_output() {
    let dir = scratch("no-record");
    write_model(&dir);
    write_chunks(&dir, &["appeal", "court"]);
    std::fs::create_dir(dir.join("embeddings.bin.model.partial")).unwrap();
    let out = run(&dir);
    assert!(!out.status.success());
    assert!(!dir.join("embeddings.bin").exists());
    let _ = std::fs::remove_dir_all(dir);
}

/// The chunks file breaks off after a first batch that held an unusable
/// chunk. The list so far is not left as the report.
#[test]
fn a_check_that_stops_leaves_no_report() {
    let dir = scratch("check-stopped");
    write_model(&dir);
    let mut texts = vec!["appeal"; 65_536];
    texts[1] = "zzz";
    write_chunks(&dir, &texts);
    let path = dir.join("chunks.ndjson");
    let mut chunks = std::fs::read_to_string(&path).unwrap();
    chunks.push_str("{\"chunk_id\": 65536");
    std::fs::write(&path, chunks).unwrap();
    let report = dir.join("unusable.txt");
    let out = run_with(&dir, &format!("--check-report={}", report.display()));
    assert!(!out.status.success());
    assert!(!report.exists());
    let _ = std::fs::remove_dir_all(dir);
}
