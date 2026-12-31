//! One shard as a process of its own, holding rows made from its number.

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};

use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::harness::{
    fit_calibration, seeded_index, start_node, stated_embedding, unit_vectors, TEST_MODEL,
};
use pipestream_search::hnsw::HnswConfig;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{AddDocumentsRequest, AddVectorsRequest, FlushRequest, IntegerValue};
use pipestream_search::vector::VectorIndex;

use super::{number, value};

/// The first argument of a shard's process.
pub const ROLE: &str = "shard";

/// The column that holds the number of a row's shard.
pub const SHARD_COLUMN: &str = "shard";

const BITS: usize = 4;
const WORDS: u64 = 20_000;
const WORDS_PER_TEXT: usize = 40;

#[derive(Clone, Copy, PartialEq)]
pub enum Backend {
    FullScan,
    Hnsw,
}

impl Backend {
    fn name(self) -> &'static str {
        match self {
            Self::FullScan => "full-scan",
            Self::Hnsw => "hnsw",
        }
    }

    pub fn named(name: &str) -> Result<Self, String> {
        [Self::FullScan, Self::Hnsw]
            .into_iter()
            .find(|backend| backend.name() == name)
            .ok_or_else(|| format!("no backend {name:?}"))
    }
}

/// A shard's process, ended when this is dropped, and its files with it.
pub struct ShardProcess {
    child: Child,
    files: Option<PathBuf>,
    pub addr: String,
}

impl ShardProcess {
    /// Build `shards` shards side by side.
    pub fn start_all(
        shards: usize,
        rows: usize,
        dim: usize,
        backend: Backend,
        on_disk: bool,
    ) -> Result<Vec<Self>, String> {
        let this = std::env::current_exe().map_err(|e| e.to_string())?;
        let children: Vec<Self> = (0..shards)
            .map(|shard| {
                let files = on_disk.then(|| {
                    let name = format!("stream-routes-{}-{shard}", std::process::id());
                    std::env::temp_dir().join(name)
                });
                if let Some(files) = &files {
                    std::fs::create_dir(files).map_err(|e| format!("{}: {e}", files.display()))?;
                }
                let child = Command::new(&this)
                    .arg(ROLE)
                    .args(files.iter().map(|dir| format!("--files={}", dir.display())))
                    .arg(format!("--backend={}", backend.name()))
                    .arg(format!("--shard={shard}"))
                    .arg(format!("--first={}", shard * rows))
                    .arg(format!("--rows={rows}"))
                    .arg(format!("--dim={dim}"))
                    .stdout(Stdio::piped())
                    .spawn()
                    .map_err(|e| format!("start shard {shard}: {e}"))?;
                Ok::<_, String>(Self {
                    child,
                    files,
                    addr: String::new(),
                })
            })
            .collect::<Result<_, _>>()?;
        children.into_iter().map(Self::ready).collect()
    }

    /// A shard says its address once it holds its rows.
    fn ready(mut self) -> Result<Self, String> {
        let stdout = self.child.stdout.take().expect("stdout is piped");
        let mut addr = String::new();
        let read = BufReader::new(stdout).read_line(&mut addr);
        self.addr = addr.trim().to_string();
        match read {
            Ok(1..) => Ok(self),
            Ok(0) => Err("a shard ended before it was ready".into()),
            Err(e) => Err(format!("a shard's address: {e}")),
        }
    }

    pub fn pid(&self) -> i32 {
        i32::try_from(self.child.id()).expect("a process id")
    }
}

impl Drop for ShardProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(files) = &self.files {
            let _ = std::fs::remove_dir_all(files);
        }
    }
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) as f64 / (1_u64 << 31) as f64
    }

    /// A word by a Zipf-like law: word `n` is about `1 / n` as frequent as
    /// the first.
    fn word(&mut self) -> u64 {
        (WORDS as f64).powf(self.roll()) as u64
    }
}

fn text(dice: &mut Dice) -> String {
    let words: Vec<String> = (0..WORDS_PER_TEXT)
        .map(|_| format!("word{}", dice.word()))
        .collect();
    words.join(" ")
}

/// Three words each: a frequent one, one of the middle, and any one.
pub fn query_texts(queries: usize) -> Vec<String> {
    let mut dice = Dice(0x7E27);
    (0..queries)
        .map(|_| {
            let frequent = 1 + (dice.roll() * 20.0) as u64;
            let middle = 50 + (dice.roll() * 500.0) as u64;
            format!("word{frequent} word{middle} word{}", dice.word())
        })
        .collect()
}

/// Build the shard, say its address, and serve until the process is ended.
pub async fn serve(args: &[String]) -> Result<(), String> {
    let backend = Backend::named(value(args, "backend")?)?;
    let (rows, dim) = (
        number(value(args, "rows")?, "rows")?,
        number(value(args, "dim")?, "dim")?,
    );
    let first: usize = value(args, "first")?
        .parse()
        .map_err(|e| format!("--first: {e}"))?;
    let vectors = unit_vectors(rows, dim, 0x57B3_0001 + first as u64);
    let shard: i64 = value(args, "shard")?
        .parse()
        .map_err(|e| format!("--shard: {e}"))?;
    let config = NodeConfig {
        integer_fields: vec![SHARD_COLUMN.into()],
        slot_offset: first as u64,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        index_path: value(args, "files")
            .ok()
            .map(|dir| PathBuf::from(dir).join("shard.tv")),
        ..stated_embedding(TEST_MODEL, dim)
    };
    let (addr, serving) = match backend {
        Backend::Hnsw => {
            let graph = HnswConfig::default().backend_config();
            let mut index = graph
                .and_then(|graph| VectorIndex::from_backend_config(dim, &graph))
                .map_err(|e| e.to_string())?;
            index.add(&vectors, dim).map_err(|e| e.to_string())?;
            drop(vectors);
            index.prepare().map_err(|e| e.to_string())?;
            start_node(index, config).await
        }
        Backend::FullScan => {
            // One calibration for the fleet, or its scores would not compare.
            let sample = unit_vectors(4_096, dim, 0x57B3_0003);
            let (shift, scale) = fit_calibration(dim, BITS, &sample);
            let started = start_node(seeded_index(dim, BITS, &shift, &scale), config).await;
            load(&started.0, vectors, (shard, first as u64), dim).await?;
            started
        }
    };
    println!("{addr}");
    serving
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
}

/// Send the shard its rows, each made or copied only as it is sent: shards
/// of a million rows side by side fill a small host as it is.
async fn load(
    addr: &str,
    vectors: Vec<f32>,
    (shard, first): (i64, u64),
    dim: usize,
) -> Result<(), String> {
    let mut client = NodeServiceClient::connect(addr.to_string())
        .await
        .map_err(|e| e.to_string())?;
    let mut dice = Dice(0x7E57_0001 + first);
    let documents = (0..vectors.len() / dim).map(move |_| AddDocumentsRequest {
        text: text(&mut dice),
        analysis: Some(body_spec()),
        integers: vec![IntegerValue {
            field: SHARD_COLUMN.into(),
            value: shard,
        }],
        ..Default::default()
    });
    let added = client.add_documents(tokio_stream::iter(documents)).await;
    added.map_err(|e| e.to_string())?;
    let batch = 4_096 * dim;
    let batches = (0..vectors.len()).step_by(batch).map(move |start| {
        let rows = &vectors[start..vectors.len().min(start + batch)];
        AddVectorsRequest::vectors_only(rows.to_vec(), dim as u32, TEST_MODEL)
    });
    let added = pipestream_search::harness::add_vectors(&client, tokio_stream::iter(batches)).await;
    added.map_err(|e| e.to_string())?;
    let flushed = client.flush(FlushRequest {}).await;
    flushed.map(drop).map_err(|e| e.to_string())
}
