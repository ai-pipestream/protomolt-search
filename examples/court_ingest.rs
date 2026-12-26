//! Court pipeline stage 3: ingest the chunked, embedded corpus into an
//! N-shard pipestream-search cluster on loopback — calibration fit +
//! BroadcastVectorBackend, AddDocuments (chunk texts WITH lineage, real
//! analysis sidecar for BM25) + AddVectors with aligned ids, Flush for
//! persistence — then run sample hybrid cascade queries.
//!
//! Shard assignment: contiguous blocks of the chunks-file order (chunk_id
//! ranges), preserving per-opinion locality within a shard where the
//! file order allows.
//!
//! Columns (`--cluster-meta=<tsv>`, lines of `cluster_id\tYYYY-MM-DD\tcourt`):
//! a chunk whose cluster is listed carries the facet `court`, the integer
//! `year`, and the timestamp `decided` (the filing date at midnight UTC),
//! so filters, partitioned compaction, and a placement tree have a key.
//! Nodes must then run with `--facet-fields=court --integer-fields=year,decided`.
//!
//! ```text
//! court_ingest --shards=4 --out-dir=/work/court-corpus/shards \
//!     --embedding-model=<model> --embedding-similarity=<similarity> \
//!     --embedding-normalize=<true|false>
//! ```
//!
//! The in-process nodes hold the embedding those three flags state (at the
//! embeddings file's width), and the sample queries name the model, which
//! each node checks. No flag has a default: the tool cannot know
//! which model produced the embeddings file. With `--nodes` the ingest
//! itself reads no vectors and needs none of them.
//!
//! `--skip-list=<path>` leaves out the chunks the re-embed left out, and must
//! be the list the embeddings file's record names. Row positions
//! (`--split-points`, shard bounds, resume) count the chunks kept. The run
//! ends by checking that the index's rows and the chunks left out add up to
//! the source.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Instant;

use pipestream_search::coordinator::{CascadeQuery, CoordinatorServiceImpl};
use pipestream_search::demo::court::{self, Chunk};
use pipestream_search::harness::{self, mock_analysis, start_sidecar};
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, AnalysisSpec, BroadcastVectorBackendRequest,
    DocLineage, DocumentField, FacetValue, FlushRequest, GetDocumentsRequest, HealthRequest,
    HybridSearchRequest, IntegerValue, OffsetSpan, TimestampValue,
};
use pipestream_search::security::ToolClient;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

#[path = "court_ingest/backend.rs"]
mod backend;
use backend::{check_held, check_reported, Backend};
#[path = "court_ingest/corpus.rs"]
mod corpus;
use corpus::{report_totals, skip_list_arg};
#[path = "court_ingest/local.rs"]
mod local;
#[path = "court_ingest/remote.rs"]
mod remote;

const SIDECAR_BIN: &str = "turbo-kserve";

fn arg(key: &str, default: &str) -> String {
    let prefix = format!("--{key}=");
    std::env::args()
        .find_map(|a| a.strip_prefix(&prefix).map(str::to_string))
        .unwrap_or_else(|| default.to_string())
}

fn analysis_spec() -> AnalysisSpec {
    pipestream_search::analyzer::body_spec()
}

/// The case_name field's analysis (docs/multi-field.md): names stay
/// UNSTEMMED (a party called "Fishing" must not match queries for
/// "fish"), tokens as identity, offsets kept for highlighting.
fn case_name_spec() -> AnalysisSpec {
    AnalysisSpec {
        tokenizer: 1,
        stemmer: 1,
        term_vector_mode: 1,
        term_vector_source: 1,
        char_filters: vec![],
    }
}

/// Optional cluster metadata for the case_name field: a TSV of
/// `<cluster_id>\t<case name>` (one line per cluster; the rebuild
/// runbook exports it from the CourtListener clusters table with one
/// `\copy`). Absent = body-only ingest, exactly as before.
fn load_case_names(path: &str) -> Result<std::collections::HashMap<u64, String>, String> {
    use std::io::BufRead;
    let file = std::fs::File::open(path).map_err(|e| format!("open {path}: {e}"))?;
    let mut map = std::collections::HashMap::new();
    for (i, line) in std::io::BufReader::new(file).lines().enumerate() {
        let line = line.map_err(|e| format!("{path}:{}: {e}", i + 1))?;
        if line.is_empty() {
            continue;
        }
        let Some((id, name)) = line.split_once('\t') else {
            return Err(format!("{path}:{}: expected <cluster_id>\\t<name>", i + 1));
        };
        let id: u64 = id
            .trim()
            .parse()
            .map_err(|e| format!("{path}:{}: cluster id: {e}", i + 1))?;
        let name = name.trim();
        if !name.is_empty() {
            map.insert(id, name.to_string());
        }
    }
    Ok(map)
}

/// One extra column over the SAME body text, under its own analysis:
/// the A/B unit.
///
/// Comparing two analysis chains normally costs two indexes and two
/// ingests, which at corpus scale is hours and hundreds of GB. Multi-field
/// BM25 already gives every field its own postings over one shared slot
/// space, so the same text indexed twice under different specs is two
/// columns of ONE index, and the comparison becomes a query-time choice of
/// which field to score. Both columns see byte-identical input and
/// identical ids, which is exactly the control a text-scrub or
/// re-chunk experiment cannot offer.
///
/// Cost is the honest catch: a body column is most of the postings, so
/// each one roughly adds the whole `.bm25` again. Slices, not corpora.
struct BodyColumn {
    field: String,
    spec: AnalysisSpec,
}

/// Parses `--body-columns=name:tokenizer:stemmer:source,...` (numeric
/// sidecar enum values, matching AnalysisSpec's passthrough), each an
/// extra copy of the body under that spec. The stored body itself is
/// always field 0 and is NOT named here.
fn parse_body_columns(spec: &str) -> Result<Vec<BodyColumn>, String> {
    let mut out = Vec::new();
    for entry in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let parts: Vec<&str> = entry.split(':').collect();
        if parts.len() != 4 {
            return Err(format!(
                "--body-columns entry {entry:?}: expected name:tokenizer:stemmer:source"
            ));
        }
        let num = |i: usize, what: &str| -> Result<i32, String> {
            parts[i]
                .parse()
                .map_err(|e| format!("--body-columns entry {entry:?}: {what}: {e}"))
        };
        let field = parts[0].to_string();
        if field == "body" {
            return Err("--body-columns cannot redefine \"body\": it is field 0, \
                        ingested under --analysis"
                .to_string());
        }
        out.push(BodyColumn {
            field,
            spec: AnalysisSpec {
                tokenizer: num(1, "tokenizer")?,
                stemmer: num(2, "stemmer")?,
                term_vector_mode: 1,
                term_vector_source: num(3, "source")?,
                char_filters: Vec::new(),
            },
        });
    }
    Ok(out)
}

/// The extra-field entries for one chunk: every A/B body column over the
/// chunk's own text, then a case_name DocumentField when the cluster map
/// knows the chunk's cluster.
/// One cluster's filing date and court from `--cluster-meta`.
#[derive(Clone, Debug)]
struct ClusterMeta {
    year: i64,
    /// The filing date at midnight UTC.
    decided: prost_types::Timestamp,
    court: String,
}

/// `cluster_id\tYYYY-MM-DD\tcourt` per line; an empty date or court
/// leaves that value absent for the cluster.
fn load_cluster_meta(path: &str) -> Result<HashMap<u64, ClusterMeta>, String> {
    use std::io::BufRead;
    let file = std::fs::File::open(path).map_err(|e| format!("open {path}: {e}"))?;
    let mut map = HashMap::new();
    for (i, line) in std::io::BufReader::new(file).lines().enumerate() {
        let line = line.map_err(|e| format!("{path}:{}: {e}", i + 1))?;
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split('\t');
        let id: u64 = parts
            .next()
            .unwrap_or("")
            .trim()
            .parse()
            .map_err(|e| format!("{path}:{}: cluster id: {e}", i + 1))?;
        let date = parts.next().unwrap_or("").trim();
        let court = parts.next().unwrap_or("").trim();
        if date.is_empty() || court.is_empty() {
            continue;
        }
        let (year, seconds) = parse_civil_date(date)
            .ok_or_else(|| format!("{path}:{}: date {date:?} is not YYYY-MM-DD", i + 1))?;
        map.insert(
            id,
            ClusterMeta {
                year,
                decided: prost_types::Timestamp { seconds, nanos: 0 },
                court: court.to_string(),
            },
        );
    }
    Ok(map)
}

/// `YYYY-MM-DD` to (year, seconds since the Unix epoch at midnight UTC),
/// by the proleptic Gregorian day count. No calendar crate: the input is
/// one fixed shape and the arithmetic is a dozen lines.
fn parse_civil_date(text: &str) -> Option<(i64, i64)> {
    let mut it = text.split('-');
    let y: i64 = it.next()?.parse().ok()?;
    let m: i64 = it.next()?.parse().ok()?;
    let d: i64 = it.next()?.parse().ok()?;
    if it.next().is_some() || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    // Howard Hinnant's days_from_civil.
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = if y2 >= 0 { y2 } else { y2 - 399 } / 400;
    let yoe = y2 - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some((y, days * 86_400))
}

/// The typed column values of one chunk from its cluster's metadata.
fn cluster_columns(
    meta: &Option<std::sync::Arc<HashMap<u64, ClusterMeta>>>,
    cluster_id: u64,
) -> (Vec<FacetValue>, Vec<IntegerValue>, Vec<TimestampValue>) {
    let Some(m) = meta.as_ref().and_then(|m| m.get(&cluster_id)) else {
        return (Vec::new(), Vec::new(), Vec::new());
    };
    (
        vec![FacetValue {
            field: "court".to_string(),
            value: m.court.clone(),
        }],
        vec![IntegerValue {
            field: "year".to_string(),
            value: m.year,
        }],
        vec![TimestampValue {
            field: "decided".to_string(),
            value: Some(m.decided),
        }],
    )
}

fn chunk_fields(
    case_names: &Option<std::sync::Arc<std::collections::HashMap<u64, String>>>,
    cluster_id: u64,
    body_columns: &[BodyColumn],
    text: &str,
) -> Vec<DocumentField> {
    let mut fields: Vec<DocumentField> = body_columns
        .iter()
        .map(|c| DocumentField {
            field: c.field.clone(),
            text: text.to_string(),
            analysis: Some(c.spec.clone()),
        })
        .collect();
    if let Some(name) = case_names.as_ref().and_then(|m| m.get(&cluster_id)) {
        fields.push(DocumentField {
            field: "case_name".to_string(),
            text: name.clone(),
            analysis: Some(case_name_spec()),
        });
    }
    fields
}

/// Sequential reader over an embeddings-file block starting at record
/// `start`, reached by a direct seek (records are fixed stride: 8-byte
/// opinion_id, 4-byte ordinal, dim little-endian f32s after the 12-byte
/// header).
struct EmbBlock {
    reader: std::io::BufReader<std::fs::File>,
    dim: usize,
}

impl EmbBlock {
    fn open(path: &str, start: u64, dim: usize) -> std::io::Result<Self> {
        use std::io::{Seek, SeekFrom};
        let mut file = std::fs::File::open(path)?;
        file.seek(SeekFrom::Start(12 + start * (12 + dim as u64 * 4)))?;
        Ok(Self {
            reader: std::io::BufReader::with_capacity(1 << 20, file),
            dim,
        })
    }

    /// The next record's key and vector together.
    fn next_record(&mut self) -> std::io::Result<((u64, u32), Vec<f32>)> {
        use std::io::Read;
        let mut fixed = [0u8; 12];
        self.reader.read_exact(&mut fixed)?;
        let key = (
            u64::from_le_bytes(fixed[..8].try_into().unwrap()),
            u32::from_le_bytes(fixed[8..12].try_into().unwrap()),
        );
        let mut buf = vec![0u8; self.dim * 4];
        self.reader.read_exact(&mut buf)?;
        Ok((
            key,
            buf.as_chunks::<4>()
                .0
                .iter()
                .map(|c| f32::from_le_bytes(*c))
                .collect(),
        ))
    }

    /// The next record's vector.
    fn next_vector(&mut self) -> std::io::Result<Vec<f32>> {
        use std::io::Read;
        let mut fixed = [0u8; 12];
        self.reader.read_exact(&mut fixed)?;
        let mut buf = vec![0u8; self.dim * 4];
        self.reader.read_exact(&mut buf)?;
        Ok(buf
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| f32::from_le_bytes(*c))
            .collect())
    }
}

/// A fitted TQ+ seed calibration, shared between the drivers of one
/// rebuild (`--calibration=<path>`). Fitting streams the whole
/// embeddings file, so N parallel drivers would otherwise read it N
/// times to arrive at the same numbers.
#[derive(serde::Serialize, serde::Deserialize)]
struct CalibrationFile {
    dim: usize,
    bit_width: usize,
    shift: Vec<f32>,
    scale: Vec<f32>,
}

/// Load `path` when it exists, else fit from the embeddings file's
/// stride sample and write it (temp file + rename, so a concurrent
/// reader never sees a partial fit).
fn load_or_fit_calibration(
    path: &str,
    embeddings_path: &str,
    dim: usize,
) -> Result<(Vec<f32>, Vec<f32>), Box<dyn std::error::Error>> {
    if !path.is_empty() && std::path::Path::new(path).exists() {
        let text = std::fs::read_to_string(path)?;
        let file: CalibrationFile = serde_json::from_str(&text)?;
        if file.dim != dim {
            return Err(format!("{path}: calibration dim {} != corpus dim {dim}", file.dim).into());
        }
        eprintln!("calibration loaded from {path}");
        return Ok((file.shift, file.scale));
    }
    let (_, reader) = court::EmbeddingReader::open(std::path::Path::new(embeddings_path))?;
    let mut sample: Vec<f32> = Vec::new();
    for (i, record) in reader.enumerate() {
        let record = record?;
        if i % 300 == 0 {
            sample.extend_from_slice(&record.vector);
        }
    }
    let (shift, scale) = harness::fit_calibration(dim, 4, &sample);
    eprintln!(
        "calibration fitted on {} sample vectors",
        sample.len() / dim
    );
    if !path.is_empty() {
        let text = serde_json::to_string(&CalibrationFile {
            dim,
            bit_width: 4,
            shift: shift.clone(),
            scale: scale.clone(),
        })?;
        let tmp = format!("{path}.tmp{}", std::process::id());
        std::fs::write(&tmp, text)?;
        std::fs::rename(&tmp, path)?;
        eprintln!("calibration written to {path}");
    }
    Ok((shift, scale))
}

/// The optional extra columns a document carries, from their flags.
#[derive(Clone)]
struct Columns {
    /// Optional cluster_id -> case name map (--case-names=<tsv>): chunks
    /// whose cluster is known carry a "case_name" DocumentField, the
    /// second real scoreable field (docs/multi-field.md). Nodes must run
    /// with --bm25-fields=body,case_name.
    case_names: Option<std::sync::Arc<std::collections::HashMap<u64, String>>>,
    cluster_meta: Option<std::sync::Arc<HashMap<u64, ClusterMeta>>>,
    /// Extra A/B columns over the same body text (--body-columns). Nodes
    /// must carry these names in --bm25-fields, in this order, after body.
    body_columns: std::sync::Arc<Vec<BodyColumn>>,
}

impl Columns {
    fn from_args() -> Result<Self, Box<dyn std::error::Error>> {
        let case_names = match arg("case-names", "").as_str() {
            "" => None,
            path => Some(std::sync::Arc::new(load_case_names(path)?)),
        };
        let cluster_meta = match arg("cluster-meta", "").as_str() {
            "" => None,
            path => Some(std::sync::Arc::new(load_cluster_meta(path)?)),
        };
        let body_columns = std::sync::Arc::new(parse_body_columns(&arg("body-columns", ""))?);
        Ok(Self {
            case_names,
            cluster_meta,
            body_columns,
        })
    }
}

/// One chunk's document: its text with lineage, the extra body columns
/// and case name, and its cluster's typed columns.
fn document(chunk: Chunk, spec: &AnalysisSpec, columns: &Columns) -> AddDocumentsRequest {
    // The extra columns index the same bytes, so build them before the
    // body text moves into the request.
    let fields = chunk_fields(
        &columns.case_names,
        chunk.cluster_id,
        &columns.body_columns,
        &chunk.text,
    );
    let (facets, integers, timestamps) = cluster_columns(&columns.cluster_meta, chunk.cluster_id);
    AddDocumentsRequest {
        unsigned_integers: Vec::new(),
        map_integers: Vec::new(),
        map_unsigned_integers: Vec::new(),
        derived_fingerprint: String::new(),
        nlp_materialization: String::new(),
        original_source: None,
        source_chunk_ordinal: None,
        identity: None,
        collection: String::new(),
        cased_field: String::new(),
        sentence_fields: Vec::new(),
        materialize: None,
        map_numerics: Vec::new(),
        map_facets: Vec::new(),
        numerics: Vec::new(),
        facets,
        text: chunk.text,
        analysis: Some(spec.clone()),
        lineage: Some(DocLineage {
            parent_id: chunk.opinion_id,
            group_id: chunk.cluster_id,
            span_start: chunk.span_start,
            span_end: chunk.span_end,
        }),
        fields,
        integers,
        timestamps,
        geo_points: Vec::new(),
        quality: None,
        geography: None,
        phrases: Vec::new(),
        phrase_fingerprint: 0,
        phrase_field: String::new(),
        position_fields: Vec::new(),
        bigram_fields: Vec::new(),
    }
}

/// A running in-process node's task.
type NodeHandle = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// Set up `backend` on every node of `coordinator`, then check that each of
/// `addrs` reports it. With `--resume`, a resumed shard's generation already
/// carries its backend and refuses a second setup by name; that refusal is
/// the expected answer, and the check then proves the kept setup is this
/// run's.
async fn configure_backends(
    coordinator: &CoordinatorServiceImpl,
    security: &ToolClient,
    addrs: &[String],
    backend: &Backend,
    dim: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let resume = std::env::args().any(|a| a == "--resume");
    if resume {
        check_held(security, addrs, backend).await?;
    }
    let results = coordinator
        .fanout_vector_backend(&BroadcastVectorBackendRequest {
            collection: String::new(),
            dim: dim as u32,
            config: Some(backend.config()?),
        })
        .await;
    for r in &results {
        if !r.ok && resume && r.error.contains("locked for the generation") {
            eprintln!("vector backend already configured on {} (resuming)", r.node);
            continue;
        }
        if !r.ok {
            return Err(format!("vector backend rejected by {}: {}", r.node, r.error).into());
        }
    }
    check_reported(security, addrs, backend).await
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The fleet's security flags (docs/security.md): --tls-ca and the
    // client identity the node listeners demand. Installed process-wide
    // so the in-process coordinator's channels carry the same identity.
    let security = ToolClient::from_env_args()?;
    security.install();
    let nodes_arg = arg("nodes", "");
    if !nodes_arg.is_empty() {
        return remote::run(nodes_arg, security).await;
    }
    local::run(security).await
}
