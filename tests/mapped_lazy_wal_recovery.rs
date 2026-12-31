//! End-to-end regression coverage for lazy WAL manifest locking on mapped ingest.

use std::path::Path;
use std::sync::Arc;

use pipestream_search::analyzer::*;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::ingest_mapped_request::Payload;
use pipestream_search::pb::wal::wal_record::Op;
use pipestream_search::pb::*;
use pipestream_search::reshard::{self, SplitRequest};
use pipestream_search::vector::{embedded_turbovec_calibration, VectorIndex, EMBEDDED_TURBOVEC};
use pipestream_search::{
    harness::unit_vectors, hnsw::HNSW, link::NodeLink, mapping::derive_plan, wal,
};
use prost::Message as _;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet};

#[path = "common/dir.rs"]
mod dir;
use dir::tempdir;
#[cfg(unix)]
#[path = "common/file_modes.rs"]
mod file_modes;
#[cfg(unix)]
use file_modes::FileModesCount;

const DIM: usize = 8;

fn mapped_stream(vectors: &[f32], count: usize) -> Vec<IngestMappedRequest> {
    let fields = [
        ("id", 1, Type::Int64, Label::Optional),
        ("body", 2, Type::String, Label::Optional),
        ("embedding", 3, Type::Float, Label::Repeated),
    ]
    .map(|(n, num, t, l)| FieldDescriptorProto {
        name: Some(n.into()),
        number: Some(num),
        label: Some(l as i32),
        r#type: Some(t as i32),
        ..Default::default()
    });
    let msg_proto = DescriptorProto {
        name: Some("Article".into()),
        field: fields.into(),
        ..Default::default()
    };
    let file = FileDescriptorProto {
        name: Some("article.proto".into()),
        package: Some("lazy.v1".into()),
        message_type: vec![msg_proto],
        ..Default::default()
    };
    let fds = FileDescriptorSet { file: vec![file] }.encode_to_vec();
    let plan = derive_plan(&fds, "lazy.v1.Article").unwrap();
    let bind = MappedBind {
        vector_embedding: Some(pipestream_search::pb::VectorEmbedding::dot_product(
            "test-model",
            DIM as u32,
        )),
        descriptor_set: fds,
        message_type: "lazy.v1.Article".into(),
        expected_fingerprint: plan.fingerprint,
        body_path: "body".into(),
        field_analysis: vec![MappedFieldAnalysis {
            path: "body".into(),
            analysis: Some(body_spec()),
        }],
        ..Default::default()
    };
    let msg = |p| IngestMappedRequest { payload: Some(p) };
    std::iter::once(msg(Payload::Bind(bind)))
        .chain((0..count).map(|i| {
            let text = format!("lazy token{i} shared");
            let mut raw = vec![1 << 3, (i + 1) as u8, (2 << 3) | 2, text.len() as u8];
            raw.extend_from_slice(text.as_bytes());
            raw.extend([(3 << 3) | 2, (DIM * 4) as u8]);
            for &c in &vectors[i * DIM..(i + 1) * DIM] {
                raw.extend_from_slice(&c.to_le_bytes());
            }
            msg(Payload::Document(raw))
        }))
        .collect()
}

fn node_config(index_path: &Path, backend: &str) -> NodeConfig {
    NodeConfig {
        vector_field: "embedding".into(),
        index_path: Some(index_path.to_path_buf()),
        vector_backend: backend.into(),
        analysis_addr: Some("native".into()),
        integer_fields: vec!["id".into()],
        wal: true,
        wal_buckets: 4,
        ..Default::default()
    }
}

fn assert_locked_manifest_and_split(gen_dir: &Path, split_out: &Path, backend: &str) {
    let locked = wal::read_manifest(gen_dir).unwrap();
    assert_eq!(locked.dim, DIM as u32);
    let locked_cfg = locked.backend_config().expect("manifest must lock config");
    assert_eq!(locked_cfg.backend_kind, backend);
    VectorIndex::from_backend_config(DIM, &locked_cfg).expect("locked config builds index");
    if backend == EMBEDDED_TURBOVEC {
        let cal = embedded_turbovec_calibration(&locked_cfg).unwrap().unwrap();
        assert_eq!(cal.bits_per_dimension, 4);
        return;
    }
    let rt = tokio::runtime::Handle::current();
    let mut analyze = |docs: &[(&str, Option<&AnalysisSpec>, SessionLayers)]| {
        tokio::task::block_in_place(|| {
            rt.block_on(analyze_batch_streams("native", docs, 1))
                .map_err(|e| e.to_string())
        })
    };
    let gens = [gen_dir.to_path_buf()];
    let req = SplitRequest::new(&gens, 1, split_out);
    let split = reshard::split_logs_with(&req, &mut analyze).expect("WAL must replay cleanly");
    let c = &split.children[0];
    assert_eq!((c.num_vectors, c.num_documents), (4, 4));
}

async fn verify_lazy_case(root: &Path, backend: &str) {
    let shard = root.join("shard.tv");
    let cfg = node_config(&shard, backend);
    let open = |c| NodeLink::local(Arc::new(NodeServiceImpl::open(c, None).unwrap()));
    let mut link = open(cfg.clone());
    let gen_dir = reshard::resolve_gen(&wal::wal_dir(&shard)).unwrap();
    let initial = wal::read_manifest(&gen_dir).unwrap();
    assert!(initial.dim == 0 && initial.backend_config().is_err());
    let corpus = unit_vectors(4, DIM, 0x1840_C0DE);
    let batch = tokio_stream::iter(mapped_stream(&corpus, 4));
    let res = link.ingest_mapped(batch).await.unwrap().into_inner();
    assert_eq!(res.added, 4);
    assert_eq!(wal::read_manifest(&gen_dir).unwrap().dim, 8);
    link.flush(FlushRequest {}).await.unwrap();
    drop(link);
    assert_locked_manifest_and_split(&gen_dir, &root.join("split"), backend);
    let mut reopened = open(cfg);
    let req = ShardLegsRequest {
        vector_field: "embedding".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: corpus[0..DIM].to_vec(),
        terms: vec!["token2".into()],
        global_doc_count: 4,
        global_total_doc_length: 12,
        global_doc_frequencies: vec![1],
        analysis_fingerprint: analysis_fingerprint(Some(&body_spec())),
        k: 4,
        ..Default::default()
    };
    let legs = reopened.shard_legs(req).await.unwrap().into_inner();
    assert_eq!(legs.vector_hits.first().map(|h| h.doc_id), Some(0));
    assert_eq!(legs.bm25_hits.first().map(|h| h.doc_id), Some(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lazy_mapped_ingest_locks_wal_manifest_and_recovers_cleanly() {
    for (tag, backend) in [("seg_tv", EMBEDDED_TURBOVEC), ("seg_hnsw", HNSW)] {
        let dir = tempdir(tag);
        verify_lazy_case(&dir, backend).await;
        std::fs::remove_dir_all(&dir).ok();
    }
}

#[cfg(unix)]
fn chmod(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// How many documents and vectors the node has.
#[cfg(unix)]
async fn rows(link: &mut NodeLink) -> (u64, u64) {
    let health = link.health(HealthRequest {}).await.unwrap().into_inner();
    (health.document_slots, health.num_vectors)
}

/// The rows of the documents in the log.
#[cfg(unix)]
fn logged_rows(gen_dir: &Path) -> Vec<u64> {
    let records = wal::read_clocked_records(gen_dir, 0).unwrap();
    let mut rows: Vec<_> = records
        .into_iter()
        .filter_map(|record| match record.op {
            Some(Op::AddDocuments(add)) => Some(add.first_id),
            _ => None,
        })
        .collect();
    rows.sort_unstable();
    rows
}

/// A log that can't take the first rows of a shard refuses them, and the shard has nothing of
/// them. The same call sent again once the log can be written stores each row once.
#[cfg(unix)]
#[test]
fn mapped_ingest_is_refused_whole_until_the_wal_can_be_written() {
    let _modes = FileModesCount::begin();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let root = tempdir("refused_whole");
        let shard = root.join("shard.tv");
        let cfg = node_config(&shard, EMBEDDED_TURBOVEC);
        let open = || NodeLink::local(Arc::new(NodeServiceImpl::open(cfg.clone(), None).unwrap()));
        let mut link = open();
        let gen_dir = reshard::resolve_gen(&wal::wal_dir(&shard)).unwrap();
        let call = || tokio_stream::iter(mapped_stream(&unit_vectors(3, DIM, 9), 3));

        chmod(&gen_dir, 0o555);
        for _ in 0..2 {
            let refusal = link.ingest_mapped(call()).await.unwrap_err();
            assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
            let says = "Nothing of it is stored; send it again";
            assert!(refusal.message().contains(says), "{refusal}");
            assert_eq!(rows(&mut link).await, (0, 0));
        }
        assert!(logged_rows(&gen_dir).is_empty());

        chmod(&gen_dir, 0o755);
        let stored = link.ingest_mapped(call()).await.unwrap().into_inner();
        assert_eq!(stored.added, 3);
        assert_eq!(rows(&mut link).await, (3, 3));
        link.flush(FlushRequest {}).await.unwrap();
        drop(link);
        assert_eq!(rows(&mut open()).await, (3, 3));
        assert_eq!(logged_rows(&gen_dir), [0, 1, 2]);
    });
}
