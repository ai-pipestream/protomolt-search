//! A mapped stream while its shard becomes a copy. It brings the mapping of the
//! shard with its first message, and each row after it asks again.

use prost::Message as _;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet};

use super::older_streams::{assert_refused_by_a_copy, REASON};
use super::*;
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::pb::ingest_mapped_request::Payload;
use crate::pb::{
    ApplyWalBindingRequest, HealthRequest, IngestMappedRequest, MappedBind, MappedFieldAnalysis,
};
use crate::replication::REPLICA_WRITE_METADATA;

const MESSAGE: &str = "mapped_stream.Article";

/// A message with an id, a text and a vector.
fn article() -> Vec<u8> {
    let field = |name: &str, number, of: Type, label: Label| FieldDescriptorProto {
        name: Some(name.to_string()),
        number: Some(number),
        label: Some(label as i32),
        r#type: Some(of as i32),
        ..Default::default()
    };
    let message = DescriptorProto {
        name: Some("Article".to_string()),
        field: vec![
            field("id", 1, Type::Int64, Label::Optional),
            field("body", 2, Type::String, Label::Optional),
            field("vector", 3, Type::Float, Label::Repeated),
        ],
        ..Default::default()
    };
    let file = FileDescriptorProto {
        name: Some("article.proto".to_string()),
        package: Some("mapped_stream".to_string()),
        message_type: vec![message],
        ..Default::default()
    };
    FileDescriptorSet { file: vec![file] }.encode_to_vec()
}

/// The mapping and one row.
pub(super) fn mapped_row() -> [IngestMappedRequest; 2] {
    let descriptor_set = article();
    let plan = crate::mapping::derive_plan(&descriptor_set, MESSAGE).unwrap();
    let bind = MappedBind {
        descriptor_set,
        message_type: MESSAGE.to_string(),
        expected_fingerprint: plan.fingerprint,
        body_path: "body".to_string(),
        field_analysis: vec![MappedFieldAnalysis {
            path: "body".to_string(),
            analysis: Some(body_spec()),
        }],
        vector_embedding: test_embedding(DIM),
        ..Default::default()
    };
    let text = b"text";
    let mut row = vec![1 << 3, 1, 2 << 3 | 2, text.len() as u8];
    row.extend_from_slice(text);
    row.extend([3 << 3 | 2, (DIM * 4) as u8]);
    let vector = unit_vectors(1, DIM, 7);
    row.extend(vector.iter().flat_map(|part| part.to_le_bytes()));
    [Payload::Bind(bind), Payload::Document(row)].map(|payload| IngestMappedRequest {
        payload: Some(payload),
    })
}

/// Close the shard for clients while a write waits for it that comes after
/// `earlier` other ones.
fn close_after(earlier: usize, index_path: PathBuf) {
    install_at(Point::ShardAwaited, index_path.clone(), move |node| {
        match earlier {
            0 => node.fence_clients(REASON.to_string()),
            more => close_after(more - 1, index_path),
        }
        Ok(())
    });
}

/// Another mapping, as the catch-up brings that of the primary.
fn mapping_of_the_primary() -> Request<ApplyWalBindingRequest> {
    let mut mapping = Request::new(ApplyWalBindingRequest {
        plan_fingerprint: "plan".to_string(),
        body_path: "body".to_string(),
        ..Default::default()
    });
    let mark = MetadataValue::from_static("1");
    mapping.metadata_mut().insert(REPLICA_WRITE_METADATA, mark);
    mapping
}

/// A shard keeps its first mapping for good. With one that its primary does
/// not have, a copy could never follow it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mapped_stream_brings_a_copy_neither_a_mapping_nor_a_row() {
    for (waiting, earlier, copy_is_unmapped) in [
        ("nothing", None, false),
        ("the mapping", Some(0), true),
        ("the row", Some(1), false),
    ] {
        let dir = directory(&format!("mapped-{}", waiting.replace(' ', "-")));
        let index_path = dir.join("source");
        let config = NodeConfig {
            integer_fields: vec!["id".to_string()],
            ..shard_config(Some(index_path.clone()))
        };
        let node = NodeServiceImpl::open(config, None).unwrap();
        let (addr, _server) = serve_node(node.clone()).await;
        let mut client = NodeServiceClient::connect(addr).await.unwrap();
        if let Some(earlier) = earlier {
            close_after(earlier, index_path);
        }
        let stream = tokio_stream::iter(mapped_row());
        let answer = client.ingest_mapped(stream).await.map(|_| ());
        match earlier {
            None => answer.unwrap(),
            Some(_) => assert_refused_by_a_copy(answer, waiting),
        }
        node.fence_clients(REASON.to_string());
        let rows = client.health(HealthRequest {}).await.unwrap().into_inner();
        let expected = u64::from(earlier.is_none());
        assert_eq!(rows.document_slots, expected, "{waiting}");
        let mapped = client.apply_wal_binding(mapping_of_the_primary()).await;
        assert_eq!(mapped.is_ok(), copy_is_unmapped, "{waiting}: {mapped:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
