//! A shard seals rows that leave a text field unused, and then takes a row
//! that uses it. The field's analysis is new to the shard, not another one,
//! and from then on it is the only one the field takes.

use std::path::Path;

use pipestream_search::analyzer::{
    analysis_fingerprint, body_spec, cased_body_spec, NATIVE_ANALYSIS_BACKEND,
};
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, serve_node, test_embedding, unit_vectors,
};
use pipestream_search::live_docs::LiveDocs;
use pipestream_search::node::{segments_root, NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, AnalysisSpec, Bm25FieldLeg, Bm25QueryRequest,
    CompactShardRequest, DocumentField, FlushRequest, HealthRequest, HealthResponse, IntegerValue,
};
use pipestream_search::placement::{PlacementNodeConfig, PlacementTreeConfig};
use pipestream_search::postings::StoredBinding;
use pipestream_search::reshard::{
    compact_segments_partitioned, resolve_gen, split_placement_tree_logs, Analyzer, ChildImage,
    PartitionSpec, SegmentCompactionOptions, TreeRowSource, TreeSplitOptions,
};
use pipestream_search::segments::{OpenedSegmentSet, SegmentCatalog};
use tonic::transport::Channel;
use tonic::{Code, Status};

#[path = "common/scratch.rs"]
mod scratch;
use scratch::{scratch_path, ScratchPath};

#[path = "late_text_field/documents_alone.rs"]
mod documents_alone;
#[path = "late_text_field/mixed_rows.rs"]
mod mixed_rows;
#[path = "late_text_field/unnamed_analyzer.rs"]
mod unnamed_analyzer;
#[path = "late_text_field/vectors_first.rs"]
mod vectors_first;

const DIM: usize = 8;

type Client = NodeServiceClient<Channel>;

fn directory(test: &str) -> ScratchPath {
    let path = scratch_path(&format!("late-field-{test}-{}", std::process::id()));
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn config(directory: &Path, fields: &[&str], wal: bool) -> NodeConfig {
    NodeConfig {
        index_path: Some(directory.join("shard")),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        bm25_fields: fields.iter().map(|field| field.to_string()).collect(),
        integer_fields: vec!["year".into(), "leaf".into()],
        vector_field: "embedding".into(),
        vector_embedding: test_embedding(DIM),
        wal,
        ..Default::default()
    }
}

/// The shard of `config`, opened and served: its address and a client.
async fn serve_config(config: NodeConfig) -> (String, Client) {
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr, _server) = serve_node(node).await;
    let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    (addr, client)
}

/// The shard in `directory`, opened and served, with the text fields `fields`.
async fn serve(directory: &Path, fields: &[&str], wal: bool) -> Client {
    serve_config(config(directory, fields, wal)).await.1
}

async fn calibrate(shard: &mut Client) {
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 7));
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    shard.configure_vector_backend(backend).await.unwrap();
}

/// A document of `year`, with a title if it is `title`, analyzed under `analysis`.
fn document(year: i64, title: Option<(&str, AnalysisSpec)>) -> AddDocumentsRequest {
    let title = title.map(|(text, analysis)| DocumentField {
        field: "title".into(),
        text: text.into(),
        analysis: Some(analysis),
    });
    AddDocumentsRequest {
        text: "a document".into(),
        analysis: Some(body_spec()),
        fields: title.into_iter().collect(),
        integers: vec![IntegerValue {
            field: "year".into(),
            value: year,
        }],
        ..Default::default()
    }
}

async fn add_document(shard: &mut Client, document: AddDocumentsRequest) -> Result<(), Status> {
    let documents = tokio_stream::iter([document]);
    shard.add_documents(documents).await.map(|_| ())
}

async fn add_vector(shard: &mut Client) {
    let vector = AddVectorsRequest::vectors_only(unit_vectors(1, DIM, 11), DIM as u32);
    let vectors = tokio_stream::iter([vector]);
    shard.add_vectors(vectors).await.unwrap();
}

async fn flush(shard: &mut Client) {
    let flushed = shard.flush(FlushRequest {}).await;
    flushed.expect("the shard seals its rows");
}

async fn health(shard: &mut Client) -> HealthResponse {
    let health = shard.health(HealthRequest {}).await;
    health.unwrap().into_inner()
}

/// The rows and the vectors the shard holds.
async fn rows(shard: &mut Client) -> (u64, u64) {
    let health = health(shard).await;
    (health.document_slots, health.num_vectors)
}

/// The documents with `term` in `field`, for a query analyzed under `analysis`.
async fn hits(
    shard: &mut Client,
    field: &str,
    term: &str,
    analysis: &AnalysisSpec,
) -> Result<Vec<u64>, Status> {
    let leg = Bm25FieldLeg {
        field: field.into(),
        terms: vec![term.into()],
        global_total_doc_length: 10,
        global_doc_frequencies: vec![1],
        weight: 1.0,
        analysis_fingerprint: analysis_fingerprint(Some(analysis)),
        ..Default::default()
    };
    let query = Bm25QueryRequest {
        k: 10,
        global_doc_count: 2,
        fields: vec![leg],
        ..Default::default()
    };
    let answer = shard.bm25_query(query).await?.into_inner();
    Ok(answer.hits.iter().map(|hit| hit.doc_id).collect())
}

#[tokio::test]
async fn a_shard_that_sealed_only_vectors_takes_its_first_document() {
    let directory = directory("body");
    let mut shard = serve(&directory, &["body"], true).await;
    calibrate(&mut shard).await;
    add_vector(&mut shard).await;
    flush(&mut shard).await;

    add_document(&mut shard, document(2000, None))
        .await
        .unwrap();
    add_vector(&mut shard).await;
    flush(&mut shard).await;
    let mut reopened = serve(&directory, &["body"], true).await;
    assert_eq!(rows(&mut reopened).await, (2, 2));
    let found = hits(&mut reopened, "body", "document", &body_spec()).await;
    assert_eq!(found.unwrap(), [1]);
}

/// A shard with a document without a title in its segment and one with a
/// title behind it.
async fn shard_with_a_late_title(directory: &Path, wal: bool) -> Client {
    let mut shard = serve(directory, &["body", "title"], wal).await;
    calibrate(&mut shard).await;
    for title in [None, Some(("late", body_spec()))] {
        flush(&mut shard).await;
        let year = if title.is_some() { 2010 } else { 1990 };
        add_document(&mut shard, document(year, title))
            .await
            .unwrap();
        add_vector(&mut shard).await;
    }
    shard
}

/// Before the title is sealed, once it is, and after a restart.
#[tokio::test]
async fn a_late_title_has_one_analyzer_from_its_first_document_on() {
    let directory = directory("title");
    let mut shard = shard_with_a_late_title(&directory, true).await;
    for when in ["in the tail", "sealed", "reopened"] {
        let found = hits(&mut shard, "title", "late", &body_spec()).await;
        assert_eq!(found.unwrap(), [1], "{when}");
        let query = hits(&mut shard, "title", "late", &cased_body_spec()).await;
        let query = query.expect_err(when);
        let other = document(2020, Some(("Other", cased_body_spec())));
        let write = add_document(&mut shard, other).await.expect_err(when);
        for refused in [query, write] {
            assert_eq!(refused.code(), Code::FailedPrecondition, "{when}");
            assert!(refused.message().contains("fingerprint"), "{refused}");
        }
        assert_eq!(rows(&mut shard).await, (2, 2), "{when}");
        flush(&mut shard).await;
        if when == "sealed" {
            shard = serve(&directory, &["body", "title"], true).await;
        }
    }
}

#[tokio::test]
async fn a_shard_with_a_late_title_compacts() {
    let directory = directory("compacted");
    let mut shard = shard_with_a_late_title(&directory, true).await;
    flush(&mut shard).await;
    let request = CompactShardRequest::default();
    shard.compact_shard(request).await.unwrap();
    assert_eq!(rows(&mut shard).await, (2, 2));
    let found = hits(&mut shard, "title", "late", &body_spec()).await;
    assert_eq!(found.unwrap().len(), 1, "a compaction may move the row");
}

/// The rows of `images`, once every one is known to hold the title's analyzer:
/// also the one that got no title takes no other analyzer later.
fn rows_that_know_the_title(images: &[ChildImage]) -> Vec<u64> {
    let known = analysis_fingerprint(Some(&body_spec()));
    images
        .iter()
        .map(|image| {
            let set = OpenedSegmentSet::open(segments_root(&image.vector_path)).unwrap();
            assert_eq!(set.bm25(0).analysis_fingerprint(1), known);
            image.num_documents
        })
        .collect()
}

#[tokio::test]
async fn the_segments_of_a_shard_with_a_late_title_split() {
    let directory = directory("split");
    let mut shard = shard_with_a_late_title(&directory, true).await;
    flush(&mut shard).await;
    let leaf = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.into(),
        cel: cel.map(str::to_string),
        shards: 1,
        ..Default::default()
    };
    let tree = PlacementTreeConfig {
        column: "leaf".into(),
        level_bits: 4,
        nodes: vec![leaf("recent", Some("year >= 2000")), leaf("old", None)],
    };
    let log = pipestream_search::wal::wal_dir(&directory.join("shard"));
    let options = TreeSplitOptions {
        source: TreeRowSource::Segments,
        ..Default::default()
    };
    let analyze: &mut Analyzer = &mut |_| Err("the segments hold the analyzed text".into());
    let split = split_placement_tree_logs(
        &[resolve_gen(&log).unwrap()],
        &tree,
        &directory.join("children"),
        &[0, 100],
        None,
        options,
        analyze,
    );
    let children = split.unwrap().images.children;
    assert_eq!(rows_that_know_the_title(&children), [1, 1]);
}

#[tokio::test]
async fn the_segments_of_a_shard_with_a_late_title_compact() {
    let directory = directory("partitioned");
    let root = segments_root(&directory.join("shard"));
    let binding = StoredBinding {
        plan_fingerprint: "plan".into(),
        body_path: "body".into(),
        ..Default::default()
    };
    let catalog = SegmentCatalog::open(&root).unwrap();
    catalog.publish_binding(&binding).unwrap();
    let mut shard = shard_with_a_late_title(&directory, false).await;
    flush(&mut shard).await;
    let partition = PartitionSpec {
        column: "year",
        bound: 1,
    };
    let built = compact_segments_partitioned(
        &OpenedSegmentSet::open(&root).unwrap(),
        &LiveDocs::default(),
        0,
        &directory.join("compacted"),
        partition,
        &SegmentCompactionOptions::default(),
    );
    let images = built.unwrap().images;
    let known = analysis_fingerprint(Some(&body_spec()));
    let rows: Vec<u64> = images.iter().map(|image| image.num_documents).collect();
    assert_eq!(rows, [1, 1]);
    for image in &images {
        let path = image.bm25_path.as_ref().expect("an image holds its store");
        let store = pipestream_search::postings::Bm25Reader::open(path).unwrap();
        assert_eq!(store.analysis_fingerprint(1), known);
    }
}
