//! Document mode under a document view, through the public Query route:
//! a caller whose grant hides some chunks gets exactly the documents and
//! chunks a corpus without those chunks would give, scores included, and
//! a document whose every chunk is hidden never appears.

use pipestream_search::{
    analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND},
    authorization::PolicyAuthority,
    collections::CollectionSet,
    coordinator::CoordinatorServiceImpl,
    link::NodeLink,
    node::{NodeConfig, NodeServiceImpl},
    pb::{search_service_server::SearchService, *},
    security::{PrincipalConfig, Principals},
};
use std::sync::Arc;
use tonic::Request;

const SELF_PARENT: u64 = 1 << 63;

fn view(value: &str) -> DocumentVisibility {
    DocumentVisibility {
        filter: Some(FilterExpr {
            expr: Some(filter_expr::Expr::Facet(FacetPredicate {
                column: "audience".into(),
                values: vec![value.into()],
            })),
        }),
    }
}

fn service(coordinator: CoordinatorServiceImpl) -> CollectionSet {
    let policy = AccessPolicy {
        format_version: 3,
        revision: 1,
        resources: vec![CollectionResource {
            workspace: "work".into(),
            collection: "".into(),
        }],
        grants: ["public", "owner"]
            .into_iter()
            .map(|name| CollectionGrant {
                field_permissions: None,
                principal: name.into(),
                workspace: "work".into(),
                collection: "".into(),
                actions: vec![AccessAction::Search as i32],
                document_visibility: (name == "public").then(|| view("public")),
            })
            .collect(),
    };
    let authority = Arc::new(PolicyAuthority::new(policy).unwrap());
    let principals = Principals::from_configs(&["public", "owner"].map(|name| PrincipalConfig {
        name: name.into(),
        token: format!("{name}-token-0123456789012345"),
        ..Default::default()
    }))
    .unwrap()
    .with_authorizer(authority);
    CollectionSet::single(coordinator).with_principals(Arc::new(principals))
}

/// One chunk: its text, audience and parent (`None` parents itself).
type Chunk = (&'static str, &'static str, Option<u64>);

/// Each node's chunks in ingest order. Hidden chunks come last on each
/// node, so the visible rows keep their ids in a corpus without them.
const NODES: [&[Chunk]; 2] = [
    &[
        ("alpha one", "public", Some(1)),
        ("beta alpha alpha", "public", Some(2)),
        ("alpha alone", "public", None),
        ("gamma words", "public", Some(1)),
        ("alpha secret", "private", Some(1)),
        ("alpha secret secret", "private", Some(3)),
    ],
    &[
        ("alpha two", "public", Some(1)),
        ("delta", "public", Some(2)),
        ("alpha hidden", "private", Some(3)),
    ],
];

fn chunk(position: usize, (text, audience, parent): Chunk) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: text.into(),
        analysis: Some(body_spec()),
        facets: vec![FacetValue {
            field: "audience".into(),
            value: audience.into(),
        }],
        lineage: parent.map(|parent_id| DocLineage {
            parent_id,
            group_id: 0,
            span_start: position as u32 * 10,
            span_end: position as u32 * 10 + 9,
        }),
        ..Default::default()
    }
}

/// A two-node coordinator; `with_hidden` false leaves the private chunks out.
async fn cluster(with_hidden: bool) -> CoordinatorServiceImpl {
    let mut nodes = Vec::new();
    for (offset, chunks) in [0, 100].into_iter().zip(NODES) {
        let node = Arc::new(NodeServiceImpl::new(
            None,
            NodeConfig {
                slot_offset: offset,
                analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
                facet_fields: vec!["audience".into()],
                ..Default::default()
            },
        ));
        let rows: Vec<AddDocumentsRequest> = chunks
            .iter()
            .enumerate()
            .filter(|(_, c)| with_hidden || c.1 == "public")
            .map(|(position, c)| chunk(position, *c))
            .collect();
        NodeLink::local(node.clone())
            .add_documents(tokio_stream::iter(rows))
            .await
            .unwrap();
        nodes.push(node);
    }
    CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default())
}

fn document_query(order: DocumentChunkOrder) -> QueryRequest {
    QueryRequest {
        k: 10,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "t".into(),
                query: Some(search_query::Query::Lexical(LexicalQuery {
                    text: "alpha".into(),
                    analysis: Some(body_spec()),
                    ..Default::default()
                })),
            })),
        }),
        collapse: Some(CollapseSpec {
            column: "parent_id".into(),
            map_key: None,
            inner_hits: 0,
        }),
        document: Some(DocumentMode {
            max_chunks_per_document: 8,
            chunk_order: order as i32,
        }),
        ..Default::default()
    }
}

async fn run(
    service: &impl SearchService,
    caller: Option<&str>,
    req: QueryRequest,
) -> QueryResponse {
    let mut request = Request::new(req);
    if let Some(name) = caller {
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {name}-token-0123456789012345")
                .parse()
                .unwrap(),
        );
    }
    SearchService::query(service, request)
        .await
        .unwrap_or_else(|status| panic!("{caller:?}: {status:?}"))
        .into_inner()
}

/// Each group's key, then each chunk's id, score bits and pool flag.
type Documents = Vec<(u64, Vec<(u64, u32, bool)>)>;

fn documents(response: &QueryResponse) -> Documents {
    response
        .groups
        .iter()
        .map(|group| {
            let key = match group.key.as_ref().and_then(|k| k.value.as_ref()) {
                Some(sort_value::Value::UnsignedInteger(key)) => *key,
                other => panic!("not a parent key: {other:?}"),
            };
            assert!(group.complete);
            assert_eq!(group.document_chunks as usize, group.hits.len());
            let chunks = group
                .hits
                .iter()
                .map(|h| (h.doc_id, h.score.to_bits(), h.in_pool))
                .collect();
            (key, chunks)
        })
        .collect()
}

fn keys_and_rows(documents: &Documents) -> Vec<(u64, Vec<u64>)> {
    documents
        .iter()
        .map(|(key, chunks)| (*key, chunks.iter().map(|c| c.0).collect()))
        .collect()
}

#[tokio::test]
async fn a_view_hides_chunks_and_whole_documents_like_a_corpus_without_them() {
    let full = service(cluster(true).await);
    let reference = cluster(false).await;
    for order in [DocumentChunkOrder::Position, DocumentChunkOrder::Score] {
        let viewed = documents(&run(&full, Some("public"), document_query(order)).await);
        let expected = documents(&run(&reference, None, document_query(order)).await);
        assert_eq!(
            viewed, expected,
            "{order:?}: the view reads the visible corpus"
        );
        let owner = documents(&run(&full, Some("owner"), document_query(order)).await);
        let mut seen = keys_and_rows(&owner);
        let mut public = keys_and_rows(&viewed);
        for rows in seen.iter_mut().chain(public.iter_mut()) {
            rows.1.sort_unstable();
        }
        seen.sort_unstable();
        public.sort_unstable();
        // Document 1 spans both nodes; its private chunk (row 4) only the
        // owner sees, and document 3 is private on both nodes.
        assert_eq!(
            public,
            vec![
                (1, vec![0, 3, 100]),
                (2, vec![1, 101]),
                (SELF_PARENT | 2, vec![2]),
            ],
            "{order:?}"
        );
        assert_eq!(
            seen,
            vec![
                (1, vec![0, 3, 4, 100]),
                (2, vec![1, 101]),
                (3, vec![5, 102]),
                (SELF_PARENT | 2, vec![2]),
            ],
            "{order:?}"
        );
    }
}
