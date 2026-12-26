//! The last read of a query: an answer goes out only while its shards still
//! hold what they were read at, whoever asks and however the query ended.

use super::candidate_fetch_tests::{public_color_access, two_audience_shards};
use super::*;
use crate::pb::*;

fn alpha() -> QueryRequest {
    let lexical = LexicalQuery {
        text: "alpha".into(),
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    };
    QueryRequest {
        k: 4,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "lexical".into(),
                query: Some(search_query::Query::Lexical(lexical)),
            })),
        }),
        ..Default::default()
    }
}

/// Add a public row to the first shard.
async fn write(node: &Arc<crate::node::NodeServiceImpl>) {
    let row = AddDocumentsRequest {
        text: "alpha".into(),
        analysis: Some(crate::analyzer::body_spec()),
        facets: vec![FacetValue {
            field: "audience".into(),
            value: "public".into(),
        }],
        ..Default::default()
    };
    crate::link::NodeLink::local(node.clone())
        .add_documents(tokio_stream::iter([row]))
        .await
        .unwrap();
}

#[tokio::test]
async fn an_answer_whose_data_moved_is_refused_whoever_may_see_the_keys() {
    for discloses in [false, true] {
        for fails in [false, true] {
            let nodes = two_audience_shards().await;
            let owner = CoordinatorServiceImpl::with_local_nodes(nodes.clone()).with_bm25(
                Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
                Default::default(),
            );
            let mut access = public_color_access();
            let fields = access.field_permissions.as_mut().unwrap();
            fields.disclose_document_identity = discloses;
            let reader = owner.for_access(Some(&access), "query").unwrap();
            let (pinned, reads) = reader.pin_for_plan(false).await.unwrap();
            let answer = crate::query::execute(&pinned, alpha(), pinned.query_moment())
                .await
                .unwrap();
            assert_eq!(answer.hits.len(), 2, "one public row on each shard");
            let result = || match fails {
                true => Err(Status::resource_exhausted("the query's own error")),
                false => Ok(answer.clone()),
            };
            let case = format!("discloses {discloses}, fails {fails}");

            let unmoved = pinned.certify_reads(result(), &reads).await;
            match unmoved {
                Ok(certified) => assert!(!fails && certified.hits.len() == 2, "{case}"),
                Err(error) => {
                    assert!(fails, "{case}: {error}");
                    assert_eq!(error.message(), "the query's own error");
                }
            }

            write(&nodes[0]).await;
            let error = pinned
                .certify_reads(result(), &reads)
                .await
                .expect_err("rows of data that changed during the query went out");
            assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{case}");
            assert!(
                error
                    .message()
                    .starts_with("query data changed during execution"),
                "{case}: {error}"
            );
        }
    }
}
