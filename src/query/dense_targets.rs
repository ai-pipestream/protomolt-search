//! Every dense query in a request names the vector field it reads and the
//! embedding model its query vector came from. The coordinator checks that
//! the names are there before it pins read versions on any shard; each
//! shard then checks the model against the embedding its field keeps.

use tonic::Status;

use crate::pb::{search_query, selection_query, QueryRequest, SearchQuery, SelectionQuery};

/// The selection tree's dense leaves and the boosts' dense queries.
pub(crate) fn require_dense_targets(request: &QueryRequest) -> Result<(), Status> {
    if let Some(selection) = &request.selection {
        selection_targets(selection)?;
    }
    for boost in &request.boosts {
        if let Some(query) = &boost.query {
            search_target(query)?;
        }
    }
    Ok(())
}

fn selection_targets(selection: &SelectionQuery) -> Result<(), Status> {
    match &selection.node {
        Some(selection_query::Node::Search(search)) => search_target(search),
        Some(selection_query::Node::Composite(composite)) => {
            composite.clauses.iter().try_for_each(selection_targets)
        }
        Some(selection_query::Node::Boolean(boolean)) => boolean
            .must
            .iter()
            .chain(&boolean.should)
            .chain(&boolean.must_not)
            .try_for_each(selection_targets),
        Some(selection_query::Node::Filter(_)) | None => Ok(()),
    }
}

fn search_target(search: &SearchQuery) -> Result<(), Status> {
    let Some(search_query::Query::Dense(dense)) = &search.query else {
        return Ok(());
    };
    if dense.field.is_empty() {
        return Err(Status::invalid_argument(format!(
            "dense query {:?}: a vector read requires a field",
            search.id
        )));
    }
    if dense.embedding_model.is_empty() {
        return Err(Status::invalid_argument(format!(
            "dense query {:?}: a vector read requires an embedding_model",
            search.id
        )));
    }
    Ok(())
}
