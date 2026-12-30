//! The words a request lists from the dictionaries, wherever its text stands.

use crate::pb::{
    search_query, selection_query, AnalysisSpec, LexicalQuery, QueryRequest, SearchQuery,
    SelectionQuery, TermPrefix,
};

/// The prefixes of the request's text queries, each with the field and the
/// analysis it is expanded under. A boost takes the analysis of the selection's
/// text when it carries none.
pub(crate) fn prefixes_of(
    request: &QueryRequest,
) -> Vec<(&str, Option<&AnalysisSpec>, &[TermPrefix])> {
    let mut texts = Vec::new();
    if let Some(selection) = &request.selection {
        texts_of(selection, &mut texts);
    }
    let selected = texts.iter().find_map(|text| text.analysis.as_ref());
    let boosts = request
        .boosts
        .iter()
        .filter_map(|boost| boost.query.as_ref());
    texts.extend(boosts.filter_map(text_of));
    texts
        .into_iter()
        .filter(|text| !text.prefixes.is_empty())
        .map(|text| {
            let spec = text.analysis.as_ref().or(selected);
            ("body", spec, &text.prefixes[..])
        })
        .collect()
}

fn texts_of<'a>(selection: &'a SelectionQuery, texts: &mut Vec<&'a LexicalQuery>) {
    let clauses: Vec<_> = match &selection.node {
        Some(selection_query::Node::Search(search)) => {
            texts.extend(text_of(search));
            return;
        }
        Some(selection_query::Node::Composite(composite)) => composite.clauses.iter().collect(),
        Some(selection_query::Node::Boolean(boolean)) => boolean
            .must
            .iter()
            .chain(&boolean.should)
            .chain(&boolean.must_not)
            .collect(),
        Some(selection_query::Node::Filter(_)) | None => return,
    };
    clauses
        .into_iter()
        .for_each(|clause| texts_of(clause, texts));
}

fn text_of(search: &SearchQuery) -> Option<&LexicalQuery> {
    match &search.query {
        Some(search_query::Query::Lexical(text)) => Some(text),
        _ => None,
    }
}
