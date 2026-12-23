//! Grant and field isolation for `SearchService.Suggest` and `SearchService.TermSuggest`
//! when `SharedSurfaceLexicon` and `QuerySpellchecker` are configured on a coordinator.

use std::sync::Arc;

use pipestream_search::analyzer::{body_spec, TURBO_ANALYSIS_BACKEND};
use pipestream_search::authorization::PolicyAuthority;
use pipestream_search::cel::compile_filter;
use pipestream_search::collections::CollectionSet;
use pipestream_search::coordinator::{CoordinatorServiceImpl, MAX_SUGGEST_LIMIT};
use pipestream_search::harness::start_relay_over;
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AccessAction, AccessPolicy, AddDocumentsRequest, CollectionGrant, CollectionResource,
    DocumentField, DocumentVisibility, FacetValue, FieldAction, FieldGrant, FieldPermissions,
    SuggestRequest, SuggestResponse, TermSuggestMode, TermSuggestRequest, TermSuggestResponse,
};
use pipestream_search::security::{PrincipalConfig, Principals};
use pipestream_search::turbo_bridge::query_plan::SharedSurfaceLexicon;
use tonic::{Code, Request, Status};
use turbo_client::{QuerySpellchecker, SpellcheckConfig, SurfaceLexiconBuilder};

const READER_TOKEN: &str = "reader-token-0123456789012345";

fn wrap_request<T>(body: T, authed: bool) -> Request<T> {
    let mut req = Request::new(body);
    if authed {
        let bearer = format!("Bearer {READER_TOKEN}").parse().unwrap();
        req.metadata_mut().insert("authorization", bearer);
    }
    req
}

async fn call_suggest<S: SearchService>(
    svc: &S,
    authed: bool,
    field: &str,
    prefix: &str,
) -> Result<SuggestResponse, Status> {
    let body = SuggestRequest {
        field: field.into(),
        prefix: prefix.into(),
        limit: MAX_SUGGEST_LIMIT as u32,
        analysis: Some(body_spec()),
        ..Default::default()
    };
    SearchService::suggest(svc, wrap_request(body, authed))
        .await
        .map(tonic::Response::into_inner)
}

async fn assert_empty_suggest<S: SearchService>(svc: &S, authed: bool, field: &str, prefix: &str) {
    let resp = call_suggest(svc, authed, field, prefix).await.unwrap();
    assert!(
        resp.suggestions.is_empty(),
        "field {field:?} prefix {prefix:?} leaked {resp:?}"
    );
    assert_eq!(resp.dictionary_terms_with_prefix, 0);
}

async fn call_term_suggest<S: SearchService>(
    svc: &S,
    authed: bool,
    field: &str,
    text: &str,
    mode: TermSuggestMode,
) -> Result<TermSuggestResponse, Status> {
    let body = TermSuggestRequest {
        field: field.into(),
        text: text.into(),
        mode: mode as i32,
        max_edits: 2,
        limit: 5,
        prefix_length: 1,
        analysis: Some(body_spec()),
        ..Default::default()
    };
    SearchService::term_suggest(svc, wrap_request(body, authed))
        .await
        .map(tonic::Response::into_inner)
}

fn build_lexicon(entries: &[(&str, &str, u64)]) -> Arc<SharedSurfaceLexicon> {
    let mut builder = SurfaceLexiconBuilder::new();
    for &(surface, stem, count) in entries {
        builder.observe(surface, stem, count);
    }
    Arc::new(SharedSurfaceLexicon::from_bytes(&builder.build_bytes().unwrap()).unwrap())
}

async fn build_two_shard_nodes(
    bm25_fields: &[&str],
    facet_fields: &[&str],
    shards: [Vec<AddDocumentsRequest>; 2],
) -> Vec<Arc<NodeServiceImpl>> {
    let mut nodes = Vec::with_capacity(2);
    for (idx, reqs) in shards.into_iter().enumerate() {
        let config = NodeConfig {
            slot_offset: (idx * 10) as u64,
            analysis_addr: Some(TURBO_ANALYSIS_BACKEND.into()),
            bm25_fields: bm25_fields.iter().map(|s| (*s).into()).collect(),
            facet_fields: facet_fields.iter().map(|s| (*s).into()).collect(),
            ..Default::default()
        };
        let node = Arc::new(NodeServiceImpl::new(None, config));
        NodeLink::local(Arc::clone(&node))
            .add_documents(tokio_stream::iter(reqs))
            .await
            .unwrap();
        nodes.push(node);
    }
    nodes
}

fn doc_field(field: &str, text: &str) -> DocumentField {
    DocumentField {
        field: field.into(),
        text: text.into(),
        analysis: Some(body_spec()),
    }
}

fn scoped_doc(audience: &str, public_text: &str, secret_text: &str) -> AddDocumentsRequest {
    AddDocumentsRequest {
        text: public_text.into(),
        analysis: Some(body_spec()),
        fields: vec![
            doc_field("public", public_text),
            doc_field("secret", secret_text),
        ],
        facets: vec![FacetValue {
            field: "audience".into(),
            value: audience.into(),
        }],
        ..Default::default()
    }
}

async fn scoped_cluster() -> CoordinatorServiceImpl {
    let shards = [
        vec![
            scoped_doc(
                "public",
                "International trade treaty",
                "Classified cryptogram protocol",
            ),
            scoped_doc(
                "private",
                "International supreme court embargo",
                "Classified cryptogram cipher",
            ),
        ],
        vec![
            scoped_doc(
                "public",
                "Maritime customs tariff",
                "Confidential cipher ledger",
            ),
            scoped_doc(
                "private",
                "Internationally negotiated quarantine",
                "Supreme court secret docket",
            ),
        ],
    ];
    let nodes = build_two_shard_nodes(&["body", "public", "secret"], &["audience"], shards).await;
    let lexicon = build_lexicon(&[
        ("international", "intern", 3),
        ("internationally", "internation", 2),
        ("quarantine", "quarantin", 2),
        ("embargo", "embargo", 2),
        ("classified", "classifi", 2),
        ("confidential", "confidenti", 2),
    ]);
    let spell_corpus = [
        "International trade treaty",
        "Maritime customs tariff",
        "International supreme court precedent",
        "Supreme court precedent governs embargo appeals",
        "Internationally negotiated quarantine embargo",
        "Classified cryptogram protocol",
        "Classified cryptogram cipher ledger",
        "Confidential cipher ledger",
    ];
    let spellchecker = Arc::new(QuerySpellchecker::from_documents(
        &spell_corpus,
        SpellcheckConfig::default(),
    ));
    CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
        .with_surface_lexicon(lexicon)
        .with_spellchecker(spellchecker)
}

fn collection_reader(
    coordinator: CoordinatorServiceImpl,
    field_permissions: Option<FieldPermissions>,
    restrict_documents: bool,
) -> CollectionSet {
    let document_visibility = restrict_documents.then(|| DocumentVisibility {
        filter: compile_filter("audience == 'public'").unwrap(),
    });
    let policy = AccessPolicy {
        format_version: 3,
        revision: 1,
        resources: vec![CollectionResource {
            workspace: "work".into(),
            collection: String::new(),
        }],
        grants: vec![CollectionGrant {
            principal: "reader".into(),
            workspace: "work".into(),
            collection: String::new(),
            actions: vec![AccessAction::Search as i32],
            field_permissions,
            document_visibility,
        }],
    };
    let authority = Arc::new(PolicyAuthority::new(policy).unwrap());
    let principals = Principals::from_configs(&[PrincipalConfig {
        name: "reader".into(),
        token: READER_TOKEN.into(),
        ..Default::default()
    }])
    .unwrap()
    .with_authorizer(authority);
    CollectionSet::single(coordinator).with_principals(Arc::new(principals))
}

fn public_only_permissions() -> FieldPermissions {
    FieldPermissions {
        grants: vec![FieldGrant {
            field: "public".into(),
            actions: vec![FieldAction::Use as i32, FieldAction::Disclose as i32],
        }],
        disclose_document_identity: false,
    }
}

fn candidate_terms(resp: &TermSuggestResponse) -> Vec<&str> {
    resp.terms
        .iter()
        .flat_map(|t| t.candidates.iter().map(|c| c.term.as_str()))
        .collect()
}

fn suggestion_pairs(resp: &SuggestResponse) -> Vec<(&str, u64, u32)> {
    resp.suggestions
        .iter()
        .map(|s| (s.term.as_str(), s.df, s.shards))
        .collect()
}

#[tokio::test]
async fn document_visibility_grant_never_leaks_hidden_lexicon_or_spellchecker_terms() {
    let owner = scoped_cluster().await;
    let owner_sug = call_suggest(&owner, false, "public", "quar").await.unwrap();
    assert_eq!(suggestion_pairs(&owner_sug), [("quarantine", 1, 1)]);
    let owner_spell = call_term_suggest(
        &owner,
        false,
        "public",
        "supreme cort",
        TermSuggestMode::Missing,
    )
    .await
    .unwrap();
    assert!(candidate_terms(&owner_spell).contains(&"court"));

    let reader = collection_reader(owner, None, true);
    for prefix in [
        "quar",
        "Quarantin",
        "emb",
        "Internationa",
        "class",
        "confid",
    ] {
        assert_empty_suggest(&reader, true, "public", prefix).await;
    }

    let visible_inter = call_suggest(&reader, true, "public", "inter")
        .await
        .unwrap();
    assert_eq!(suggestion_pairs(&visible_inter), [("intern", 1, 1)]);

    for mode in [TermSuggestMode::Missing, TermSuggestMode::Always] {
        let spell = call_term_suggest(&reader, true, "public", "supreme cort", mode)
            .await
            .unwrap();
        let cands = candidate_terms(&spell);
        assert!(!cands.contains(&"court") && !cands.contains(&"suprem"));
    }
}

#[tokio::test]
async fn field_permissions_grant_never_leaks_secret_field_lexicon_or_spellchecker_terms() {
    let owner = scoped_cluster().await;
    let owner_spell = call_term_suggest(
        &owner,
        false,
        "public",
        "classified criptogram",
        TermSuggestMode::Missing,
    )
    .await
    .unwrap();
    assert!(candidate_terms(&owner_spell).contains(&"cryptogram"));

    for restrict_docs in [false, true] {
        let reader = collection_reader(
            owner.clone(),
            Some(public_only_permissions()),
            restrict_docs,
        );
        assert_eq!(
            call_suggest(&reader, true, "secret", "class")
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
        let secret_err = call_term_suggest(
            &reader,
            true,
            "secret",
            "classified criptogram",
            TermSuggestMode::Missing,
        )
        .await
        .unwrap_err();
        assert_eq!(secret_err.code(), Code::PermissionDenied);

        for prefix in ["class", "Classified", "confid", "Confidentia"] {
            assert_empty_suggest(&reader, true, "public", prefix).await;
        }

        for mode in [TermSuggestMode::Missing, TermSuggestMode::Always] {
            let spell = call_term_suggest(&reader, true, "public", "classified criptogram", mode)
                .await
                .unwrap();
            let cands = candidate_terms(&spell);
            assert!(!cands.contains(&"cryptogram") && !cands.contains(&"classifi"));
        }
    }
}

async fn multi_field_leaf_nodes() -> (Vec<Arc<NodeServiceImpl>>, Arc<SharedSurfaceLexicon>) {
    let make_doc = |title: &str, body: &str| AddDocumentsRequest {
        text: body.into(),
        analysis: Some(body_spec()),
        fields: vec![doc_field("title", title)],
        ..Default::default()
    };
    let shards = [
        vec![
            make_doc(
                "International overview",
                "International arbitration treaties govern trade",
            ),
            make_doc(
                "Tariff digest",
                "Supreme court precedent governs arbitration",
            ),
        ],
        vec![
            make_doc(
                "Maritime summary",
                "International supreme court arbitration jurisdiction",
            ),
            make_doc(
                "Customs bulletin",
                "Internationally recognized appellate maritime review",
            ),
        ],
    ];
    let nodes = build_two_shard_nodes(&["body", "title"], &[], shards).await;
    let lexicon = build_lexicon(&[
        ("international", "intern", 5),
        ("internationally", "internation", 4),
        ("arbitration", "arbitr", 5),
        ("court", "court", 5),
    ]);
    (nodes, lexicon)
}

#[tokio::test]
async fn unrestricted_multi_field_suggest_bounds_surface_lexicon_to_requested_field_df() {
    let (nodes, lexicon) = multi_field_leaf_nodes().await;
    let coord = CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
        .with_surface_lexicon(lexicon);

    for prefix in [
        "ar",
        "arbitr",
        "Arbitratio",
        "cou",
        "court",
        "Internationall",
    ] {
        assert_empty_suggest(&coord, false, "title", prefix).await;
    }

    for prefix in ["inter", "Internationa"] {
        let title_sug = call_suggest(&coord, false, "title", prefix).await.unwrap();
        assert_eq!(suggestion_pairs(&title_sug), [("international", 1, 1)]);
    }

    let body_inter = call_suggest(&coord, false, "body", "Internationa")
        .await
        .unwrap();
    assert_eq!(
        suggestion_pairs(&body_inter),
        [("international", 2, 2), ("internationally", 1, 1)]
    );
    let body_arb = call_suggest(&coord, false, "body", "Arbitratio")
        .await
        .unwrap();
    assert_eq!(suggestion_pairs(&body_arb), [("arbitration", 3, 2)]);
}

#[tokio::test]
async fn relay_topology_preserves_per_field_surface_lexicon_scoping_and_df_bounds() {
    let (nodes, lexicon) = multi_field_leaf_nodes().await;
    let (relay_addr, _relay, relay_handle) =
        start_relay_over(CoordinatorServiceImpl::with_local_nodes(nodes)).await;
    let root = CoordinatorServiceImpl::new(vec![relay_addr])
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
        .with_surface_lexicon(lexicon);

    assert_empty_suggest(&root, false, "title", "Arbitratio").await;
    let title_inter = call_suggest(&root, false, "title", "Internationa")
        .await
        .unwrap();
    assert_eq!(suggestion_pairs(&title_inter), [("international", 1, 1)]);

    let body_inter = call_suggest(&root, false, "body", "Internationa")
        .await
        .unwrap();
    assert_eq!(
        suggestion_pairs(&body_inter),
        [("international", 2, 1), ("internationally", 1, 1)]
    );
    relay_handle.abort();
}
