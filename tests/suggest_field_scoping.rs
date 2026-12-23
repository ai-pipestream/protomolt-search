//! Per-field lexicon and spellchecker isolation, live `TermSuggest` field stats,
//! uninflated prefix counts, input bounds, and visibility-scoped dictionary scans.

use std::sync::Arc;

use pipestream_search::analyzer::{body_spec, TURBO_ANALYSIS_BACKEND};
use pipestream_search::authorization::PolicyAuthority;
use pipestream_search::cel::compile_filter;
use pipestream_search::collections::CollectionSet;
use pipestream_search::coordinator::{CoordinatorServiceImpl, MAX_SUGGEST_LIMIT};
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AccessAction, AccessPolicy, AddDocumentsRequest, Bm25SearchRequest, CollectionGrant,
    CollectionResource, DocumentField, DocumentVisibility, FacetValue, SuggestRequest,
    SuggestResponse, TermPrefix, TermSuggestMode, TermSuggestRequest, TermSuggestResponse,
};
use pipestream_search::security::{PrincipalConfig, Principals};
use pipestream_search::turbo_bridge::query_plan::SharedSurfaceLexicon;
use tonic::{Code, Request, Status};
use turbo_client::{QuerySpellchecker, SpellcheckConfig, SurfaceLexiconBuilder};

const READER_TOKEN: &str = "field-reader-token-0123456789abcdef";

fn build_lexicon(entries: &[(&str, &str, u64)]) -> Arc<SharedSurfaceLexicon> {
    let mut builder = SurfaceLexiconBuilder::new();
    for &(surface, stem, count) in entries {
        builder.observe(surface, stem, count);
    }
    Arc::new(SharedSurfaceLexicon::from_bytes(&builder.build_bytes().unwrap()).unwrap())
}

fn build_spellchecker(docs: &[&str]) -> Arc<QuerySpellchecker> {
    Arc::new(QuerySpellchecker::from_documents(
        docs,
        SpellcheckConfig::default(),
    ))
}

fn doc(title: &str, body: &str, notes: &str, audience: &str) -> AddDocumentsRequest {
    let mk = |field: &str, text: &str| DocumentField {
        field: field.into(),
        text: text.into(),
        analysis: Some(body_spec()),
    };
    AddDocumentsRequest {
        text: body.into(),
        analysis: Some(body_spec()),
        fields: vec![mk("title", title), mk("notes", notes)],
        facets: vec![FacetValue {
            field: "audience".into(),
            value: audience.into(),
        }],
        ..Default::default()
    }
}

async fn build_cluster(shards: [Vec<AddDocumentsRequest>; 2]) -> Vec<Arc<NodeServiceImpl>> {
    let mut nodes = Vec::with_capacity(2);
    for (idx, reqs) in shards.into_iter().enumerate() {
        let config = NodeConfig {
            slot_offset: (idx * 10) as u64,
            analysis_addr: Some(TURBO_ANALYSIS_BACKEND.into()),
            bm25_fields: vec!["body".into(), "title".into(), "notes".into()],
            facet_fields: vec!["audience".into()],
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

fn base_coord(nodes: Vec<Arc<NodeServiceImpl>>) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::with_local_nodes(nodes)
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
}

fn wrap_authed<T>(body: T, authed: bool) -> Request<T> {
    let mut req = Request::new(body);
    if authed {
        let header = format!("Bearer {READER_TOKEN}").parse().unwrap();
        req.metadata_mut().insert("authorization", header);
    }
    req
}

async fn suggest_on<S: SearchService>(
    svc: &S,
    authed: bool,
    field: &str,
    prefix: &str,
) -> SuggestResponse {
    let req = SuggestRequest {
        field: field.into(),
        prefix: prefix.into(),
        limit: MAX_SUGGEST_LIMIT as u32,
        analysis: Some(body_spec()),
        ..Default::default()
    };
    SearchService::suggest(svc, wrap_authed(req, authed))
        .await
        .unwrap()
        .into_inner()
}

async fn term_suggest_on<S: SearchService>(
    svc: &S,
    authed: bool,
    field: &str,
    text: &str,
    mode: TermSuggestMode,
) -> Result<TermSuggestResponse, Status> {
    let req = TermSuggestRequest {
        field: field.into(),
        text: text.into(),
        mode: mode as i32,
        max_edits: 2,
        limit: 5,
        prefix_length: 1,
        analysis: Some(body_spec()),
        ..Default::default()
    };
    SearchService::term_suggest(svc, wrap_authed(req, authed))
        .await
        .map(tonic::Response::into_inner)
}

fn pairs(resp: &SuggestResponse) -> Vec<(&str, u64, u32)> {
    resp.suggestions
        .iter()
        .map(|s| (s.term.as_str(), s.df, s.shards))
        .collect()
}

fn has_cand(resp: &TermSuggestResponse, slot: usize, term: &str) -> bool {
    resp.terms[slot].candidates.iter().any(|c| c.term == term)
}

fn public_reader(coordinator: CoordinatorServiceImpl) -> CollectionSet {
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
            field_permissions: None,
            document_visibility: Some(DocumentVisibility {
                filter: compile_filter("audience == 'public'").unwrap(),
            }),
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

async fn spellcheck_fixture() -> CoordinatorServiceImpl {
    let shards = [
        vec![
            doc(
                "Supreme court",
                "Supreme court opinion",
                "Supreme",
                "public",
            ),
            doc("Tariff", "Classified diplomacy", "Brief", "public"),
        ],
        vec![
            doc("Customs", "Supreme court appeal", "Ledger", "private"),
            doc(
                "Harbor",
                "Supreme court review. Classical diplomacy",
                "Memo",
                "public",
            ),
        ],
    ];
    let body_spell = build_spellchecker(&[
        "Supreme court opinion",
        "Supreme court appeal",
        "Supreme court review",
        "Classical diplomacy",
        "Classical diplomacy",
        "Classical diplomacy",
        "Classified cryptogram",
        "Classified cryptogram",
    ]);
    let title_spell = build_spellchecker(&["Supreme court", "Supreme court"]);
    base_coord(build_cluster(shards).await)
        .with_spellchecker(Arc::clone(&body_spell))
        .with_field_spellchecker("title", title_spell)
        .with_field_spellchecker("body", body_spell)
}

#[tokio::test]
async fn per_field_surface_lexicons_isolate_colliding_stems_and_preserve_fallback() {
    // `"international"`, `"internment"`, and `"internal"` all Porter-stem to `"intern"`.
    let shards = [
        vec![doc("International summit", "Internment", "Log", "public")],
        vec![doc(
            "International treaty",
            "Ledger",
            "Internal memo",
            "private",
        )],
    ];
    let nodes = build_cluster(shards).await;
    let title_lex = build_lexicon(&[("international", "intern", 2)]);
    let body_lex = build_lexicon(&[("internment", "intern", 1)]);
    let coord = base_coord(nodes.clone())
        .with_field_surface_lexicon("title", Arc::clone(&title_lex))
        .with_field_surface_lexicon("body", body_lex);

    let title_hit = suggest_on(&coord, false, "title", "Interna").await;
    assert_eq!(pairs(&title_hit), [("international", 2, 2)]);
    assert_eq!(title_hit.dictionary_terms_with_prefix, 0);
    assert!(pairs(&suggest_on(&coord, false, "title", "Internm").await).is_empty());

    let body_hit = suggest_on(&coord, false, "body", "Internm").await;
    assert_eq!(pairs(&body_hit), [("internment", 1, 1)]);
    assert_eq!(body_hit.dictionary_terms_with_prefix, 0);
    assert!(pairs(&suggest_on(&coord, false, "body", "Interna").await).is_empty());

    assert_eq!(
        pairs(&suggest_on(&coord, false, "notes", "Inter").await),
        [("intern", 1, 1)]
    );
    assert!(pairs(&suggest_on(&coord, false, "notes", "Interna").await).is_empty());

    let fb = base_coord(nodes)
        .with_surface_lexicon(build_lexicon(&[("internal", "intern", 1)]))
        .with_field_surface_lexicon("title", title_lex);
    assert_eq!(
        pairs(&suggest_on(&fb, false, "notes", "Interna").await),
        [("internal", 1, 1)]
    );
    assert_eq!(
        pairs(&suggest_on(&fb, false, "title", "Interna").await),
        [("international", 2, 2)]
    );
    let restricted = public_reader(fb);
    assert!(pairs(&suggest_on(&restricted, true, "title", "Interna").await).is_empty());
}

#[tokio::test]
async fn per_field_spellcheckers_report_live_field_stats_and_drop_zero_df_candidates() {
    let coord = spellcheck_fixture().await;
    let miss = TermSuggestMode::Missing;

    // `"kort"` scans `"k*"` only, forcing batched `TermStats` lookup for `"court"` per field.
    let body_kort = term_suggest_on(&coord, false, "body", "supreme kort", miss)
        .await
        .unwrap();
    let bc = &body_kort.terms[1].candidates[0];
    assert_eq!((bc.term.as_str(), bc.df, bc.shards), ("court", 3, 2));

    let title_kort = term_suggest_on(&coord, false, "title", "supreme kort", miss)
        .await
        .unwrap();
    let tc = &title_kort.terms[1].candidates[0];
    assert_eq!((tc.term.as_str(), tc.df, tc.shards), ("court", 1, 1));

    let notes_kort = term_suggest_on(&coord, false, "notes", "supreme kort", miss)
        .await
        .unwrap();
    assert!(!has_cand(&notes_kort, 1, "court"));

    let body_crypto = term_suggest_on(&coord, false, "body", "classified criptogram", miss)
        .await
        .unwrap();
    assert!(!has_cand(&body_crypto, 1, "cryptogram"));

    let restricted = public_reader(coord);
    let scoped_kort = term_suggest_on(&restricted, true, "body", "supreme kort", miss)
        .await
        .unwrap();
    assert!(!has_cand(&scoped_kort, 1, "court"));
}

#[tokio::test]
async fn stemmed_spellcheck_honors_missing_and_always_modes_without_ghost_rows() {
    let coord = spellcheck_fixture().await;
    let text = "classified diplomacy";

    let miss = term_suggest_on(&coord, false, "body", text, TermSuggestMode::Missing)
        .await
        .unwrap();
    let miss_terms: Vec<&str> = miss.terms.iter().map(|t| t.term.as_str()).collect();
    assert_eq!(miss_terms, ["classifi", "diplomaci"]);
    assert!(miss.terms[0].candidates.is_empty());

    let alw = term_suggest_on(&coord, false, "body", text, TermSuggestMode::Always)
        .await
        .unwrap();
    let alw_terms: Vec<&str> = alw.terms.iter().map(|t| t.term.as_str()).collect();
    assert_eq!(alw_terms, ["classifi", "diplomaci"]);
    let cand = &alw.terms[0].candidates[0];
    assert_eq!(
        (cand.term.as_str(), cand.df, cand.shards),
        ("classic", 1, 1)
    );
}

#[tokio::test]
async fn dictionary_terms_with_prefix_is_not_inflated_by_extra_stem_completions() {
    let shards = [
        vec![doc("Overview", "International treaty", "Note", "public")],
        vec![doc(
            "Digest",
            "International interstate compact",
            "Note",
            "public",
        )],
    ];
    let lexicon = build_lexicon(&[
        ("international", "intern", 2),
        ("internationally", "intern", 1),
    ]);
    let coord = base_coord(build_cluster(shards).await).with_field_surface_lexicon("body", lexicon);

    let non_prefix = suggest_on(&coord, false, "body", "Internationa").await;
    assert_eq!(
        pairs(&non_prefix),
        [("international", 2, 2), ("internationally", 1, 2)]
    );
    assert_eq!(non_prefix.dictionary_terms_with_prefix, 0);

    let with_prefix = suggest_on(&coord, false, "body", "Inter").await;
    assert_eq!(with_prefix.suggestions.len(), 3);
    assert_eq!(with_prefix.dictionary_terms_with_prefix, 2);
}

#[tokio::test]
async fn term_suggest_enforces_text_byte_and_distinct_term_limits() {
    let shards = [
        vec![doc("Title", "Supreme court", "Note", "public")],
        vec![doc("Title", "Maritime appeal", "Note", "public")],
    ];
    let coord = base_coord(build_cluster(shards).await);
    let miss = TermSuggestMode::Missing;

    let max_bytes = CoordinatorServiceImpl::MAX_TERM_SUGGEST_TEXT_BYTES;
    let exact = "a".repeat(max_bytes);
    assert_eq!(
        term_suggest_on(&coord, false, "body", &exact, miss)
            .await
            .unwrap()
            .terms
            .len(),
        1
    );
    let over = "a".repeat(max_bytes + 1);
    assert_eq!(
        term_suggest_on(&coord, false, "body", &over, miss)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    let max_terms = CoordinatorServiceImpl::MAX_TERM_SUGGEST_TERMS;
    let words = |n: usize| -> String {
        (0..n)
            .map(|i| {
                format!(
                    "tok{}{}x",
                    (b'a' + (i / 26) as u8) as char,
                    (b'a' + (i % 26) as u8) as char
                )
            })
            .collect::<Vec<_>>()
            .join(" ")
    };
    let at_cap = term_suggest_on(&coord, false, "body", &words(max_terms), miss)
        .await
        .unwrap();
    assert_eq!(at_cap.terms.len(), max_terms);
    let err = term_suggest_on(&coord, false, "body", &words(max_terms + 1), miss)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn visibility_scoped_dictionary_scans_filter_suggest_and_prefix_expansion() {
    let shards = [
        vec![
            doc("Public", "Courthouse chronicle", "Note", "public"),
            doc("Secret", "Courtroom conspiracy", "Note", "private"),
        ],
        vec![doc("Secret", "Courtesan cipher", "Note", "private")],
    ];
    let spell = build_spellchecker(&["Secret courtesan", "Secret courtroom"]);
    let reader = public_reader(
        base_coord(build_cluster(shards).await).with_field_spellchecker("body", spell),
    );

    let bm25_req = Bm25SearchRequest {
        k: 10,
        analysis: Some(body_spec()),
        prefixes: vec![TermPrefix {
            prefix: "c".into(),
            max_expansions: 16,
        }],
        ..Default::default()
    };
    let (sug, term_sug, bm25) = tokio::try_join!(
        async { Ok::<_, Status>(suggest_on(&reader, true, "body", "c").await) },
        term_suggest_on(
            &reader,
            true,
            "body",
            "secret courthou",
            TermSuggestMode::Missing
        ),
        SearchService::bm25_search(&reader, wrap_authed(bm25_req, true)),
    )
    .unwrap();

    assert_eq!(pairs(&sug), [("chronicl", 1, 1), ("courthous", 1, 1)]);
    assert_eq!(sug.dictionary_terms_with_prefix, 2);
    let cands: Vec<&str> = term_sug.terms[1]
        .candidates
        .iter()
        .map(|c| c.term.as_str())
        .collect();
    assert_eq!(cands, ["courthous"]);
    let bm25 = bm25.into_inner();
    assert_eq!(bm25.prefix_expansions[0].terms, ["chronicl", "courthous"]);
    assert_eq!(bm25.hits.len(), 1);
}

/// A correction only the title field's own spellchecker knows: it appears
/// for `field: "title"` while that checker is installed, and not when the
/// corpus-wide default answers for title. The typo's first letter differs,
/// so the dictionary edit scan (prefix length 1) cannot propose it.
#[tokio::test]
async fn a_fields_own_spellchecker_answers_instead_of_the_default() {
    let nodes = build_cluster([
        vec![doc(
            "Customs tariff",
            "Supreme court opinion",
            "Brief",
            "public",
        )],
        vec![doc("Harbor", "Supreme court review", "Memo", "public")],
    ])
    .await;
    let default_spell = build_spellchecker(&["Supreme court opinion", "Supreme court review"]);
    let title_spell = build_spellchecker(&["Customs tariff", "Customs tariff"]);
    let miss = TermSuggestMode::Missing;
    let own = base_coord(nodes.clone())
        .with_spellchecker(Arc::clone(&default_spell))
        .with_field_spellchecker("title", title_spell);
    let title = term_suggest_on(&own, false, "title", "kustoms tariff", miss)
        .await
        .unwrap();
    let cand = &title.terms[0].candidates[0];
    assert_eq!((cand.term.as_str(), cand.df, cand.shards), ("custom", 1, 1));

    let default_only = base_coord(nodes).with_spellchecker(default_spell);
    let fallback = term_suggest_on(&default_only, false, "title", "kustoms tariff", miss)
        .await
        .unwrap();
    assert!(
        !has_cand(&fallback, 0, "custom"),
        "{:?}",
        fallback.terms[0].candidates
    );
}

/// Missing mode corrects only terms the field lacks: a term the field
/// holds keeps no contextual candidate, though the spellchecker proposes
/// one and Always mode lists it.
#[tokio::test]
async fn missing_mode_leaves_a_term_the_field_holds_uncorrected() {
    let nodes = build_cluster([
        vec![doc("Ruling", "Supreme kort ruling", "Brief", "public")],
        vec![doc("Harbor", "Supreme court review", "Memo", "public")],
    ])
    .await;
    let spell = build_spellchecker(&[
        "Supreme court opinion",
        "Supreme court review",
        "Supreme court appeal",
    ]);
    let coord = base_coord(nodes).with_field_spellchecker("body", spell);
    let always = term_suggest_on(
        &coord,
        false,
        "body",
        "supreme kort",
        TermSuggestMode::Always,
    )
    .await
    .unwrap();
    assert_eq!(always.terms[1].df, 1, "the field holds kort");
    assert!(
        has_cand(&always, 1, "court"),
        "{:?}",
        always.terms[1].candidates
    );
    let miss = term_suggest_on(
        &coord,
        false,
        "body",
        "supreme kort",
        TermSuggestMode::Missing,
    )
    .await
    .unwrap();
    assert!(
        miss.terms[1].candidates.is_empty(),
        "{:?}",
        miss.terms[1].candidates
    );
}

#[tokio::test]
async fn a_scan_error_wins_over_a_prepared_spellcheck() {
    // A spellchecker on "summary", which no shard indexes: the edits are
    // prepared alongside the scans, but the scans' error is returned.
    let shards = [
        vec![doc(
            "Supreme court",
            "Supreme court opinion",
            "Note",
            "public",
        )],
        vec![doc("Customs", "Supreme court appeal", "Note", "public")],
    ];
    let spell = build_spellchecker(&["Supreme court opinion", "Supreme court appeal"]);
    let coord = base_coord(build_cluster(shards).await).with_field_spellchecker("summary", spell);
    let err = term_suggest_on(
        &coord,
        false,
        "summary",
        "supreme kort",
        TermSuggestMode::Missing,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        err.message().contains("no shard indexes field \"summary\""),
        "{}",
        err.message()
    );
}
