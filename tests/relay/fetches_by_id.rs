//! Relayed document fetches by ID: documents, lineage and stored values.

use super::*;
use pipestream_search::pb::{
    CompiledProjection, DocumentVisibility, FetchValuesRequest, FetchValuesResponse,
    GetDocumentsRequest, LineageField, ResolveParentsRequest, ResolvedParent, StoredDocument,
};

/// What every fetch asks: ids across the children, out of order, one
/// repeated and one foreign, under one view.
struct Asked {
    ids: Vec<u64>,
    visibility: Option<DocumentVisibility>,
    projections: Vec<CompiledProjection>,
    fields: Vec<i32>,
}

fn asked() -> Asked {
    let rows = LEX_ROWS as u64;
    let projection = |name: &str| CompiledProjection {
        name: name.into(),
        expr: Some(pipestream_search::cel::compile_value(name).unwrap()),
    };
    Asked {
        ids: vec![rows + 3, 1, 1, 3 * rows + 2, 5 * rows, 2 * rows + 1, 0, 2],
        visibility: Some(DocumentVisibility {
            filter: pipestream_search::cel::compile_filter("court == 'scotus'").unwrap(),
        }),
        projections: vec![projection("year"), projection("pages")],
        fields: vec![LineageField::ParentId as i32, LineageField::GroupId as i32],
    }
}

/// The answer the nodes give each id, in the caller's order, from the child
/// that serves it.
struct Direct {
    served: usize,
    documents: Vec<StoredDocument>,
    parents: Vec<ResolvedParent>,
    values: Vec<pipestream_search::pb::FetchedRow>,
    identities: std::collections::BTreeMap<u64, Option<pipestream_search::pb::DocumentIdentity>>,
    /// The last node's reply, for what every reply echoes.
    echo: FetchValuesResponse,
}

async fn direct_answers(
    leaves: &[String],
    children: std::ops::Range<usize>,
    asked: &Asked,
) -> Direct {
    let mut direct = Direct {
        served: 0,
        documents: Vec::new(),
        parents: Vec::new(),
        values: Vec::new(),
        identities: Default::default(),
        echo: Default::default(),
    };
    for &id in &asked.ids {
        let child = (id / LEX_ROWS as u64) as usize;
        if !children.contains(&child) {
            continue;
        }
        direct.served += 1;
        let mut node = NodeServiceClient::connect(leaves[child].clone())
            .await
            .unwrap();
        let documents = GetDocumentsRequest {
            doc_ids: vec![id],
            ..Default::default()
        };
        let documents = node.get_documents(documents).await.unwrap().into_inner();
        direct.documents.extend(documents.documents);
        let parents = ResolveParentsRequest {
            doc_ids: vec![id],
            visibility: asked.visibility.clone(),
            fields: asked.fields.clone(),
            ..Default::default()
        };
        let parents = node.resolve_parents(parents).await.unwrap().into_inner();
        direct.parents.extend(parents.parents);
        let values = FetchValuesRequest {
            include_identities: true,
            candidate_ids: vec![id],
            projections: asked.projections.clone(),
            visibility: asked.visibility.clone(),
            ..Default::default()
        };
        let mut fetched = node.fetch_values(values).await.unwrap().into_inner();
        assert!(fetched.identities_included);
        let identities = std::mem::take(&mut fetched.identities);
        let keyed = identities.into_iter().map(|row| (row.doc_id, row.identity));
        direct.identities.extend(keyed);
        direct.values.append(&mut fetched.rows);
        direct.echo = fetched;
    }
    direct
}

async fn documents_are_the_childrens(
    name: &str,
    relay: &mut NodeServiceClient<tonic::transport::Channel>,
    asked: &Asked,
    direct: &Direct,
) {
    assert!(direct.served < asked.ids.len(), "{name}: an id is foreign");
    assert_eq!(
        direct.documents.len(),
        direct.served,
        "{name}: the foreign id is absent"
    );
    let through = relay
        .get_documents(GetDocumentsRequest {
            doc_ids: asked.ids.clone(),
            ..Default::default()
        })
        .await
        .unwrap_or_else(|e| panic!("{name}: {e}"))
        .into_inner();
    assert_eq!(through.documents, direct.documents, "{name}: GetDocuments");
    let visible_docs = relay
        .get_documents(GetDocumentsRequest {
            doc_ids: asked.ids.clone(),
            visibility: asked.visibility.clone(),
            ..Default::default()
        })
        .await
        .unwrap_or_else(|e| panic!("{name}: {e}"))
        .into_inner();
    assert_eq!(
        visible_docs
            .documents
            .iter()
            .map(|d| d.doc_id)
            .collect::<Vec<_>>(),
        direct.parents.iter().map(|p| p.doc_id).collect::<Vec<_>>(),
        "{name}: visibility-scoped GetDocuments"
    );
}

async fn lineage_is_the_childrens(
    name: &str,
    relay: &mut NodeServiceClient<tonic::transport::Channel>,
    asked: &Asked,
    direct: &Direct,
) {
    let through = relay
        .resolve_parents(ResolveParentsRequest {
            doc_ids: asked.ids.clone(),
            visibility: asked.visibility.clone(),
            fields: asked.fields.clone(),
            ..Default::default()
        })
        .await
        .unwrap_or_else(|e| panic!("{name}: {e}"))
        .into_inner();
    assert_eq!(through.parents, direct.parents, "{name}: ResolveParents");
    assert_eq!(
        through.fields, asked.fields,
        "{name}: the lineage fields echo"
    );
    assert_ne!(through.stats_epoch, 0, "{name}: a relay token");
    assert_eq!(
        through.stats_incarnation.len(),
        32,
        "{name}: the relay's incarnation"
    );
    assert_eq!(
        through.visibility_fingerprint, direct.echo.visibility_fingerprint,
        "{name}: the visibility echo"
    );
    assert_eq!(
        through.visibility_columns_known,
        direct.echo.visibility_columns_known
    );
    the_relays_own_claim_holds(name, relay, asked, direct, &through).await;
}

/// The token translates back into each child's claim; a claim the relay did
/// not issue refuses by name.
async fn the_relays_own_claim_holds(
    name: &str,
    relay: &mut NodeServiceClient<tonic::transport::Channel>,
    asked: &Asked,
    direct: &Direct,
    through: &pipestream_search::pb::ResolveParentsResponse,
) {
    let claimed = relay
        .resolve_parents(ResolveParentsRequest {
            doc_ids: asked.ids.clone(),
            visibility: asked.visibility.clone(),
            fields: asked.fields.clone(),
            expected_stats_epoch: through.stats_epoch,
            expected_stats_incarnation: through.stats_incarnation.clone(),
            ..Default::default()
        })
        .await
        .unwrap_or_else(|e| panic!("{name}: the relay's own claim: {e}"))
        .into_inner();
    assert_eq!(claimed.parents, direct.parents, "{name}: under the claim");
    let mut foreign = through.stats_incarnation.clone();
    foreign[0] ^= 0xff;
    let err = relay
        .resolve_parents(ResolveParentsRequest {
            doc_ids: asked.ids.clone(),
            visibility: asked.visibility.clone(),
            fields: asked.fields.clone(),
            expected_stats_epoch: through.stats_epoch,
            expected_stats_incarnation: foreign,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        tonic::Code::FailedPrecondition,
        "{name}: {}",
        err.message()
    );
}

async fn values_are_the_childrens(
    name: &str,
    relay: &mut NodeServiceClient<tonic::transport::Channel>,
    asked: &Asked,
    direct: &Direct,
) {
    let through = relay
        .fetch_values(FetchValuesRequest {
            include_identities: true,
            candidate_ids: asked.ids.clone(),
            projections: asked.projections.clone(),
            visibility: asked.visibility.clone(),
            ..Default::default()
        })
        .await
        .unwrap_or_else(|e| panic!("{name}: {e}"))
        .into_inner();
    assert_eq!(through.rows, direct.values, "{name}: FetchValues");
    assert!(through.identities_included);
    assert!(direct.identities.values().any(Option::is_some));
    assert!(direct.identities.values().any(Option::is_none));
    assert_eq!(through.identities.len(), direct.identities.len());
    assert_eq!(
        through
            .identities
            .into_iter()
            .map(|row| (row.doc_id, row.identity))
            .collect::<std::collections::BTreeMap<_, _>>(),
        direct.identities
    );
    assert_eq!(
        through.projection_types, direct.echo.projection_types,
        "{name}: the projection types"
    );
    assert_eq!(
        through.projection_leaves_known,
        direct.echo.projection_leaves_known
    );
    assert_eq!(
        through.visibility_fingerprint,
        direct.echo.visibility_fingerprint
    );
    assert_ne!(through.stats_epoch, 0);
    assert_eq!(through.stats_incarnation.len(), 32);
}

/// A stage on a column no child knows: false, for the root's typo rule, not a
/// refusal from this level.
async fn an_unknown_stage_column_is_reported(
    name: &str,
    relay: &mut NodeServiceClient<tonic::transport::Channel>,
) {
    let unknown = relay
        .fetch_values(FetchValuesRequest {
            candidate_ids: vec![1],
            stages: vec![pipestream_search::pb::ScoreStage {
                op: pipestream_search::pb::ScoreOp::MultLog as i32,
                column: "nowhere".into(),
                weight: 1.0,
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap_or_else(|e| panic!("{name}: {e}"))
        .into_inner();
    assert_eq!(unknown.stage_columns_known, vec![false], "{name}");
}

/// The fetches by id a relay routes to the child whose slot range holds
/// each id: answers in the caller's order, an id repeated answered once
/// per occurrence, a foreign id left out, and the read receipt carried
/// as a relay token the relay translates back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetches_by_id_through_relays_equal_the_children() {
    let leaves = lexical_leaves(&[true; LEX_LEAVES]).await;
    let l = &leaves.addrs;
    let a = relay_over(&[&l[0], &l[1]]).await;
    let b = relay_over(&[&l[2], &l[3]]).await;
    let top = relay_over(&[&a, &b]).await;
    let asked = asked();
    for (name, relay_addr, children) in [
        ("one level", a.clone(), 0..2),
        ("two levels", top.clone(), 0..4),
    ] {
        let mut relay = NodeServiceClient::connect(relay_addr).await.unwrap();
        let direct = direct_answers(l, children, &asked).await;
        documents_are_the_childrens(name, &mut relay, &asked, &direct).await;
        lineage_is_the_childrens(name, &mut relay, &asked, &direct).await;
        values_are_the_childrens(name, &mut relay, &asked, &direct).await;
        an_unknown_stage_column_is_reported(name, &mut relay).await;
    }
}
