//! The explorer's convenience routes, and the embedding call the BFF shares
//! with them: health, stored documents by slot range, and the analysis
//! endpoint's embedding.

use super::*;

fn target_ranges_and_json(
    ctx: &Ctx,
    targets: &[ShardHealth],
    fallback_collection: Option<&str>,
) -> (Vec<ShardRange>, Vec<Value>) {
    let mut ranges = Vec::new();
    let rows = targets
        .iter()
        .map(|t| {
            if let (false, true, Some(h)) = (t.is_replica, t.reachable, t.health.as_ref()) {
                ranges.push(ShardRange {
                    shard: t.shard,
                    addr: ctx.security.url(&t.addr),
                    slot_offset: h.slot_offset,
                    rows: h.document_slots.max(h.num_vectors),
                });
            }
            let col = t
                .health
                .as_ref()
                .map(|h| h.collection.clone())
                .or_else(|| fallback_collection.map(str::to_string));
            json!({
                "shard": t.shard,
                "addr": t.addr,
                "is_replica": t.is_replica,
                "reachable": t.reachable,
                "error": t.error,
                "num_vectors": t.health.as_ref().map(|h| h.num_vectors),
                "bm25_docs": t.health.as_ref().map(|h| h.bm25_docs),
                "live_docs": t.health.as_ref().map(|h| h.live_docs),
                "deleted_docs": t.health.as_ref().map(|h| h.deleted_docs),
                "dim": t.health.as_ref().map(|h| h.dim),
                "slot_offset": t.health.as_ref().map(|h| h.slot_offset),
                "ingest_active": t.health.as_ref().map(|h| h.ingest_active),
                "vector_backend": t.health.as_ref().map(|h| h.vector_backend.clone()),
                "scoring_fingerprint": t.health.as_ref().map(|h| h.scoring_fingerprint.clone()),
                "exact_vectors_available": t.health.as_ref().map(|h| h.exact_vectors_available),
                "collection": col,
            })
        })
        .collect();
    (ranges, rows)
}

pub(super) async fn health(ctx: &Ctx, collection: &str) -> Result<Value, Status> {
    let mut client = ctx
        .search_client(&ctx.coordinator)
        .map_err(Status::unavailable)?;
    let response = client
        .cluster_health(ClusterHealthRequest {
            collection: collection.to_string(),
        })
        .await?
        .into_inner();
    let now = Instant::now();
    let mut targets = Vec::new();
    if response.targets.is_empty() && !response.collections.is_empty() {
        let mut cache = ctx.health.lock().expect("health cache poisoned");
        for entry in &response.collections {
            let inner = entry
                .health
                .as_ref()
                .map_or(&[][..], |h| h.targets.as_slice());
            let (ranges, rows) = target_ranges_and_json(ctx, inner, Some(entry.name.as_str()));
            cache.insert(entry.name.clone(), (now, ranges));
            targets.extend(rows);
        }
    } else {
        let (ranges, rows) = target_ranges_and_json(ctx, &response.targets, None);
        ctx.health
            .lock()
            .expect("health cache poisoned")
            .insert(collection.to_string(), (now, ranges));
        targets = rows;
    }
    Ok(json!({
        "targets": targets,
        "topology_generation": response.topology_generation,
        "provider_mismatch": response.provider_mismatch,
        "collections": response.collections.iter().map(|c| c.name.clone()).collect::<Vec<_>>(),
    }))
}

async fn resolve_explorer_collection(ctx: &Ctx, collection: &str) -> Result<String, Status> {
    if !collection.is_empty() {
        return Ok(collection.to_string());
    }
    let mut client = ctx
        .search_client(&ctx.coordinator)
        .map_err(Status::unavailable)?;
    let summary = client
        .health_summary(HealthSummaryRequest::default())
        .await?
        .into_inner();
    if summary.collections.is_empty() || !summary.collection.is_empty() {
        return Ok(summary.collection);
    }
    Err(Status::invalid_argument(format!(
        "no collection named: coordinator serves {:?} with no default; name `collection`",
        summary.collections
    )))
}

async fn shard_ranges(ctx: &Ctx, collection: &str) -> Result<Vec<ShardRange>, Status> {
    let key = resolve_explorer_collection(ctx, collection).await?;
    if let Some((at, ranges)) = ctx.health.lock().expect("health cache poisoned").get(&key) {
        if at.elapsed() < HEALTH_TTL {
            return Ok(ranges.clone());
        }
    }
    health(ctx, &key).await?;
    Ok(ctx
        .health
        .lock()
        .expect("health cache poisoned")
        .get(&key)
        .map(|(_, r)| r.clone())
        .unwrap_or_default())
}

#[derive(serde::Deserialize)]
pub(super) struct DocumentsBody {
    #[serde(default)]
    pub(super) doc_ids: Vec<Value>,
    #[serde(default)]
    pub(super) collection: String,
}

/// The request's ids as unsigned integers, numbers or decimal strings.
fn parse_doc_ids(values: &[Value]) -> Result<Vec<u64>, Reply> {
    let mut ids = Vec::with_capacity(values.len());
    for value in values {
        let id = match value {
            Value::Number(n) => n.as_u64(),
            Value::String(s) => s.parse::<u64>().ok(),
            _ => None,
        };
        let Some(id) = id else {
            return Err(Reply::error(
                400,
                "INVALID_ARGUMENT",
                format!("doc_ids entries are unsigned integers, got {value}"),
            ));
        };
        ids.push(id);
    }
    if ids.len() > 1000 {
        return Err(Reply::error(
            400,
            "INVALID_ARGUMENT",
            "at most 1000 doc_ids per call",
        ));
    }
    Ok(ids)
}

type ShardIds = BTreeMap<u32, (String, Vec<u64>)>;

/// The ids grouped by the shard whose slot range holds each, and the
/// ids no shard holds.
fn route_doc_ids(ranges: &[ShardRange], ids: Vec<u64>) -> (ShardIds, Vec<u64>) {
    let mut by_shard: ShardIds = BTreeMap::new();
    let mut unrouted = Vec::new();
    for id in ids {
        match ranges
            .iter()
            .find(|r| id >= r.slot_offset && id < r.slot_offset + r.rows)
        {
            Some(r) => by_shard
                .entry(r.shard)
                .or_insert_with(|| (r.addr.clone(), Vec::new()))
                .1
                .push(id),
            None => unrouted.push(id),
        }
    }
    (by_shard, unrouted)
}

/// One shard's stored documents.
async fn shard_documents(
    ctx: &Ctx,
    shard: u32,
    addr: &str,
    doc_ids: Vec<u64>,
) -> Result<Vec<StoredDocument>, Status> {
    let mut client = ctx.node_client(addr).map_err(Status::unavailable)?;
    match client
        .get_documents(GetDocumentsRequest {
            doc_ids,
            ..Default::default()
        })
        .await
    {
        Ok(r) => Ok(r.into_inner().documents),
        Err(status) => Err(Status::new(
            status.code(),
            format!("get_documents on shard {shard}: {}", status.message()),
        )),
    }
}

/// Stored documents per shard, in shard order, and the ids no shard holds.
pub(super) type ShardDocuments = (Vec<(u32, Vec<StoredDocument>)>, Vec<u64>);

/// Stored documents for global ids, from the owning nodes: an id belongs
/// to the shard whose slot range holds it. The shards are read
/// concurrently; the first shard to fail answers for the call and the
/// other reads are cancelled.
async fn read_documents(
    ctx: &Arc<Ctx>,
    collection: &str,
    ids: Vec<u64>,
) -> Result<ShardDocuments, Status> {
    let ranges = shard_ranges(ctx, collection).await?;
    let (by_shard, unrouted) = route_doc_ids(&ranges, ids);
    let mut reads = tokio::task::JoinSet::new();
    for (shard, (addr, doc_ids)) in by_shard {
        let ctx = Arc::clone(ctx);
        reads.spawn(async move {
            let docs = shard_documents(&ctx, shard, &addr, doc_ids).await;
            docs.map(|docs| (shard, docs))
        });
    }
    let mut per_shard = Vec::new();
    while let Some(joined) = reads.join_next().await {
        per_shard.push(joined.map_err(|e| Status::internal(format!("shard read: {e}")))??);
    }
    per_shard.sort_by_key(|(shard, _)| *shard);
    Ok((per_shard, unrouted))
}

/// `POST /api/documents`: stored text for global document ids as the
/// explorer's JSON rows.
pub(super) async fn documents(ctx: &Arc<Ctx>, body: &[u8]) -> Reply {
    let parsed: DocumentsBody = match serde_json::from_slice(body) {
        Ok(b) => b,
        Err(e) => return Reply::error(400, "INVALID_ARGUMENT", format!("bad request: {e}")),
    };
    let ids = match parse_doc_ids(&parsed.doc_ids) {
        Ok(ids) => ids,
        Err(reply) => return reply,
    };
    let (per_shard, unrouted) = match read_documents(ctx, &parsed.collection, ids).await {
        Ok(read) => read,
        Err(status) => return status_reply(&status),
    };
    let documents: Vec<Value> = per_shard
        .into_iter()
        .flat_map(|(shard, docs)| docs.into_iter().map(move |doc| document_row(shard, doc)))
        .collect();
    Reply::json(
        200,
        json!({
            "documents": documents,
            "unrouted": unrouted.iter().map(|id| id.to_string()).collect::<Vec<_>>(),
        }),
    )
}

fn document_row(shard: u32, doc: StoredDocument) -> Value {
    json!({
        "doc_id": doc.doc_id.to_string(),
        "shard": shard,
        "text": doc.text,
        "lineage": doc.lineage.map(|l| json!({
            "parent_id": l.parent_id.to_string(),
            "group_id": l.group_id.to_string(),
            "span_start": l.span_start,
            "span_end": l.span_end,
        })),
    })
}

#[derive(serde::Deserialize)]
pub(super) struct EmbedBody {
    #[serde(default)]
    pub(super) text: String,
}

/// Embed with the configured provider. Remote calls carry the console TLS and bearer
/// options. With `local-core`, `--analysis turbo` uses the bundle at `TURBO_EMBED_BUNDLE`.
pub(super) async fn embed_vector(ctx: &Ctx, text: &str) -> Result<Vec<f32>, Status> {
    let Some(addr) = ctx.analysis.as_deref() else {
        return Err(Status::unimplemented(
            "no --analysis endpoint is configured; dense queries need a pasted vector",
        ));
    };
    crate::analyzer::embed_text_with_options(addr, text, &ctx.embed).await
}

/// [`embed_vector`], with the model the provider reports it runs. The
/// vector's width must be the width the provider reports, or neither is
/// returned: a vector of another width did not come from that model.
pub(super) async fn embed_vector_with_model(
    ctx: &Ctx,
    text: &str,
) -> Result<(Vec<f32>, String), Status> {
    let vector = embed_vector(ctx, text).await?;
    let addr = ctx.analysis.as_deref().unwrap_or_default();
    let identity = crate::analyzer::embedder_identity(addr, &ctx.embed).await?;
    if vector.len() != identity.dims as usize {
        return Err(Status::failed_precondition(format!(
            "the embedding provider reports model {:?} at {} dimensions but returned a \
             {}-wide vector",
            identity.model,
            identity.dims,
            vector.len()
        )));
    }
    Ok((vector, identity.model))
}

/// `POST /api/embed`: one query text's embedding.
pub(super) async fn embed(ctx: &Ctx, body: &[u8]) -> Reply {
    let parsed: EmbedBody = match serde_json::from_slice(body) {
        Ok(b) => b,
        Err(e) => return Reply::error(400, "INVALID_ARGUMENT", format!("bad request: {e}")),
    };
    if parsed.text.trim().is_empty() {
        return Reply::error(400, "INVALID_ARGUMENT", "text is required");
    }
    let started = Instant::now();
    match embed_vector_with_model(ctx, &parsed.text).await {
        Ok((vector, model)) => Reply::json(
            200,
            json!({
                "dim": vector.len(),
                "vector": vector,
                "ms": started.elapsed().as_secs_f32() * 1e3,
                "model": model,
            }),
        ),
        Err(status) => status_reply(&status),
    }
}
