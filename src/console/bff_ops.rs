//! The BFF methods the console shapes itself from the coordinator's
//! `SearchService` and the analysis endpoint. Each returns proto3 JSON of
//! its response message.

use prost_reflect::{DynamicMessage, Value as Field};

use crate::coordinator::{MAX_PREVIEW_IDS, PREVIEW_CHARS};

use super::*;

/// The longest text PreviewEmbedding embeds.
const MAX_EMBED_TEXT_BYTES: usize = 8192;

pub(super) async fn own_op(
    ctx: &Arc<Ctx>,
    op: Op,
    input: &DynamicMessage,
) -> Result<Value, BffError> {
    match op {
        Op::Config => console_config(ctx),
        Op::Health => health_summary(ctx, &string_field(input, "collection")).await,
        Op::Collections => list_collections(ctx).await,
        Op::Describe => describe_method(&string_field(input, "method")),
        Op::PreviewDocuments => preview_documents(ctx, input).await,
        Op::PreviewEmbedding => preview_embedding(ctx, &string_field(input, "text")).await,
        Op::Upstream => Err(BffError::new(
            Code::Internal,
            "an upstream method has no own answer",
        )),
    }
}

fn string_field(message: &DynamicMessage, name: &str) -> String {
    match message.get_field_by_name(name).as_deref() {
        Some(Field::String(s)) => s.clone(),
        _ => String::new(),
    }
}

fn u32_field(message: &DynamicMessage, name: &str) -> u32 {
    match message.get_field_by_name(name).as_deref() {
        Some(Field::U32(n)) => *n,
        _ => 0,
    }
}

fn u64_list(message: &DynamicMessage, name: &str) -> Vec<u64> {
    match message.get_field_by_name(name).as_deref() {
        Some(Field::List(values)) => values.iter().filter_map(Field::as_u64).collect(),
        _ => Vec::new(),
    }
}

/// A prost message as proto3 JSON, through its descriptor.
fn message_json(full_name: &str, bytes: &[u8]) -> Result<Value, BffError> {
    let internal = |e: String| BffError::new(Code::Internal, e);
    let desc = bff_pool()
        .get_message_by_name(full_name)
        .ok_or_else(|| internal(format!("{full_name} is not in the descriptor set")))?;
    let json = message_bytes_to_json(&desc, bytes).map_err(internal)?;
    serde_json::from_slice(&json).map_err(|e| internal(e.to_string()))
}

fn console_config(ctx: &Ctx) -> Result<Value, BffError> {
    let spec = crate::analyzer::body_spec().encode_to_vec();
    Ok(json!({
        "bodySpec": message_json(&format!("{PACKAGE}.AnalysisSpec"), &spec)?,
        "embeddingAvailable": ctx.analysis.is_some(),
        "rawExplorer": ctx.raw_explorer,
    }))
}

/// Per-target counts with no address, probe error, or fingerprint.
async fn health_summary(ctx: &Ctx, collection: &str) -> Result<Value, BffError> {
    let unavailable = |_| BffError::upstream(&Status::unavailable(""));
    let mut client = ctx.search_client(&ctx.coordinator).map_err(unavailable)?;
    let request = HealthSummaryRequest {
        collection: collection.to_string(),
    };
    let summary = client
        .health_summary(request)
        .await
        .map_err(|status| BffError::upstream(&status))?
        .into_inner();
    let shards: Vec<Value> = summary
        .shards
        .into_iter()
        .map(|s| {
            json!({
                "shard": s.shard,
                "replica": s.replica,
                "reachable": s.reachable,
                "liveDocs": s.live_docs.to_string(),
                "deletedDocs": s.deleted_docs.to_string(),
                "ingestActive": s.ingest_active,
            })
        })
        .collect();
    Ok(json!({
        "shards": shards,
        "topologyGeneration": summary.topology_generation.to_string(),
        "providerMismatch": summary.provider_mismatch,
        "collections": summary.collections,
    }))
}

async fn list_collections(ctx: &Ctx) -> Result<Value, BffError> {
    let unavailable = |_| BffError::upstream(&Status::unavailable(""));
    let mut client = ctx.search_client(&ctx.coordinator).map_err(unavailable)?;
    let response = client
        .list_collections(ListCollectionsRequest {})
        .await
        .map_err(|status| BffError::upstream(&status))?
        .into_inner();
    let collections: Vec<Value> = response
        .collections
        .into_iter()
        .map(|c| {
            json!({
                "name": c.name,
                "shards": c.shards,
                "liveDocs": c.live_docs.to_string(),
            })
        })
        .collect();
    Ok(json!({ "collections": collections }))
}

/// The shapes of one served BFF method, rendered as the explorer renders
/// the raw methods.
fn describe_method(name: &str) -> Result<Value, BffError> {
    let (method, _) = bff_method(name)?;
    let (mut messages, mut enums) = (serde_json::Map::new(), serde_json::Map::new());
    describe_message(&method.input(), &mut messages, &mut enums);
    describe_message(&method.output(), &mut messages, &mut enums);
    let schema = json!({
        "method": name,
        "server_streaming": method.is_server_streaming(),
        "request": method.input().full_name(),
        "response": method.output().full_name(),
        "messages": messages,
        "enums": enums,
    });
    Ok(json!({ "schemaJson": schema.to_string() }))
}

async fn preview_documents(ctx: &Ctx, input: &DynamicMessage) -> Result<Value, BffError> {
    let doc_ids = u64_list(input, "doc_ids");
    if doc_ids.len() > MAX_PREVIEW_IDS {
        let message = format!(
            "at most {MAX_PREVIEW_IDS} doc_ids per call, got {}",
            doc_ids.len()
        );
        return Err(BffError::new(Code::InvalidArgument, message));
    }
    let max_chars = u32_field(input, "max_chars");
    if max_chars as usize > PREVIEW_CHARS.1 {
        let message = format!("max_chars is at most {}, got {max_chars}", PREVIEW_CHARS.1);
        return Err(BffError::new(Code::InvalidArgument, message));
    }
    let collection = string_field(input, "collection");
    let unavailable = |_| BffError::upstream(&Status::unavailable(""));
    let mut client = ctx.search_client(&ctx.coordinator).map_err(unavailable)?;
    let response = client
        .preview_documents(PreviewDocumentsRequest {
            doc_ids,
            max_chars,
            collection,
        })
        .await
        .map_err(|status| BffError::upstream(&status))?
        .into_inner();
    let documents: Vec<Value> = response
        .documents
        .into_iter()
        .map(|d| {
            json!({
                "docId": d.doc_id.to_string(),
                "shard": d.shard,
                "snippet": d.snippet,
                "truncated": d.truncated,
                "parentId": d.parent_id.to_string(),
            })
        })
        .collect();
    let unrouted: Vec<String> = response.unrouted.iter().map(u64::to_string).collect();
    Ok(json!({ "documents": documents, "unrouted": unrouted }))
}

async fn preview_embedding(ctx: &Ctx, text: &str) -> Result<Value, BffError> {
    if text.trim().is_empty() || text.len() > MAX_EMBED_TEXT_BYTES {
        let message = format!("text is required and at most {MAX_EMBED_TEXT_BYTES} bytes");
        return Err(BffError::new(Code::InvalidArgument, message));
    }
    let started = Instant::now();
    let (vector, model) = embed_vector_with_model(ctx, text)
        .await
        .map_err(|s| BffError::upstream(&s))?;
    Ok(json!({
        "dim": vector.len(),
        "vector": vector,
        "ms": started.elapsed().as_secs_f32() * 1e3,
        "model": model,
    }))
}
