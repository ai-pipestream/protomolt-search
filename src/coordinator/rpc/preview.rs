//! Bounded document snippet previews over authorized shard reads.

use super::*;
use crate::pb::{
    DocumentPreview, GetDocumentsRequest, GetDocumentsResponse, PreviewDocumentsRequest,
    PreviewDocumentsResponse,
};

/// Maximum global document ids accepted in one `PreviewDocuments` call.
pub(crate) const MAX_PREVIEW_IDS: usize = 100;
/// Default and maximum snippet character counts for `PreviewDocuments`.
pub(crate) const PREVIEW_CHARS: (usize, usize) = (600, 4000);

/// First `max` Unicode scalar values of `text`, plus whether truncation occurred.
pub(crate) fn preview_snippet(text: &str, max: usize) -> (&str, bool) {
    match text.char_indices().nth(max) {
        Some((end, _)) => (&text[..end], true),
        None => (text, false),
    }
}

fn resolve_max_chars(raw: u32) -> Result<usize, Status> {
    match raw as usize {
        0 => Ok(PREVIEW_CHARS.0),
        n if n <= PREVIEW_CHARS.1 => Ok(n),
        n => Err(Status::invalid_argument(format!(
            "max_chars is at most {}, got {n}",
            PREVIEW_CHARS.1
        ))),
    }
}

impl CoordinatorServiceImpl {
    pub(in crate::coordinator) async fn rpc_preview_documents(
        &self,
        request: Request<PreviewDocumentsRequest>,
    ) -> Result<Response<PreviewDocumentsResponse>, Status> {
        crate::metrics::timed(Route::PreviewDocuments, request, |request| async move {
            self.admit(&request.get_ref().collection)?;
            if let Some(snapshot) = self.request_snapshot() {
                return Box::pin(SearchService::preview_documents(
                    &snapshot,
                    crate::metrics::nested(request),
                ))
                .await;
            }
            let req = request.into_inner();
            if let Some(fields) = &self.field_permissions {
                fields.preview_documents()?;
            }
            if req.doc_ids.len() > MAX_PREVIEW_IDS {
                return Err(Status::invalid_argument(format!(
                    "at most {MAX_PREVIEW_IDS} doc_ids per call, got {}",
                    req.doc_ids.len()
                )));
            }
            let max_chars = resolve_max_chars(req.max_chars)?;
            self.preview_documents_inner(req.doc_ids, max_chars)
                .await
                .map(Response::new)
        })
        .await
    }

    async fn preview_documents_inner(
        &self,
        doc_ids: Vec<u64>,
        max_chars: usize,
    ) -> Result<PreviewDocumentsResponse, Status> {
        let shares = self.fetch_preview_shares(&doc_ids).await?;
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut visibility_known = vec![false; scope.column_count()];
        let mut ranges = Vec::with_capacity(shares.len());
        let redact_shard = self.scoped_vector_scan();
        let disclose_identity = self
            .field_permissions
            .as_ref()
            .is_none_or(|fields| fields.can_disclose_identity());
        let mut documents = Vec::new();
        for (shard, resp) in shares {
            scope.validate_echo(&resp.visibility_fingerprint, &resp.visibility_columns_known)?;
            for (known, present) in visibility_known
                .iter_mut()
                .zip(&resp.visibility_columns_known)
            {
                *known |= present;
            }
            ranges.push((resp.slot_offset, resp.document_slots));
            let reported_shard = if redact_shard { 0 } else { shard as u32 };
            for doc in resp.documents {
                let (snippet, truncated) = preview_snippet(&doc.text, max_chars);
                let parent_id = if disclose_identity {
                    doc.lineage.map_or(0, |l| l.parent_id)
                } else {
                    0
                };
                documents.push(DocumentPreview {
                    doc_id: doc.doc_id,
                    shard: reported_shard,
                    snippet: snippet.to_string(),
                    truncated,
                    parent_id,
                });
            }
        }
        if !self.node_addrs.is_empty() {
            self.check_visibility_columns(&visibility_known)?;
        }
        let unrouted = if redact_shard {
            Vec::new()
        } else {
            doc_ids
                .into_iter()
                .filter(|&id| {
                    !ranges
                        .iter()
                        .any(|&(offset, slots)| id >= offset && id - offset < slots)
                })
                .collect()
        };
        Ok(PreviewDocumentsResponse {
            documents,
            unrouted,
        })
    }

    async fn fetch_preview_shares(
        &self,
        doc_ids: &[u64],
    ) -> Result<Vec<(usize, GetDocumentsResponse)>, Status> {
        let mut tasks = tokio::task::JoinSet::new();
        for (shard, addr) in self.node_addrs.iter().enumerate() {
            let mut client = self.node_client(addr)?;
            let request = GetDocumentsRequest {
                doc_ids: doc_ids.to_vec(),
                visibility: self.document_visibility.clone(),
                ..Default::default()
            };
            let mark = self.shard_mark(shard);
            tasks.spawn(async move {
                let res = client.get_documents(request).await.map(|r| r.into_inner());
                (shard, mark.noted(res))
            });
        }
        let mut shares = Vec::with_capacity(self.node_addrs.len());
        while let Some(joined) = tasks.join_next().await {
            let (shard, res) = joined
                .map_err(|err| Status::internal(format!("preview fetch task failed: {err}")))?;
            shares.push((shard, res?));
        }
        shares.sort_by_key(|(shard, _)| *shard);
        Ok(shares)
    }
}
