//! The content of one query-stream revision and the fingerprints that
//! identify it.

pub(in crate::coordinator) fn query_stream_content_fingerprint(
    phase: crate::pb::QueryStreamPhase,
    hits: &[crate::pb::QueryStreamHit],
    identity_state: crate::pb::QueryStreamIdentityState,
) -> String {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"protomolt-query-revision-v2\0");
    bytes.extend_from_slice(&(phase as i32).to_le_bytes());
    bytes.extend_from_slice(&(identity_state as i32).to_le_bytes());
    for hit in hits {
        bytes.extend_from_slice(&hit.doc_id.to_le_bytes());
        // The implicit protobuf float field omits both signed zeros. Hash
        // the value a decoder receives, including for in-process clients.
        let score_bits = if hit.score == 0.0 {
            0
        } else {
            hit.score.to_bits()
        };
        bytes.extend_from_slice(&score_bits.to_le_bytes());
        bytes.extend_from_slice(&hit.rank.to_le_bytes());
        match &hit.identity {
            None => bytes.push(0),
            Some(identity) => {
                bytes.push(1);
                bytes.extend_from_slice(&(identity.document_key.len() as u64).to_le_bytes());
                bytes.extend_from_slice(&identity.document_key);
                bytes.extend_from_slice(&identity.version.to_le_bytes());
                match identity.chunk_ordinal {
                    None => bytes.push(0),
                    Some(ordinal) => {
                        bytes.push(1);
                        bytes.extend_from_slice(&ordinal.to_le_bytes());
                    }
                }
            }
        }
    }
    turbo_sha256::sha256(&bytes).to_hex()
}

pub(in crate::coordinator) fn query_stream_revision(
    revision: u64,
    phase: crate::pb::QueryStreamPhase,
    hits: Vec<(u64, f32, Option<crate::pb::DocumentIdentity>)>,
    scoring_fingerprint: String,
    identity_state: crate::pb::QueryStreamIdentityState,
) -> crate::pb::QueryStreamRevision {
    let hits = hits
        .into_iter()
        .enumerate()
        .map(
            |(rank, (doc_id, score, identity))| crate::pb::QueryStreamHit {
                doc_id,
                score,
                rank: rank as u32 + 1,
                identity: if identity_state == crate::pb::QueryStreamIdentityState::Resolved {
                    identity
                } else {
                    None
                },
            },
        )
        .collect::<Vec<_>>();
    let content_fingerprint = query_stream_content_fingerprint(phase, &hits, identity_state);
    crate::pb::QueryStreamRevision {
        revision,
        phase: phase as i32,
        hits,
        content_fingerprint,
        scoring_fingerprint,
        identity_state: identity_state as i32,
        content_fingerprint_version: 2,
    }
}

pub(in crate::coordinator) fn combined_scoring_fingerprint(
    fingerprints: &[String],
    request_fallback: &str,
) -> String {
    if fingerprints.is_empty() {
        return request_fallback.to_string();
    }
    let mut canonical = fingerprints.to_vec();
    canonical.sort();
    canonical.dedup();
    turbo_sha256::sha256(canonical.join("\0").as_bytes()).to_hex()
}
