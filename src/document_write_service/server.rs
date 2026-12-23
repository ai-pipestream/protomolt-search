//! The server a listener mounts for a write adapter.

use std::sync::Arc;

use crate::pb::document_write_service_server::{DocumentWriteService, DocumentWriteServiceServer};
use crate::security::{BearerGate, Principals};

/// `service` as a listener mounts it: a caller without a valid token is
/// answered from the request head, before any of the body is read, and
/// tonic refuses a message above `max_request_bytes` while decoding.
pub(super) fn guarded<T: DocumentWriteService>(
    service: T,
    principals: &Principals,
    max_request_bytes: usize,
) -> BearerGate<DocumentWriteServiceServer<T>> {
    let server =
        DocumentWriteServiceServer::new(service).max_decoding_message_size(max_request_bytes);
    BearerGate::new(server, Some(Arc::new(principals.clone())))
}
