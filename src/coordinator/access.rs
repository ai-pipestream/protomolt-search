//! Request admission, topology checks, and node client access.

use super::*;
use crate::rows_coming_back::OutsideARequest::{PassedOn, PassedOnBesideAScope, Unheard};
use crate::rows_coming_back::{Listener, OutsideARequest, ToldByChildren};

/// A request that reads vectors names the field it reads and the embedding
/// model its query vector came from.
pub(super) fn require_vector_field(field: &str, model: &str) -> Result<(), Status> {
    if field.is_empty() {
        return Err(Status::invalid_argument("a vector read requires a field"));
    }
    if model.is_empty() {
        return Err(Status::invalid_argument(
            "a vector read requires an embedding_model",
        ));
    }
    Ok(())
}

impl CoordinatorServiceImpl {
    /// Bind an authority decision to a private execution clone. Every public
    /// route calls this before work; uncertified restricted routes refuse.
    pub(crate) fn for_access(
        &self,
        access: Option<&crate::pb::AccessDecision>,
        route: &str,
    ) -> Result<Self, Status> {
        let mut scoped = self.clone();
        let view = access.and_then(|a| a.document_visibility.as_ref());
        let fields = access.and_then(|a| a.field_permissions.as_ref());
        if view.is_none() && fields.is_none() {
            return Ok(scoped);
        }
        // Prebuilt lexicons and spellcheckers carry no document visibility scope.
        scoped.surface_lexicon = None;
        scoped.field_surface_lexicons = None;
        scoped.spellchecker = None;
        scoped.field_spellcheckers = None;
        crate::visibility::VisibilityScope::new(view)?;
        scoped.field_permissions = fields
            .map(|fields| {
                crate::field_permissions::FieldScope::new(fields)
                    .map(|scope| scope.with_derived(self.derived.clone()))
            })
            .transpose()
            .map_err(|_| Status::permission_denied("invalid field permission decision"))?;
        if access.is_none_or(|a| a.action != crate::pb::AccessAction::Search as i32) {
            return Err(Status::permission_denied(
                "restricted grants require search authorization",
            ));
        }
        if !matches!(
            route,
            "query"
                | "query_stream"
                | "bm25_search"
                | "suggest"
                | "term_suggest"
                | "aggregate"
                | "preview_documents"
                | "list_collections"
                | "health_summary"
        ) {
            return Err(Status::permission_denied(
                "this route does not yet enforce document or field grants",
            ));
        }
        if self.allow_network
            || self.has_clustered_vectors()
            || self.live_topology.is_some()
            || self
                .links
                .lock()
                .map_err(|_| Status::internal("node link cache lock poisoned"))?
                .values()
                .any(|link| !link.is_local())
        {
            return Err(Status::failed_precondition(
                "restricted grants currently require private in-process shards",
            ));
        }
        scoped.document_visibility = view.cloned();
        Ok(scoped)
    }

    /// This coordinator reading the named vector field with a query vector
    /// from `model`. Every vector read runs on one; each shard refuses a field
    /// it does not declare and a model its field does not hold.
    pub(crate) fn for_vector_field(&self, field: &str, model: &str) -> Result<Self, Status> {
        require_vector_field(field, model)?;
        if let Some(fields) = &self.field_permissions {
            fields.vector(field)?;
        }
        let mut named = self.clone();
        named.vector_read_field = Some(field.to_string());
        named.vector_read_model = Some(model.to_string());
        Ok(named)
    }

    /// Name the vector field this coordinator's direct fan-out calls read,
    /// and the embedding model their query vectors came from. A served
    /// request names its own.
    pub fn with_vector_field(mut self, field: &str, model: &str) -> Self {
        self.vector_read_field = Some(field.to_string());
        self.vector_read_model = Some(model.to_string());
        self
    }

    pub(crate) fn vector_field(&self) -> Result<&str, Status> {
        self.vector_read_field
            .as_deref()
            .ok_or_else(|| Status::invalid_argument("a vector read requires a field"))
    }

    pub(crate) fn embedding_model(&self) -> Result<&str, Status> {
        self.vector_read_model
            .as_deref()
            .ok_or_else(|| Status::invalid_argument("a vector read requires an embedding_model"))
    }

    /// A clustered collection answers for exactly the field it was
    /// configured as, and for query vectors from the model its vectors came
    /// from; no shard checks either on that route, so the coordinator does,
    /// with the node's errors.
    pub(super) fn check_clustered_field(&self) -> Result<(), Status> {
        if !self.has_clustered_vectors() {
            return Ok(());
        }
        let field = self.vector_field()?;
        if field != self.clustered_vector_field {
            return Err(Status::failed_precondition(format!(
                "vector field {field:?} is not the one the clustered collection declares"
            )));
        }
        let model = self.embedding_model()?;
        if model.is_empty() {
            return Err(Status::invalid_argument(
                "a vector read requires an embedding_model",
            ));
        }
        match &self.clustered_embedding {
            Some(held) if held.model == model => Ok(()),
            Some(held) => Err(Status::failed_precondition(format!(
                "the query vector came from embedding model {model:?}, but the clustered \
                 collection's vector field {field:?} holds model {:?}",
                held.model
            ))),
            None => Err(Status::failed_precondition(format!(
                "the clustered collection declares no embedding, so the query vector's \
                 model {model:?} cannot be confirmed"
            ))),
        }
    }

    pub(crate) fn scoped_vector_scan(&self) -> bool {
        self.document_visibility.is_some() || self.field_permissions.is_some()
    }

    pub(super) fn check_vector_scan(
        &self,
        filters: &RequestFilters,
        collapse: bool,
    ) -> Result<(), Status> {
        if let Some(fields) = &self.field_permissions {
            fields.vector(self.vector_field()?)?;
            fields.filter(&filters.geo, filters.tree.as_ref())?;
            if collapse {
                fields.dictionary("parent_id")?;
            }
        }
        self.check_clustered_field()?;
        if self.scoped_vector_scan() && self.has_clustered_vectors() {
            return Err(Status::failed_precondition(
                "scoped vector scans require product-node read receipts",
            ));
        }
        if filters.floor_prune == Some(false)
            && (filters.floor_greediness_ppm.is_some() || filters.floor_clamp_min.is_some())
        {
            return Err(Status::invalid_argument(
                "floor_greediness_ppm and floor_clamp_min require floor_prune = true",
            ));
        }
        if let Some(greediness) = filters.floor_greediness_ppm {
            if greediness > 1_000_000 {
                return Err(Status::invalid_argument(format!(
                    "floor_greediness_ppm {greediness} must be in 0..=1000000"
                )));
            }
        }
        if let Some(share) = filters.parent_floor_share_ppm {
            if share > 1_000_000 {
                return Err(Status::invalid_argument(format!(
                    "floor_share_ppm {share} must be in 0..=1000000"
                )));
            }
        }
        if self.has_clustered_vectors()
            && (filters.floor_prune == Some(true)
                || (filters.floor_prune.is_none()
                    && (filters.floor_greediness_ppm.is_some()
                        || filters.floor_clamp_min.is_some())))
        {
            return Err(Status::failed_precondition(
                "vector backend \"clustered-turbovec\" does not support graph floor pruning \
                 (it does not advertise floor_pruning)",
            ));
        }
        Ok(())
    }

    /// What every shard a vector scan asks must admit before its rows count.
    /// `mask` leaves shards out of a scan that only checks versions.
    pub(super) fn vector_read_barrier(
        &self,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<Option<Arc<crate::vector_read::VectorReadBarrier>>, Status> {
        let scoped = self.scoped_vector_scan();
        if !scoped && !self.scans_under_claims {
            return Ok(None);
        }
        let claims = self
            .query_read_versions
            .as_ref()
            .filter(|claims| claims.len() == self.node_addrs.len())
            .ok_or_else(|| {
                Status::failed_precondition("vector scans require an admitted physical read set")
            })?;
        let skipped = |shard: usize| mask.is_some_and(|mask| mask.skipped[shard]);
        let claims: Vec<_> = claims
            .iter()
            .enumerate()
            .map(|(shard, claim)| (!self.shard_lost(shard) && !skipped(shard)).then_some(*claim))
            .collect();
        if !scoped && claims.iter().all(Option::is_none) {
            // No shard is scanned, so none has a version to check.
            return Ok(None);
        }
        let field = scoped.then(|| self.vector_field()).transpose()?;
        crate::vector_read::VectorReadBarrier::new(
            field.map(str::to_string),
            self.document_visibility.clone(),
            claims,
        )
        .map(Some)
    }

    pub(crate) fn vector_scan_mask(
        &self,
        filter: Option<&crate::pb::FilterExpr>,
    ) -> Option<crate::placement::ShardMask> {
        if self.scoped_vector_scan() {
            None
        } else {
            self.shard_mask(filter)
        }
    }

    pub(super) fn visible_filter(
        &self,
        user: Option<crate::pb::FilterExpr>,
    ) -> Result<Option<crate::pb::FilterExpr>, Status> {
        crate::visibility::intersect_filter(self.document_visibility.as_ref(), user)
    }

    pub(super) fn check_visibility_columns(&self, known: &[bool]) -> Result<(), Status> {
        if known.iter().any(|known| !known) {
            return Err(Status::failed_precondition(
                "document grant references a column unavailable in this collection",
            ));
        }
        Ok(())
    }

    /// True only for coordinators that may create network transports.
    pub fn allows_network(&self) -> bool {
        self.allow_network
    }

    /// Whether dense search runs on a clustered TurboVec backend rather
    /// than the shard fleet.
    pub(super) fn has_clustered_vectors(&self) -> bool {
        #[cfg(feature = "net")]
        {
            self.clustered_vectors.is_some()
        }
        #[cfg(not(feature = "net"))]
        {
            false
        }
    }

    pub fn max_k(&self) -> u32 {
        self.knobs.max_k()
    }

    /// Raw coordinator `--max-k` without per-request principal clamping.
    pub(crate) fn coordinator_max_k(&self) -> u32 {
        self.knobs.coordinator_max_k()
    }

    /// Return a request-scoped coordinator clone enforcing `principal`'s `max_k`
    /// quota while sharing the coordinator's live knob atomics.
    pub(crate) fn with_principal_max_k(&self, principal: Arc<str>, limit: u32) -> Self {
        if limit == 0 {
            return self.clone();
        }
        let mut scoped = self.clone();
        scoped.knobs = self.knobs.with_principal_max_k(principal, limit);
        scoped
    }

    /// Check `requested` against any attached principal `max_k` quota and the
    /// coordinator's `max_k`.
    pub(crate) fn check_depth(&self, requested: u32, label: &str) -> Result<u32, Status> {
        self.knobs.check_depth(requested, label)
    }

    /// The term-stats cache, exposed for tests (`fetch_count` is how a
    /// test proves the hit path issued no RPCs).
    pub fn stats_cache(&self) -> &crate::stats_cache::StatsCache {
        &self.stats_cache
    }

    /// The shard addresses this coordinator fans out to, in shard order.
    pub fn node_addresses(&self) -> &[String] {
        &self.node_addrs
    }

    /// Admit a request only for this coordinator's collection: an empty
    /// name gets to the unnamed dataset, or a named collection through a
    /// [`crate::collections::CollectionSet`] that written the name; any
    /// other name refuses rather than answering from the wrong dataset.
    pub(super) fn admit(&self, requested: &str) -> Result<(), Status> {
        if requested.is_empty() || requested == self.collection {
            return Ok(());
        }
        Err(if self.collection.is_empty() {
            Status::invalid_argument(format!(
                "unknown collection {requested:?}: this coordinator serves one unnamed dataset"
            ))
        } else {
            Status::invalid_argument(format!(
                "this coordinator serves collection {:?}, not {requested:?}",
                self.collection
            ))
        })
    }

    /// Ask every shard which collection it serves and refuse when any
    /// answer differs from this coordinator's: a shard belongs to precisely
    /// one collection, and a fleet that disagrees never serves.
    pub async fn verify_collection_membership(&self) -> Result<(), Status> {
        let mut addrs: Vec<String> = self.node_addrs.clone();
        addrs.extend(self.replica_addrs.iter().flatten().cloned());
        for addr in addrs {
            let mut client = self.node_client(&addr)?;
            let health = client
                .health(HealthRequest {})
                .await
                .map_err(|e| {
                    Status::unavailable(format!(
                        "collection {:?}: node {addr} did not answer a health probe: {}",
                        self.collection,
                        e.message()
                    ))
                })?
                .into_inner();
            if health.collection != self.collection {
                return Err(Status::failed_precondition(format!(
                    "node {addr} serves collection {:?}, but this coordinator is {:?}; a shard \
                     belongs to only one collection",
                    health.collection, self.collection
                )));
            }
        }
        Ok(())
    }

    /// Dial a node across the network (the `net` feature): a lazy channel
    /// with the engine's window sizes and the process's client TLS.
    #[cfg(feature = "net")]
    pub(super) fn connect(&self, addr: &str) -> Result<Channel, Status> {
        let tls = self
            .client_tls
            .as_ref()
            .or(crate::security::process_client_tls());
        let endpoint = Endpoint::from_shared(crate::security::secure_url(addr, tls))
            .map_err(|e| Status::unavailable(format!("invalid node address {addr}: {e}")))?
            .tcp_nodelay(true)
            // The client end is the RECEIVER of stream batches, so these
            // windows are what let a shard's pre-floor burst flow without
            // window-update round trips (see H2_STREAM_WINDOW).
            .initial_stream_window_size(crate::H2_STREAM_WINDOW)
            .initial_connection_window_size(crate::H2_CONN_WINDOW);
        let endpoint = crate::security::apply_client_tls(endpoint, tls)
            .map_err(Status::failed_precondition)?;
        let limit = crate::http2::Keepalive::default().timeout;
        Ok(crate::http2::watching(endpoint, limit))
    }

    /// The link to a node: the cached one (a local node, or a channel
    /// dialed before), else a new channel when the network is allowed. What
    /// the shard says of rows it lacks goes to the request this clone serves,
    /// or where [`crate::rows_coming_back::OutsideARequest`] says.
    pub(crate) fn node_client(&self, addr: &str) -> Result<crate::link::NodeLink, Status> {
        if self
            .request_scope
            .as_ref()
            .is_some_and(|scope| scope.lost_target(addr))
        {
            return Err(Status::unavailable(format!(
                "{addr} stopped answering earlier in this request and is not asked again"
            )));
        }
        let link = self.link_to(addr)?;
        Ok(link.with_listener(self.listener_at(addr)))
    }

    /// Who hears the shard served at `addr`, when somebody does.
    fn listener_at(&self, addr: &str) -> Option<Listener> {
        if self.request_scope.is_none() && matches!(self.outside_a_request, Unheard) {
            return None;
        }
        let primary = self.node_addrs.iter().position(|node| node == addr);
        let shard = primary.or_else(|| {
            let replica = |held: &Option<String>| held.as_deref() == Some(addr);
            self.replica_addrs.iter().position(replica)
        })?;
        let beside = matches!(self.outside_a_request, PassedOnBesideAScope(_));
        match &self.request_scope {
            Some(scope) if !beside => Some(Listener::of_request(Arc::clone(scope), shard, addr)),
            _ => Listener::outside(&self.outside_a_request, shard, addr),
        }
    }

    /// A clone for a route outside a request whose answer cannot say that a
    /// shard lacked rows: the route fails when one does.
    pub(super) fn on_every_row(&self) -> Self {
        let mut strict = self.clone();
        strict.outside_a_request = OutsideARequest::Refused;
        strict
    }

    /// The clone a relay serves one call of its parent on: `told` keeps what
    /// the children say of rows they lack.
    pub(crate) fn passing_on(mut self, told: Arc<ToldByChildren>) -> Self {
        self.outside_a_request = PassedOn(told);
        self.result_memory = self.result_memory.of_a_relay();
        self
    }

    /// Of a clone that passes on what the children say: it still does so with a
    /// request scope, which records the children it loses.
    pub(crate) fn passing_on_beside_its_scope(mut self) -> Self {
        if let PassedOn(told) = self.outside_a_request {
            self.outside_a_request = PassedOnBesideAScope(told);
        }
        self
    }

    fn link_to(&self, addr: &str) -> Result<crate::link::NodeLink, Status> {
        #[cfg_attr(not(feature = "net"), allow(unused_mut))]
        let mut cache = self.links.lock().expect("node link cache mutex poisoned");
        if let Some(link) = cache.get(addr) {
            return Ok(link.clone());
        }
        if !self.allow_network {
            return Err(Status::failed_precondition(format!(
                "in-process coordinator has no link for {addr}; network fallback is disabled"
            )));
        }
        #[cfg(feature = "net")]
        {
            let link = crate::link::NodeLink::remote(self.connect(addr)?);
            cache.insert(addr.to_string(), link.clone());
            Ok(link)
        }
        #[cfg(not(feature = "net"))]
        {
            Err(Status::failed_precondition(format!(
                "this build has no network transport (feature `net` is off); no link for {addr}"
            )))
        }
    }
}
