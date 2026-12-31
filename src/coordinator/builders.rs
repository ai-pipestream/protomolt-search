//! Coordinator construction and configuration methods.

mod knobs;
mod query_text;

use super::*;

/// A coordinator's count of membership ID decodes. Only the builders make
/// one and it has no `Default`, so a clone always shares its owner's count;
/// a copy counts elsewhere only if handed another coordinator's.
#[derive(Clone)]
pub(super) struct IdDecodes(Arc<AtomicU64>);

impl IdDecodes {
    pub(super) fn shared(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.0)
    }

    pub(super) fn get(&self) -> u64 {
        self.0.load(AtomicOrdering::Relaxed)
    }
}

impl CoordinatorServiceImpl {
    /// A coordinator over the given shard nodes (fan-out order = shard
    /// index for merge tie-breaks).
    pub fn new(node_addrs: Vec<String>) -> Self {
        let stats_cache = Arc::new(crate::stats_cache::StatsCache::new(node_addrs.len()));
        Self {
            node_addrs,
            collection: String::new(),
            cursor_signer: Arc::new(crate::query_cursor::CursorSigner::default()),
            client_tls: None,
            udp_hmac_key: None,
            replica_addrs: Vec::new(),
            analysis_addr: None,
            bm25_params: Bm25Params::default(),
            limits: FanoutLimits::default(),
            allow_partial_results: false,
            request_scope: None,
            outside_a_request: Default::default(),
            health: Arc::new(health_ledger::HealthLedger::default()),
            stream_search: STREAM_SEARCH_BY_DEFAULT,
            stream_hnsw: STREAM_HNSW_BY_DEFAULT,
            stream_seed_pass: false,
            bm25_stream: BM25_STREAM_BY_DEFAULT,
            knobs: knobs::defaults(),
            max_rerank_bytes: DEFAULT_MAX_RERANK_BYTES,
            result_memory: Default::default(),
            links: Arc::new(Mutex::new(HashMap::new())),
            allow_network: true,
            floor_socket: Arc::new(std::sync::OnceLock::new()),
            floor_targets: Arc::new(Mutex::new(HashMap::new())),
            shard_vector_rows: Arc::new(Mutex::new(HashMap::new())),
            stats_cache,
            ruled_out: None,
            unheard: None,
            prefix_lookups: Default::default(),
            asks_every_shard: false,
            late_versions: Default::default(),
            document_visibility: None,
            field_permissions: None,
            query_read_versions: None,
            reads_at_pin: false,
            scans_under_claims: false,
            backends_at_pin: None,
            last_looks: Arc::default(),
            vector_read_field: None,
            vector_read_model: None,
            #[cfg(feature = "net")]
            clustered_vectors: None,
            clustered_vector_field: String::new(),
            #[cfg(feature = "net")]
            clustered_built_from: Default::default(),
            clustered_embedding: None,
            dense_quality_profile: None,
            synonyms: None,
            dense_execution_policy: Default::default(),
            topology_generation: 0,
            hash_ranges: Vec::new(),
            slot_offsets: Vec::new(),
            placement_codes: Vec::new(),
            placement: None,
            derived: None,
            live_topology: None,
            topology_watch: Arc::new(watch::channel(0).0),
            write_gate: Arc::new(tokio::sync::RwLock::new(())),
            cutover_guard: Arc::new(Mutex::new(None)),
            cutover_pending: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            membership_id_decodes: IdDecodes(Arc::new(AtomicU64::new(0))),
            phrase_index: None,
            query_progress: None,
            surface_lexicon: None,
            field_surface_lexicons: None,
            spellchecker: None,
            field_spellcheckers: None,
            one_pass_query: None,
            query_clock: Arc::new(std::time::SystemTime::now),
            rerank_spec: None,
        }
    }

    /// A coordinator over nodes living in this process, reached through
    /// [`crate::link::NodeLink::local`]: no network fallback, no UDP lane.
    pub fn with_local_nodes(nodes: Vec<Arc<crate::node::NodeServiceImpl>>) -> Self {
        let node_addrs: Vec<String> = (0..nodes.len())
            .map(|shard| format!("in-process://shard-{shard}"))
            .collect();
        let links = node_addrs
            .iter()
            .cloned()
            .zip(nodes.into_iter().map(crate::link::NodeLink::local))
            .collect::<HashMap<_, _>>();
        let mut coordinator = Self::new(node_addrs);
        coordinator.links = Arc::new(Mutex::new(links));
        coordinator.allow_network = false;
        coordinator
    }

    /// Reach the node at `addr` through `link` instead of dialing it.
    pub fn with_link(self, addr: &str, link: crate::link::NodeLink) -> Self {
        self.links
            .lock()
            .expect("node link cache mutex poisoned")
            .insert(addr.to_string(), link);
        self
    }

    /// Serve single dense leaves over the streaming protocol: shards emit
    /// above the relayed floor and this coordinator holds the only top-k.
    /// An exhaustive scan returns the rows of the unary fan-out: the modes
    /// differ there in where pruning happens, not in what they return. A
    /// search that walks an HNSW graph can return slightly different rows,
    /// because its shards widen their walks together. A plan that needs a
    /// unary-only technique still runs unary and says why
    /// (`DenseExecutionOutcome.unary_reason`). On unless turned off here, as in
    /// the serving binary (`--stream-search`).
    pub fn with_stream_search(mut self, on: bool) -> Self {
        self.stream_search = on;
        self
    }

    /// Whether `with_stream_search` covers searches that walk an HNSW graph.
    /// Off, they get one answer per shard and say why
    /// (`DENSE_UNARY_REASON_HNSW_WALK`). The builder, the serving binary and
    /// the embedded engine all start from [`STREAM_HNSW_BY_DEFAULT`].
    pub fn with_stream_hnsw(mut self, on: bool) -> Self {
        self.stream_hnsw = on;
        self
    }

    /// Measure the cap of a streamed `SEEDED_CAP` search by a seed pass
    /// before the streams open, rather than from the rows of their first
    /// beams (`StreamWidenOffer.first_depth`). Off unless turned on here;
    /// a fleet with a node that predates first depths takes the seed pass
    /// on its own for a while (`health_ledger::SEED_PASS_AFTER_REFUSAL`).
    pub fn with_stream_seed_pass(mut self, on: bool) -> Self {
        self.stream_seed_pass = on;
        self
    }

    /// Serve flat `Bm25Search` over the `Bm25QueryStream` floor relay:
    /// shards publish their running k-th best, this coordinator relays
    /// the fleet maximum back, and block-max turns each raise into
    /// blocks never read. Results are identical to the unary fan-out.
    pub fn with_bm25_stream(mut self, on: bool) -> Self {
        self.bm25_stream = on;
        self
    }

    /// Set the hard cap on client-facing `k` (also the depth a request
    /// omitting `k` runs at). Zero is rejected at config parse time, so
    /// this takes the already-validated value.
    pub fn with_max_k(mut self, max_k: u32) -> Self {
        self.rebuild_knobs(
            max_k,
            self.knobs.hedge_delay(),
            self.knobs.shard_pruning(),
            self.knobs.signal_batch(),
        );
        self.refresh_fixed_knobs();
        self
    }

    /// Candidate ids per rescore call for a boolean group's clauses
    /// ([`DEFAULT_SIGNAL_BATCH`]). Zero is rejected at config parse
    /// time. Live afterwards as the `signal_batch` knob; `max_k` is the
    /// earlier behavior for an A/B.
    pub fn with_signal_batch(mut self, batch: u32) -> Self {
        self.rebuild_knobs(
            self.knobs.max_k(),
            self.knobs.hedge_delay(),
            self.knobs.shard_pruning(),
            batch,
        );
        self.refresh_fixed_knobs();
        self
    }

    /// Ids per rescore call, live.
    pub fn signal_batch(&self) -> usize {
        self.knobs.signal_batch().max(1) as usize
    }

    /// Whether filtered requests skip shards excluded by their placement leaf;
    /// `false` disables pruning for A/B comparison without changing results.
    pub fn with_shard_pruning(mut self, enabled: bool) -> Self {
        self.rebuild_knobs(
            self.knobs.max_k(),
            self.knobs.hedge_delay(),
            enabled,
            self.knobs.signal_batch(),
        );
        self.refresh_fixed_knobs();
        self
    }

    pub fn with_max_rerank_bytes(mut self, bytes: u64) -> Self {
        self.max_rerank_bytes = bytes;
        self
    }

    /// Draw on `memory` for the document identities and texts that streamed
    /// searches hold. The coordinators of one process share one.
    pub fn with_result_memory(mut self, memory: ResultMemory) -> Self {
        self.result_memory = memory;
        self.refresh_fixed_knobs();
        self
    }

    /// Resolve a request's `k` against the configured cap. Proto3 makes
    /// an omitted field 0, so 0 selects `max_k` (the documented sentinel
    /// idiom here, like `rbo_p`); anything above the cap is refused with
    /// both numbers named rather than silently clamped.
    pub(crate) fn resolve_k(&self, requested: u32) -> Result<u32, Status> {
        self.knobs.resolve_k(requested)
    }

    /// Configure the BM25 path: lexical analyzer for query analysis and
    /// the scoring parameters every shard is told to use.
    pub fn with_bm25(mut self, analysis_addr: Option<String>, params: Bm25Params) -> Self {
        self.analysis_addr = analysis_addr;
        self.bm25_params = params;
        self
    }

    /// Whether this coordinator has a backend to analyze query text with.
    pub(crate) fn has_analysis_backend(&self) -> bool {
        self.analysis_addr.is_some()
    }

    /// Attach the same immutable phrase vocabulary used by every shard.
    pub fn with_phrase_index(
        mut self,
        phrase_index: Option<Arc<crate::phrases::PhraseIndex>>,
    ) -> Self {
        self.phrase_index = phrase_index;
        self
    }

    /// Allow partial results for a request that does not say what it gets
    /// when a shard cannot answer. A coordinator built here is strict until
    /// told otherwise; the serving configuration turns this on
    /// (`allow_partial_results`, default true).
    pub fn with_allow_partial_results(mut self, allow: bool) -> Self {
        self.allow_partial_results = allow;
        self.refresh_fixed_knobs();
        self
    }

    /// Configure the safety timeouts and hedging.
    pub fn with_limits(mut self, limits: FanoutLimits) -> Self {
        self.limits = limits;
        self.rebuild_knobs(
            self.knobs.max_k(),
            limits.hedge_delay,
            self.knobs.shard_pruning(),
            self.knobs.signal_batch(),
        );
        self.refresh_fixed_knobs();
        self
    }

    /// Configure replica addresses (one optional entry per shard, same
    /// order as the node list). A replica must serve identical data —
    /// searches are exact, so either copy returns identical results.
    pub fn with_replicas(mut self, replica_addrs: Vec<Option<String>>) -> Self {
        self.replica_addrs = replica_addrs;
        self
    }

    /// Route vector work through one distributed TurboVec collection read
    /// as `vector_field`. The backend itself owns its only global heap and
    /// shard completion.
    #[cfg(feature = "net")]
    ///
    /// `embedding` is the embedding the collection's vectors came from. No
    /// shard of this coordinator sees a clustered read, so the coordinator
    /// itself refuses a read whose `embedding_model` is missing or differs,
    /// as a node does for its own vectors.
    ///
    /// `built_from` is what the collection was built from. A shard it does
    /// not name, or that holds other rows by now, is left out of every read
    /// of the collection.
    pub fn with_clustered_turbovec(
        mut self,
        backend: ClusteredTurboVecBackend,
        vector_field: &str,
        embedding: crate::pb::VectorEmbedding,
        built_from: crate::pb::BackendRows,
    ) -> Self {
        self.clustered_vectors = Some(backend);
        self.clustered_built_from = Arc::new(built_from);
        self.clustered_vector_field = vector_field.to_string();
        self.clustered_embedding = Some(embedding);
        self
    }

    /// Install the synonym table.
    pub fn with_synonyms(mut self, table: crate::synonyms::SynonymTable) -> Self {
        self.synonyms = Some(Arc::new(table));
        self
    }

    /// Install a memory-mapped stem-to-surface lexicon so
    /// `SearchService.Suggest` on stemmed fields returns true surface completions.
    pub fn with_surface_lexicon(
        mut self,
        lexicon: Arc<crate::turbo_bridge::query_plan::SharedSurfaceLexicon>,
    ) -> Self {
        self.surface_lexicon = Some(lexicon);
        self
    }

    /// Install a field-scoped stem-to-surface lexicon consulted when
    /// `SearchService.Suggest` targets `field`.
    pub fn with_field_surface_lexicon(
        mut self,
        field: impl Into<String>,
        lexicon: Arc<crate::turbo_bridge::query_plan::SharedSurfaceLexicon>,
    ) -> Self {
        Arc::make_mut(
            self.field_surface_lexicons
                .get_or_insert_with(Default::default),
        )
        .insert(field.into(), lexicon);
        self
    }

    /// Install a contextual bigram spellchecker consulted by `SearchService.TermSuggest`.
    pub fn with_spellchecker(mut self, spellchecker: Arc<turbo_client::QuerySpellchecker>) -> Self {
        self.spellchecker = Some(spellchecker);
        self
    }

    /// Install a field-scoped contextual bigram spellchecker consulted when
    /// `SearchService.TermSuggest` targets `field`.
    pub fn with_field_spellchecker(
        mut self,
        field: impl Into<String>,
        spellchecker: Arc<turbo_client::QuerySpellchecker>,
    ) -> Self {
        Arc::make_mut(
            self.field_spellcheckers
                .get_or_insert_with(Default::default),
        )
        .insert(field.into(), spellchecker);
        self
    }

    /// Install a Stage-2 calibrated `RerankAndHighlight` policy applied to dense
    /// and hybrid shortlists.
    pub fn with_rerank_spec(mut self, spec: crate::turbo_bridge::rerank::RerankSpec) -> Self {
        self.rerank_spec = Some(Arc::new(spec));
        self
    }

    pub(crate) fn rerank_spec(&self) -> Option<&crate::turbo_bridge::rerank::RerankSpec> {
        self.rerank_spec.as_deref()
    }

    pub fn with_dense_quality_profile(
        mut self,
        profile: crate::quality::DenseQualityProfile,
    ) -> Self {
        self.dense_quality_profile = Some(Arc::new(profile));
        self
    }

    pub fn with_dense_execution_policy(
        mut self,
        policy: crate::dense_policy::DenseExecutionPolicy,
    ) -> Self {
        self.dense_execution_policy =
            Arc::new(crate::dense_policy::PolicySlot::new(Some(policy), None));
        self.refresh_fixed_knobs();
        self
    }

    /// Serve `policy` and install what `OptimizeDensePolicy` measures at
    /// `path`. The server binary always passes the policy it loaded from
    /// `path`; `None` is an embedding caller's empty slot.
    pub fn with_dense_execution_policy_at(
        mut self,
        path: std::path::PathBuf,
        policy: Option<crate::dense_policy::DenseExecutionPolicy>,
    ) -> Self {
        self.dense_execution_policy =
            Arc::new(crate::dense_policy::PolicySlot::new(policy, Some(path)));
        self.refresh_fixed_knobs();
        self
    }

    /// Install the compiled derived-column declaration from the shard map's
    /// `[[derived]]` table.
    pub fn with_derived(mut self, derived: Option<Arc<crate::derived::Declaration>>) -> Self {
        self.derived = derived;
        self
    }

    /// The declaration this coordinator routes and scopes with.
    pub fn derived(&self) -> Option<&Arc<crate::derived::Declaration>> {
        self.derived.as_ref()
    }

    pub fn with_topology_generation(mut self, generation: u64) -> Self {
        self.topology_generation = generation;
        self
    }

    /// Supply a host-managed cursor signing key. Hosts sharing a key still need
    /// identical request, authorization and routing contexts to resume a token.
    /// Without this option the key is random and lost when the coordinator drops.
    pub fn with_cursor_signing_key(mut self, key: [u8; 32]) -> Self {
        self.cursor_signer = Arc::new(crate::query_cursor::CursorSigner::from_key(key));
        self
    }

    /// Name the collection this coordinator serves.
    pub fn with_collection(mut self, name: &str) -> Self {
        self.collection = name.to_string();
        self
    }

    /// The collection this coordinator serves; empty for the unnamed
    /// single dataset.
    pub fn collection(&self) -> &str {
        &self.collection
    }

    /// TLS material for every channel this coordinator opens to a shard.
    pub fn with_client_tls(mut self, tls: crate::security::ClientTls) -> Self {
        self.client_tls = Some(tls);
        self
    }

    /// Key that signs this coordinator's UDP floor and cancel datagrams.
    pub fn with_udp_hmac_key(mut self, key: crate::security::UdpKey) -> Self {
        self.udp_hmac_key = Some(key);
        self
    }

    /// Configured UDP datagram signing key; relays sign parent-facing lanes
    /// with the same key.
    #[cfg(feature = "net")]
    pub(crate) fn udp_key(&self) -> Option<&crate::security::UdpKey> {
        self.udp_hmac_key.as_ref()
    }

    /// Build the tonic server for this service with explicit message size
    /// limits (see [`crate::MAX_MESSAGE_BYTES`]).
    pub fn into_server(self, max_message_bytes: usize) -> SearchServiceServer<Self> {
        SearchServiceServer::new(self)
            .max_decoding_message_size(max_message_bytes)
            .max_encoding_message_size(max_message_bytes)
    }
}
