//! The public product routes over the embedded index and both transports of
//! the clustered one: the answers have to be the same.

use super::*;
use pipestream_search::pb::{
    search_query, selection_query, ClusterHealthRequest, DenseExecutionMode, DensePrecisionRequest,
    DenseQualityPolicy, DenseQuery, QueryRequest, QueryResponse, SearchQuery, SearchResponse,
    SelectionQuery,
};
use pipestream_search::quality::DenseQualityProfile;

/// The product shards with one coordinator per place their vectors are
/// searched in. They resolve their own CEL columns into bitmaps.
pub(crate) struct Products<'a> {
    transports: &'a Transports,
    nodes: Vec<String>,
    built_from: pipestream_search::pb::BackendRows,
    embedded: CoordinatorServiceImpl,
    in_process: CoordinatorServiceImpl,
    external: CoordinatorServiceImpl,
    query: Vec<f32>,
    dir: dir::TestDir,
}

impl<'a> Products<'a> {
    pub(crate) async fn start(transports: &'a Transports) -> Self {
        let (analysis, _handle) = common::mock::start_mock_analysis().await;
        let dir = dir::tempdir("product");
        let mut nodes = Vec::new();
        for pair in PRODUCT_CUTS.windows(2) {
            let (address, _handle) = serve_product_filter_shard(
                (&analysis, &dir),
                (pair[0], pair[1]),
                transports.corpus[pair[0] * DIM..pair[1] * DIM].to_vec(),
                &transports.calibration.shift,
                &transports.calibration.scale,
            )
            .await;
            nodes.push(address);
        }
        let built_from = harness::sealed_backend_rows_at(&nodes).await;
        let served = |coordinator: CoordinatorServiceImpl| {
            coordinator
                .with_max_k(ROWS as u32)
                .with_bm25(Some(analysis.clone()), Default::default())
        };
        let over = |backend: &ClusteredTurboVecBackend| {
            served(product_coordinator(&nodes, backend.clone(), &built_from))
        };
        Self {
            embedded: served(CoordinatorServiceImpl::new(nodes.clone()).with_stream_search(true)),
            in_process: over(&transports.in_process),
            external: over(&transports.external),
            query: harness::unit_vectors(1, DIM, 0xC105_7E03),
            transports,
            nodes,
            built_from,
            dir,
        }
    }

    fn over(&self, backend: ClusteredTurboVecBackend) -> CoordinatorServiceImpl {
        product_coordinator(&self.nodes, backend, &self.built_from)
    }

    fn request(&self, request_id: &str) -> SearchRequest {
        SearchRequest {
            field: "vector".into(),
            embedding_model: harness::TEST_MODEL.into(),
            request_id: request_id.to_string(),
            k: K as u32,
            vector: self.query.clone(),
            ..Default::default()
        }
    }

    fn scotus_request(&self, request_id: &str) -> SearchRequest {
        SearchRequest {
            filter: r#"court == "scotus""#.to_string(),
            ..self.request(request_id)
        }
    }

    /// The answer all three coordinators give to `request`. The segments that
    /// the shards read are theirs alone: the provider has none.
    async fn search(&self, request: SearchRequest) -> SearchResponse {
        let mut embedded = search(&self.embedded, &request).await.unwrap();
        assert_ne!(std::mem::take(&mut embedded.segments_total), 0);
        embedded.segments_skipped = 0;
        for clustered in [&self.in_process, &self.external] {
            assert_eq!(search(clustered, &request).await.unwrap(), embedded);
        }
        embedded
    }

    /// The answer all three coordinators give to `request`.
    async fn hybrid(&self, request: HybridSearchRequest) {
        let embedded = hybrid(&self.embedded, &request).await;
        for clustered in [&self.in_process, &self.external] {
            let answer = hybrid(clustered, &request).await;
            assert_eq!(answer, embedded, "{}", request.request_id);
        }
    }

    pub(crate) async fn filtered_search_is_exact(&self) {
        let index = &self.transports.embedded;
        let expected = ranking(index, &self.query, K, Some(&even_rows()));
        let routed = self.search(self.scotus_request("clustered-route")).await;
        assert_eq!(routed.request_id, "clustered-route");
        let hits = routed.hits.iter();
        let hits: Vec<_> = hits
            .map(|hit| (hit.vector_id, hit.score.to_bits()))
            .collect();
        assert_eq!(hits, expected[0]);
    }

    /// A query for exact scores, through the quality profile if it has one.
    fn fp32_query(&self, quality: Option<DenseQualityPolicy>) -> QueryRequest {
        QueryRequest {
            request_id: "clustered-fp32".to_string(),
            k: 10,
            selection_k: if quality.is_some() { 0 } else { ROWS as u32 },
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Search(SearchQuery {
                    id: "dense".to_string(),
                    query: Some(search_query::Query::Dense(DenseQuery {
                        field: "vector".into(),
                        embedding_model: harness::TEST_MODEL.into(),
                        vector: self.query.clone(),
                        quality,
                        execution_mode: DenseExecutionMode::Balanced as i32,
                        precision: DensePrecisionRequest::Fp32 as i32,
                        ..Default::default()
                    })),
                })),
            }),
            profile: true,
            ..Default::default()
        }
    }

    /// Candidate ownership and exact-row ownership are deliberately separate:
    /// clustered TurboVec returns stable labels, then product shards
    /// page-local rerank their own FP32 sidecars with no provider-specific
    /// score seam.
    pub(crate) async fn fp32_rerank_and_quality_profile_agree(&self) {
        let request = self.fp32_query(None);
        let embedded = query(&self.embedded, &request).await;
        let in_process = query(&self.in_process, &request).await;
        assert_eq!(in_process.hits, embedded.hits);
        assert_eq!(query(&self.external, &request).await.hits, embedded.hits);
        assert_eq!(in_process.profile.unwrap().rerank_rows, ROWS as u64);

        let measured_product = self
            .over(self.transports.in_process.clone())
            .with_max_k(ROWS as u32)
            .with_dense_quality_profile(self.quality_profile().await);
        let policy = DenseQualityPolicy {
            target_recall_ppm: 1_000_000,
            max_candidates: ROWS as u32,
            required_profile_fingerprint: String::new(),
        };
        let measured = query(&measured_product, &self.fp32_query(Some(policy))).await;
        assert_eq!(measured.hits, embedded.hits);
        assert_eq!(
            measured.dense_quality.unwrap().profile_id,
            "clustered-held-out"
        );
    }

    async fn quality_profile(&self) -> DenseQualityProfile {
        let identity = self.transports.in_process.quality_identity().await.unwrap();
        let path = self.dir.join("clustered-quality.toml");
        std::fs::write(
            &path,
            format!(
                r#"format_version = 1
profile_id = "clustered-held-out"
embedding_model = "test-model"
corpus_generation = {}
corpus_rows = {ROWS}
dimensions = {DIM}
provider_backend = "clustered-turbovec"
scoring_fingerprint = "{}"
measured_queries = 16

[[points]]
k = 10
target_recall_ppm = 1000000
candidates = {ROWS}
"#,
                identity.topology_generation, identity.scoring_fingerprint
            ),
        )
        .unwrap();
        DenseQualityProfile::load(&path).unwrap()
    }

    pub(crate) async fn ties_and_empty_filters_agree(&self) {
        let ties = SearchRequest {
            vector: vec![0.0; DIM],
            ..self.request("clustered-public-ties")
        };
        assert_eq!(self.search(ties).await.hits.len(), K);
        let no_matches = SearchRequest {
            filter: r#"court == "nowhere""#.to_string(),
            ..self.request("clustered-no-matches")
        };
        assert!(self.search(no_matches).await.hits.is_empty());
    }

    pub(crate) async fn health_names_the_backend(&self) {
        let request = Request::new(ClusterHealthRequest {
            collection: String::new(),
        });
        let health = SearchService::cluster_health(&self.in_process, request)
            .await
            .unwrap()
            .into_inner()
            .clustered_vector
            .expect("cluster health reports the selected vector backend");
        assert_eq!(health.transport, "in-process");
        assert!(health.reachable && health.servable);
        assert_eq!(health.rows, ROWS as u64);
    }

    pub(crate) async fn collapse_and_every_fusion_agree(&self) {
        self.search(SearchRequest {
            k: 9,
            collapse_parents: true,
            ..self.request("clustered-collapse")
        })
        .await;
        for mode in [
            FusionMode::GlobalRank,
            FusionMode::TwoLevel,
            FusionMode::Cascade,
            FusionMode::ScoreBlend,
            FusionMode::Decomposed,
        ] {
            self.hybrid(HybridSearchRequest {
                field: "vector".into(),
                embedding_model: harness::TEST_MODEL.into(),
                request_id: format!("clustered-hybrid-{mode:?}"),
                text: "opinion".to_string(),
                vector: self.query.clone(),
                k: 9,
                filter: r#"court == "scotus""#.to_string(),
                legs: Some(HybridLegOptions {
                    fusion_mode: mode as i32,
                    leg_k: K as u32,
                    vector_weight: Some(1.0),
                    bm25_weight: Some(1.0),
                    rrf_k: K as f32,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await;
        }
    }

    pub(crate) async fn refusals_agree(&self) {
        let unknown = SearchRequest {
            filter: r#"kourt == "scotus""#.to_string(),
            ..self.request("clustered-unknown-column")
        };
        let unknown = search(&self.external, &unknown).await.unwrap_err();
        assert_eq!(unknown.code(), tonic::Code::InvalidArgument);
        assert!(unknown.message().contains("kourt"));

        // No shard sees a clustered read, so the product coordinator checks
        // the query vector's model against the collection's embedding itself.
        for (transport, coordinator) in [
            ("in-process", &self.in_process),
            ("external", &self.external),
        ] {
            let request = self.scotus_request("clustered-wrong-model");
            model_refusals::refuses_other_models(transport, coordinator, request, &self.query)
                .await;
        }

        let invalid = SearchRequest {
            vector: vec![f32::NAN; DIM],
            ..self.request("clustered-nan")
        };
        let embedded = search(&self.embedded, &invalid).await.unwrap_err();
        for clustered in [&self.in_process, &self.external] {
            let refused = search(clustered, &invalid).await.unwrap_err();
            assert_eq!(refused.code(), embedded.code());
        }
    }

    pub(crate) async fn a_dead_backend_fails_alike(&self) {
        let dead = NodeTable::new(vec![ShardConfig::new("http://127.0.0.1:1")]);
        let (in_process, external) = both_transports(dead).await;
        let request = self.request("clustered-dead");
        let local = search(&self.over(in_process), &request).await.unwrap_err();
        let remote = search(&self.over(external), &request).await.unwrap_err();
        assert_eq!(local.code(), tonic::Code::Aborted);
        assert_eq!(remote.code(), local.code());
        assert_eq!(remote.message(), local.message());
    }
}

async fn search(
    coordinator: &CoordinatorServiceImpl,
    request: &SearchRequest,
) -> Result<SearchResponse, tonic::Status> {
    SearchService::search(coordinator, Request::new(request.clone()))
        .await
        .map(tonic::Response::into_inner)
}

async fn query(coordinator: &CoordinatorServiceImpl, request: &QueryRequest) -> QueryResponse {
    SearchService::query(coordinator, Request::new(request.clone()))
        .await
        .unwrap()
        .into_inner()
}

async fn hybrid(
    coordinator: &CoordinatorServiceImpl,
    request: &HybridSearchRequest,
) -> pipestream_search::pb::HybridSearchResponse {
    SearchService::hybrid_search(coordinator, Request::new(request.clone()))
        .await
        .unwrap()
        .into_inner()
}
