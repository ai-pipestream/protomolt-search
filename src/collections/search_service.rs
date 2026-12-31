//! The `SearchService` impl over a [`CollectionSet`], generated so the
//! `async_trait` attribute sees every method.

use super::*;
use crate::coordinator::UnansweredFreeze;

/// What a member answered, before the caller's access is checked once more.
/// Whatever the answer leaves in force on the member starts to outlive the
/// call only when it is handed over.
trait MemberAnswer<T> {
    fn hand_over(self) -> Response<T>;
}

impl<T> MemberAnswer<T> for Response<T> {
    fn hand_over(self) -> Response<T> {
        self
    }
}

impl MemberAnswer<FreezeTopologyWritesResponse> for UnansweredFreeze {
    fn hand_over(self) -> Response<FreezeTopologyWritesResponse> {
        UnansweredFreeze::hand_over(self)
    }
}

/// Ask the member: through its public method, or through the named one when
/// the answer has to be handed over.
macro_rules! ask_member {
    ($target:ident, $request:ident, $name:ident) => {
        SearchService::$name(&$target, $request).await
    };
    ($target:ident, $request:ident, $name:ident, $unanswered:ident) => {
        $target.$unanswered($request).await
    };
}

/// The `SearchService` impl, produced by one macro so the `async_trait`
/// attribute sees every method: each unary request goes to the member
/// its `collection` names, with the resolved name written on it so the
/// member's own admission check sees the same answer. `through` names the
/// member's method for an answer that has to be handed over.
macro_rules! search_service_over_collections {
    ($( $name:ident [$action:ident] $(through $unanswered:ident)? : $req:ty => $resp:ty ),* $(,)?) => {
        #[tonic::async_trait]
        impl SearchService for CollectionSet {
            type QueryStreamStream =
                Guarded<DisclosedQueryStream<AuthorizedStream<<CoordinatorServiceImpl as SearchService>::QueryStreamStream>>>;

            $(
                async fn $name(
                    &self,
                    mut request: Request<$req>,
                ) -> Result<Response<$resp>, Status> {
                    let started = std::time::Instant::now();
                    let principal = self.authenticate(&request)?;
                    let (name, target, access) = self.resolve_authorized(principal.as_ref(), &request.get_ref().collection, AccessAction::$action)?;
                    let error_scope = ErrorScope::new(access.as_ref().map(|p| p.decision()));
                    let target = target.for_access(access.as_ref().map(|p| p.decision()), stringify!($name))
                        .map_err(|error| error_scope.status(error))?;
                    let _permit =
                        Self::admit_under(principal.as_ref(), &request, target.coordinator_max_k())
                            .map_err(|error| error_scope.status(error))?;
                    let target = Self::scope_principal(target, principal.as_ref());
                    request.get_mut().collection = name.clone();
                    let k = request.get_ref().reported_k();
                    let who = principal.as_ref().map(|p| p.name.clone()).unwrap_or_default();
                    if let Some(access) = &access { request.extensions_mut().insert(access.decision().clone()); }
                    let out = ask_member!(target, request, $name $(, $unanswered)?);
                    let out = match &access { Some(access) => access.check().and(out), None => out };
                    let out: Result<Response<$resp>, Status> = out.map(MemberAnswer::hand_over);
                    self.record(
                        stringify!($name),
                        &name,
                        k,
                        who,
                        started,
                        out.as_ref()
                            .map(|r| RecentFields::figures(r.get_ref()))
                            .map_err(Status::code),
                    );
                    out.map_err(|error| error_scope.status(error))
                }
            )*

            async fn query_stream(
                &self,
                mut request: Request<QueryStreamRequest>,
            ) -> Result<Response<Self::QueryStreamStream>, Status> {
                let started = std::time::Instant::now();
                let principal = self.authenticate(&request)?;
                let (name, target, access) = self.resolve_authorized(principal.as_ref(), &request.get_ref().collection, AccessAction::Search)?;
                let error_scope = ErrorScope::new(access.as_ref().map(|p| p.decision()));
                let target = target.for_access(access.as_ref().map(|p| p.decision()), "query_stream")
                    .map_err(|error| error_scope.status(error))?;
                let permit = Self::admit_under(principal.as_ref(), &request, target.coordinator_max_k())
                    .map_err(|error| error_scope.status(error))?;
                let target = Self::scope_principal(target, principal.as_ref());
                request.get_mut().collection = name.clone();
                let k = request.get_ref().reported_k();
                let who = principal.as_ref().map(|p| p.name.clone()).unwrap_or_default();
                if let Some(access) = &access { request.extensions_mut().insert(access.decision().clone()); }
                let response = SearchService::query_stream(&target, request).await;
                let response = match &access { Some(access) => access.check().and(response), None => response };
                self.record(
                    "query_stream",
                    &name,
                    k,
                    who,
                    started,
                    response
                        .as_ref()
                        .map(|_| crate::diagnostics::RecentFigures::default())
                        .map_err(Status::code),
                );
                let response = response.map_err(|error| error_scope.status(error))?;
                Ok(response.map(|stream| Guarded::new(DisclosedQueryStream::new(
                    AuthorizedStream::new(stream, access), error_scope), permit)))
            }

            async fn routed_ingest_mapped(
                &self,
                request: Request<Streaming<RoutedIngestMappedRequest>>,
            ) -> Result<Response<RoutedIngestMappedResponse>, Status> {
                let (_permit, principal) = self.admit(&request)?;
                let until = crate::coordinator::ingest::answers_by(crate::relay::grpc_timeout(request.metadata()));
                let mut inbound = MeteredIngest::new(request.into_inner(), principal.clone());
                let mut bind = CoordinatorServiceImpl::routed_bind(&mut inbound).await?;
                let (name, target, access) = self.resolve_authorized(principal.as_ref(), &bind.collection, AccessAction::Ingest)?;
                let target = target.clone();
                bind.collection = name;
                let inbound = AuthorizedStream::new(inbound, access.clone());
                let response = target.routed_ingest_mapped_by(until, bind, inbound).await;
                if let Some(access) = &access { access.check()?; }
                response.map(Response::new)
            }

            async fn cluster_health(
                &self,
                mut request: Request<ClusterHealthRequest>,
            ) -> Result<Response<ClusterHealthResponse>, Status> {
                let (_permit, principal) = self.admit(&request)?;
                let requested = request.get_ref().collection.clone();
                // An unnamed health request on a named set lists every
                // collection separately; counts are never summed across them.
                if requested.is_empty() && self.members.unnamed.is_none() {
                    let mut collections = Vec::with_capacity(self.members.named.len());
                    let mut decisions = Vec::new();
                    for (name, member) in &self.members.named {
                        let access = match self.authorize(principal.as_ref(), name, AccessAction::Admin) {
                            Ok(access) => access,
                            Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
                            Err(error) => return Err(error),
                        };
                        decisions.push(access);
                        let health = SearchService::cluster_health(
                            member,
                            Request::new(ClusterHealthRequest {
                                collection: name.clone(),
                            }),
                        )
                        .await;
                        if let Some(access) = decisions.last().and_then(Option::as_ref) { access.check()?; }
                        let health = health?.into_inner();
                        collections.push(CollectionHealth {
                            name: name.clone(),
                            health: Some(health),
                        });
                    }
                    if principal.is_some() && collections.is_empty() {
                        return Err(Status::permission_denied("no authorized collections"));
                    }
                    for access in decisions.iter().flatten() { access.check()?; }
                    // The enum's numbers rise with severity.
                    let status = collections
                        .iter()
                        .filter_map(|collection| collection.health.as_ref())
                        .map(|health| health.status)
                        .max()
                        .unwrap_or(crate::pb::HealthStatus::Ok as i32);
                    return Ok(Response::new(ClusterHealthResponse {
                        targets: Vec::new(),
                        clustered_vector: None,
                        collections,
                        provider_mismatch: String::new(),
                        topology_generation: 0,
                        status,
                    }));
                }
                let (name, target, access) = self.resolve_authorized(principal.as_ref(), &requested, AccessAction::Admin)?;
                let target = target.clone();
                request.get_mut().collection = name;
                let response = SearchService::cluster_health(&target, request).await;
                if let Some(access) = &access { access.check()?; }
                response
            }

            async fn list_collections(
                &self,
                request: Request<ListCollectionsRequest>,
            ) -> Result<Response<ListCollectionsResponse>, Status> {
                let (_permit, principal) = self.admit(&request)?;
                if let Some(unnamed) = &self.members.unnamed {
                    let access = self.authorize_summary(principal.as_ref(), "")?;
                    let summary = Self::scoped_collection_summary(
                        unnamed,
                        principal.as_ref(),
                        access.as_ref(),
                        &[],
                    )
                    .await?;
                    return Ok(Response::new(ListCollectionsResponse {
                        collections: vec![summary],
                    }));
                }
                let (names, decisions) = self.authorized_collection_names(principal.as_ref())?;
                if principal.is_some() && names.is_empty() {
                    return Err(Status::permission_denied("no authorized collections"));
                }
                let mut collections = Vec::with_capacity(names.len());
                for (name, access) in names.into_iter().zip(&decisions) {
                    let mut summary = Self::scoped_collection_summary(
                        &self.members.named[&name],
                        principal.as_ref(),
                        access.as_ref(),
                        &decisions,
                    )
                    .await?;
                    summary.name = name;
                    collections.push(summary);
                }
                for access in decisions.iter().flatten() {
                    let error_scope = ErrorScope::new(Some(access.decision()));
                    access.check().map_err(|error| error_scope.status(error))?;
                }
                Ok(Response::new(ListCollectionsResponse { collections }))
            }

            async fn health_summary(
                &self,
                request: Request<HealthSummaryRequest>,
            ) -> Result<Response<HealthSummaryResponse>, Status> {
                let (_permit, principal) = self.admit(&request)?;
                let requested = request.get_ref().collection.clone();
                if self.members.unnamed.is_some() {
                    return self
                        .member_health_summary(principal.as_ref(), &requested, Vec::new(), &[])
                        .await;
                }
                let (collections, decisions) =
                    self.authorized_collection_names(principal.as_ref())?;
                if requested.is_empty() {
                    if principal.is_some() && collections.is_empty() {
                        return Err(Status::permission_denied("no authorized collections"));
                    }
                    let Some(default) = self
                        .members
                        .default
                        .clone()
                        .filter(|d| collections.contains(d))
                    else {
                        for access in decisions.iter().flatten() {
                            access.check()?;
                        }
                        return Ok(Response::new(HealthSummaryResponse {
                            collections,
                            ..Default::default()
                        }));
                    };
                    return self
                        .member_health_summary(
                            principal.as_ref(),
                            &default,
                            collections,
                            &decisions,
                        )
                        .await;
                }
                self.member_health_summary(principal.as_ref(), &requested, collections, &decisions)
                    .await
            }
        }
    };
}

search_service_over_collections! {
    search [Search]: SearchRequest => SearchResponse,
    bm25_search [Search]: Bm25SearchRequest => Bm25SearchResponse,
    phrase_search [Search]: PhraseSearchRequest => Bm25SearchResponse,
    hybrid_search [Search]: HybridSearchRequest => HybridSearchResponse,
    broadcast_vector_backend [Admin]: BroadcastVectorBackendRequest => BroadcastVectorBackendResponse,
    variant_search [Search]: VariantSearchRequest => VariantSearchResponse,
    query [Search]: QueryRequest => QueryResponse,
    plan_index [Admin]: PlanIndexRequest => PlanIndexResponse,
    describe_schema [Admin]: DescribeSchemaRequest => DescribeSchemaResponse,
    freeze_topology_writes [Admin] through freeze_unanswered: FreezeTopologyWritesRequest => FreezeTopologyWritesResponse,
    publish_topology [Admin]: PublishTopologyRequest => PublishTopologyResponse,
    abort_topology_cutover [Admin]: AbortTopologyCutoverRequest => AbortTopologyCutoverResponse,
    aggregate [Search]: AggregateRequest => AggregateResponse,
    suggest [Search]: SuggestRequest => SuggestResponse,
    plan_placement [Admin]: PlanPlacementRequest => PlanPlacementResponse,
    term_suggest [Search]: TermSuggestRequest => TermSuggestResponse,
    optimize_dense_policy [Admin]: OptimizeDensePolicyRequest => OptimizeDensePolicyResponse,
    preview_documents [Search]: PreviewDocumentsRequest => PreviewDocumentsResponse,
}
