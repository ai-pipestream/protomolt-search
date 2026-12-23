//! The search surface over named collections: membership, routing by
//! name, principals and quotas, and the recent-request ring.

use super::*;

/// The public search surface over one or more collections.
#[derive(Clone)]
pub struct CollectionSet {
    pub(super) members: Members<CoordinatorServiceImpl>,
    /// Bearer principals; `None` serves anonymous
    /// callers with no quotas.
    pub(super) principals: Option<Arc<Principals>>,
    /// The recent-request ring the diagnostics service reads.
    pub(super) ring: Arc<crate::diagnostics::RecentRing>,
}

impl CollectionSet {
    /// One unnamed dataset: the shape every pre-collection deployment has.
    pub fn single(coordinator: CoordinatorServiceImpl) -> Self {
        CollectionSet {
            members: Members::single(coordinator),
            principals: None,
            ring: Arc::new(crate::diagnostics::RecentRing::default()),
        }
    }

    /// Require a bearer token on every public call and apply each
    /// principal's quotas.
    pub fn with_principals(mut self, principals: Arc<Principals>) -> Self {
        self.principals = Some(principals);
        self
    }

    /// Authenticate a request: its principal, or `None` when no
    /// principals are configured (anonymous service).
    pub(super) fn authenticate<T>(
        &self,
        request: &Request<T>,
    ) -> Result<Option<Arc<Principal>>, Status> {
        match &self.principals {
            Some(principals) => principals.authenticate(request.metadata()).map(Some),
            None => Ok(None),
        }
    }

    pub(super) fn authorize(
        &self,
        principal: Option<&Arc<Principal>>,
        collection: &str,
        action: AccessAction,
    ) -> Result<Option<AccessPermit>, Status> {
        match principal {
            Some(principal) => self
                .principals
                .as_ref()
                .expect("authenticated above")
                .authorize(principal, collection, action)
                .map(Some)
                .map_err(crate::error_disclosure::authorization_status),
            None => Ok(None),
        }
    }

    pub(super) fn resolve_authorized<'a>(
        &'a self,
        principal: Option<&Arc<Principal>>,
        collection: &str,
        action: AccessAction,
    ) -> Result<(String, &'a CoordinatorServiceImpl, Option<AccessPermit>), Status> {
        let (name, target) = self.members.resolve(collection).map_err(|error| {
            if principal.is_some() {
                crate::error_disclosure::authorization_status(Status::permission_denied(
                    "operation is not authorized for this collection",
                ))
            } else {
                error
            }
        })?;
        let permit = self.authorize(principal, &name, action)?;
        Ok((name, target, permit))
    }

    /// Authorize a read-only summary for a principal holding either `Search`
    /// or `Admin` on `collection`.
    pub(super) fn authorize_summary(
        &self,
        principal: Option<&Arc<Principal>>,
        collection: &str,
    ) -> Result<Option<AccessPermit>, Status> {
        match self.authorize(principal, collection, AccessAction::Search) {
            Err(error) if error.code() == tonic::Code::PermissionDenied => {
                self.authorize(principal, collection, AccessAction::Admin)
            }
            other => other,
        }
    }

    pub(super) fn resolve_summary_authorized<'a>(
        &'a self,
        principal: Option<&Arc<Principal>>,
        collection: &str,
    ) -> Result<(String, &'a CoordinatorServiceImpl, Option<AccessPermit>), Status> {
        let (name, target) = self.members.resolve(collection).map_err(|error| {
            if principal.is_some() {
                crate::error_disclosure::authorization_status(Status::permission_denied(
                    "operation is not authorized for this collection",
                ))
            } else {
                error
            }
        })?;
        let permit = self.authorize_summary(principal, &name)?;
        Ok((name, target, permit))
    }

    pub(super) fn authorized_collection_names(
        &self,
        principal: Option<&Arc<Principal>>,
    ) -> Result<(Vec<String>, Vec<Option<AccessPermit>>), Status> {
        let mut names = Vec::with_capacity(self.members.named.len());
        let mut decisions = Vec::with_capacity(self.members.named.len());
        for name in self.members.named.keys() {
            match self.authorize_summary(principal, name) {
                Ok(access) => {
                    names.push(name.clone());
                    decisions.push(access);
                }
                Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
                Err(error) => return Err(error),
            }
        }
        Ok((names, decisions))
    }

    pub(super) async fn member_health_summary(
        &self,
        principal: Option<&Arc<Principal>>,
        requested: &str,
        collections: Vec<String>,
        decisions: &[Option<AccessPermit>],
    ) -> Result<Response<HealthSummaryResponse>, Status> {
        let (name, target, access) = match self.resolve_summary_authorized(principal, requested) {
            Ok(resolved) => resolved,
            Err(error) => {
                for decision in decisions.iter().flatten() {
                    decision.check()?;
                }
                return Err(error);
            }
        };
        let error_scope = ErrorScope::new(access.as_ref().map(AccessPermit::decision));
        let scoped = target
            .for_access(
                access.as_ref().map(AccessPermit::decision),
                "health_summary",
            )
            .map(|scoped| Self::scope_principal(scoped, principal));
        let out = match scoped {
            Ok(scoped) => {
                let req = Request::new(HealthSummaryRequest { collection: name });
                SearchService::health_summary(&scoped, req).await
            }
            Err(error) => Err(error),
        };
        let checks = access
            .iter()
            .chain(decisions.iter().flatten())
            .try_for_each(AccessPermit::check);
        let mut summary = checks
            .and(out)
            .map_err(|error| error_scope.status(error))?
            .into_inner();
        summary.collections = collections;
        Ok(Response::new(summary))
    }

    /// Attach an authenticated principal's `max_k` quota to a request-scoped
    /// coordinator clone so internal planner depths enforce the same cap.
    pub(super) fn scope_principal(
        target: CoordinatorServiceImpl,
        principal: Option<&Arc<Principal>>,
    ) -> CoordinatorServiceImpl {
        match principal {
            Some(p) if p.max_k > 0 => {
                target.with_principal_max_k(Arc::from(p.name.as_str()), p.max_k)
            }
            _ => target,
        }
    }

    /// Run `collection_summary` under `access`, checking `access` and all held
    /// `decisions` before propagating any downstream error.
    pub(super) async fn scoped_collection_summary(
        target: &CoordinatorServiceImpl,
        principal: Option<&Arc<Principal>>,
        access: Option<&AccessPermit>,
        decisions: &[Option<AccessPermit>],
    ) -> Result<crate::pb::CollectionSummary, Status> {
        let error_scope = ErrorScope::new(access.map(AccessPermit::decision));
        let scoped = target
            .for_access(access.map(AccessPermit::decision), "list_collections")
            .map(|scoped| Self::scope_principal(scoped, principal));
        let out = match scoped {
            Ok(scoped) => scoped.collection_summary().await,
            Err(error) => Err(error),
        };
        let checks = access
            .into_iter()
            .chain(decisions.iter().flatten())
            .try_for_each(AccessPermit::check);
        checks.and(out).map_err(|error| error_scope.status(error))
    }

    /// Admit an authenticated request under its principal's quotas: every
    /// candidate-depth field against `max_k`, and one in-flight slot, held by
    /// the returned permit for the request's life. An unset `k` keeps its
    /// meaning — the target coordinator's default, `default_k` — and is
    /// refused when that resolved value is above the cap; the request is never
    /// rewritten to the cap.
    pub(super) fn admit_under<T: RequestDepths>(
        principal: Option<&Arc<Principal>>,
        request: &Request<T>,
        default_k: u32,
    ) -> Result<Option<Permit>, Status> {
        let Some(principal) = principal else {
            return Ok(None);
        };
        request.get_ref().check_depths(principal, default_k)?;
        principal.admit_request().map(Some)
    }

    /// [`Self::authenticate`] then [`Self::admit_under`] for requests
    /// without a `k`.
    pub(super) fn admit<T: RequestDepths>(
        &self,
        request: &Request<T>,
    ) -> Result<(Option<Permit>, Option<Arc<Principal>>), Status> {
        let principal = self.authenticate(request)?;
        let permit = Self::admit_under(principal.as_ref(), request, 0)?;
        Ok((permit, principal))
    }

    /// Named collections. Each coordinator must have been built for the
    /// name it is registered under (`with_collection`), no node address
    /// may serve two collections, and the default, when given, must be a
    /// member.
    pub fn named(
        members: Vec<(String, CoordinatorServiceImpl)>,
        default: Option<String>,
    ) -> Result<Self, String> {
        for (name, coordinator) in &members {
            if coordinator.collection() != name {
                return Err(format!(
                    "collection {name:?}: its coordinator was built for {:?}",
                    coordinator.collection()
                ));
            }
        }
        let mut owners: BTreeMap<String, String> = BTreeMap::new();
        for (name, coordinator) in &members {
            for addr in coordinator.node_addresses() {
                if let Some(other) = owners.insert(addr.clone(), name.clone()) {
                    if other != *name {
                        return Err(format!(
                            "node {addr} is listed under collections {other:?} and {name:?}; a \
                             shard belongs to only one collection"
                        ));
                    }
                }
            }
        }
        Ok(CollectionSet {
            members: Members::named(members, default, "collections")?,
            principals: None,
            ring: Arc::new(crate::diagnostics::RecentRing::default()),
        })
    }

    /// The collection names this set serves (empty for the unnamed set).
    pub fn names(&self) -> Vec<&str> {
        self.members.names()
    }

    /// The coordinator a request naming `collection` gets to.
    pub fn resolve(&self, collection: &str) -> Result<&CoordinatorServiceImpl, Status> {
        self.members.resolve(collection).map(|(_, member)| member)
    }

    /// Every member's coordinator, by name ("" for the unnamed dataset).
    pub fn members(&self) -> Vec<(&str, &CoordinatorServiceImpl)> {
        let mut out: Vec<(&str, &CoordinatorServiceImpl)> = self
            .members
            .named
            .iter()
            .map(|(name, member)| (name.as_str(), member))
            .collect();
        if let Some(member) = &self.members.unnamed {
            out.push(("", member));
        }
        out
    }

    /// The diagnostics service over this set: the members' knobs and layouts, this set's principals for the
    /// admin rule, and the ring of recent requests.
    pub fn diagnostics(&self) -> crate::diagnostics::CoordinatorDiagnostics {
        let members = self
            .members()
            .into_iter()
            .map(|(name, member)| (name.to_string(), member.clone()))
            .collect();
        crate::diagnostics::CoordinatorDiagnostics::new(
            members,
            self.principals.clone(),
            Arc::clone(&self.ring),
        )
    }

    /// One ring entry per public request, pushed after the handler
    /// answers; the figures come from the response without cloning it.
    pub(super) fn record(
        &self,
        route: &'static str,
        collection: &str,
        k: u32,
        principal: String,
        started: std::time::Instant,
        outcome: Result<crate::diagnostics::RecentFigures, tonic::Code>,
    ) {
        const PUBLIC: [&str; 10] = [
            "search",
            "bm25_search",
            "phrase_search",
            "hybrid_search",
            "variant_search",
            "query",
            "query_stream",
            "aggregate",
            "suggest",
            "term_suggest",
        ];
        if !PUBLIC.contains(&route) {
            return;
        }
        let (status, figures) = match outcome {
            Ok(figures) => ("OK".to_string(), figures),
            Err(code) => (format!("{code:?}"), Default::default()),
        };
        self.ring.push(crate::pb::RecentQuery {
            unix_ms: crate::diagnostics::unix_ms(),
            request_id: String::new(),
            route: route.to_string(),
            executed: figures.executed,
            k,
            total_ms: started.elapsed().as_secs_f32() * 1000.0,
            status,
            principal,
            segments_total: figures.segments_total,
            segments_skipped: figures.segments_skipped,
            candidates_collected: figures.candidates_collected,
            hits: figures.hits,
            collection: collection.to_string(),
        });
    }

    /// Ask every node of every collection which collection it serves and
    /// refuse the set when any answer disagrees with the coordinator that
    /// lists it. Run at startup so a misconfigured fleet never serves.
    pub async fn verify_membership(&self) -> Result<(), Status> {
        for (_, member) in self.members() {
            member.verify_collection_membership().await?;
        }
        Ok(())
    }

    /// The server a listener mounts for this set. `max_message_bytes`
    /// bounds every response and the requests that carry documents.
    pub fn into_server(self, max_message_bytes: usize) -> PublicSearchServer {
        PublicSearchServer::new(self, max_message_bytes)
    }
}
