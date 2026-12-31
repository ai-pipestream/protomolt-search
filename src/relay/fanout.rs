//! The shared machinery of every composed unary route: opening the
//! children under one map reading, one request per child, the answers in
//! child or caller order, and the read receipt over the children's.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use tonic::{Request, Response, Status};

use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::{HealthRequest, HealthResponse};
use crate::stats_identity::StatsClaim;

use super::health::merge_health;
use super::map::{MapSnapshot, TokenTuple};
use super::stream_search::child_error;
use super::RelayService;

/// The children a composed route was opened over: the map reading they
/// were pinned under, a coordinator frozen over them, their addresses,
/// the parent's claim translated per child, and the children the parent's
/// request already goes on without, which are asked nothing.
pub(super) struct Opened {
    pub(super) pinned: MapSnapshot,
    pub(super) frozen: CoordinatorServiceImpl,
    pub(super) children: Vec<String>,
    pub(super) claims: Vec<StatsClaim>,
    pub(super) left_out: Vec<bool>,
    /// Whether the request names any node it goes on without, a child here
    /// or a node below one.
    pub(super) goes_without: bool,
}

impl Opened {
    /// One request per child, `build` given what the child is asked for and
    /// its claim; none for a child left out.
    pub(super) fn requests<Item, Req>(
        &self,
        items: impl IntoIterator<Item = Item>,
        mut build: impl FnMut(Item, &StatsClaim) -> Req,
    ) -> Vec<Option<Req>> {
        items
            .into_iter()
            .zip(&self.claims)
            .zip(&self.left_out)
            .map(|((item, claim), left_out)| (!left_out).then(|| build(item, claim)))
            .collect()
    }
}

/// One request per child (`None` asks that child nothing), the answers
/// paired with their child index in child order; a child's error is
/// named by child and address, and says what the relay has left without it.
pub(super) async fn fan_out<Req, Resp, F, Fut>(
    frozen: &CoordinatorServiceImpl,
    children: &[String],
    requests: Vec<Option<Req>>,
    timeout: Option<Duration>,
    route: &'static str,
    call: F,
) -> Result<Vec<(usize, Resp)>, Status>
where
    Req: Send + 'static,
    Resp: Send + 'static,
    F: Fn(crate::link::NodeLink, Request<Req>) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = Result<Response<Resp>, Status>> + Send + 'static,
{
    let mut tasks = Vec::with_capacity(children.len());
    for (shard, child_req) in requests.into_iter().enumerate() {
        let Some(child_req) = child_req else {
            continue;
        };
        let link = frozen.node_client(&children[shard])?;
        let addr = children[shard].clone();
        let call = call.clone();
        tasks.push((
            shard,
            tokio::spawn(async move {
                let mut request = Request::new(child_req);
                if let Some(timeout) = timeout {
                    request.set_timeout(timeout);
                }
                call(link, request)
                    .await
                    .map(|r| r.into_inner())
                    .map_err(|status| child_error(shard, &addr, route, status))
            }),
        ));
    }
    let mut out = Vec::with_capacity(tasks.len());
    for (shard, task) in tasks {
        let share = task
            .await
            .map_err(|e| Status::internal(format!("relay {route} task: {e}")))?;
        match share {
            Ok(share) => out.push((shard, share)),
            Err(error) => {
                return Err(super::shards_left::without_children(frozen, &[shard], error).await)
            }
        }
    }
    Ok(out)
}

/// The answers of a fan-out without their child indices.
pub(super) fn shares_only<Resp>(pairs: Vec<(usize, Resp)>) -> Vec<Resp> {
    pairs.into_iter().map(|(_, share)| share).collect()
}

/// The parent's request cloned once per child asked with that child's claim
/// written in by `set`.
pub(super) fn claimed_requests<Req: Clone>(
    req: &Req,
    opened: &Opened,
    set: impl Fn(&mut Req, &StatsClaim),
) -> Vec<Option<Req>> {
    opened.requests(std::iter::repeat(()), |(), claim| {
        let mut child_req = req.clone();
        set(&mut child_req, claim);
        child_req
    })
}

/// One request per child carrying that child's claim (written in by
/// `set`), fanned out over the children `opened` pinned; the answers in
/// child order.
pub(super) async fn fan_out_claimed<Req, Resp, F, Fut>(
    opened: &Opened,
    req: &Req,
    set: impl Fn(&mut Req, &StatsClaim),
    timeout: Option<Duration>,
    route: &'static str,
    call: F,
) -> Result<Vec<Resp>, Status>
where
    Req: Clone + Send + 'static,
    Resp: Send + 'static,
    F: Fn(crate::link::NodeLink, Request<Req>) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = Result<Response<Resp>, Status>> + Send + 'static,
{
    let requests = claimed_requests(req, opened, set);
    let pairs = fan_out(
        &opened.frozen,
        &opened.children,
        requests,
        timeout,
        route,
        call,
    )
    .await?;
    Ok(shares_only(pairs))
}

/// The children's visibility echoes checked against `scope`, their known
/// columns ORed into one list the relay answers with.
pub(super) fn echo_known<T>(
    scope: &crate::visibility::VisibilityScope,
    shares: &[T],
    echo: impl Fn(&T) -> (&[u8], &[bool]),
) -> Result<Vec<bool>, Status> {
    let mut known = vec![false; scope.column_count()];
    for share in shares {
        let (fingerprint, columns) = echo(share);
        scope.validate_echo(fingerprint, columns)?;
        super::merge_util::or_into(&mut known, columns);
    }
    Ok(known)
}

/// The parent's request sent unchanged to every child.
pub(super) fn same_requests<Req: Clone>(req: &Req, children: usize) -> Vec<Option<Req>> {
    (0..children).map(|_| Some(req.clone())).collect()
}

/// The children's answers put back in the caller's id order, each
/// occurrence of an id served once, the way a node answers a list that
/// repeats an id. An id no child answered is absent, as a node leaves
/// out an id it does not serve.
pub(super) fn in_caller_order<T>(ids: &[u64], items: Vec<T>, id_of: impl Fn(&T) -> u64) -> Vec<T> {
    let mut by_id: HashMap<u64, VecDeque<T>> = HashMap::new();
    for item in items {
        by_id.entry(id_of(&item)).or_default().push_back(item);
    }
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        if let Some(item) = by_id.get_mut(id).and_then(VecDeque::pop_front) {
            out.push(item);
        }
    }
    out
}

/// A child's read receipt as the merge reads it.
pub(super) fn read_metadata(
    response: &impl crate::visibility::ScopedReadResponse,
) -> crate::pb::VectorReadReceipt {
    let view = response.read_view();
    crate::pb::VectorReadReceipt {
        vector_binding: None,
        stats_epoch: view.epoch,
        stats_incarnation: view.incarnation.to_vec(),
        visibility_fingerprint: view.fingerprint.to_vec(),
        visibility_columns_known: view.columns_known.to_vec(),
    }
}

impl RelayService {
    /// The current map reading, a coordinator frozen over its children,
    /// and their addresses; a relay with no children refuses.
    pub(super) fn pin_children(
        &self,
    ) -> Result<(MapSnapshot, CoordinatorServiceImpl, Vec<String>), Status> {
        let (pinned, frozen) = self.pin();
        let children = frozen.node_addresses().to_vec();
        if children.is_empty() {
            return Err(Status::failed_precondition(
                "relay: a relay coordinator has no children",
            ));
        }
        Ok((pinned, frozen, children))
    }

    /// The children, the map they were pinned under, and the parent's
    /// claim translated per child: the opening every composed unary
    /// route shares.
    pub(super) fn open_children(
        &self,
        route: &str,
        visibility: Option<&crate::pb::DocumentVisibility>,
        epoch: u64,
        incarnation: &[u8],
    ) -> Result<Opened, Status> {
        self.open_children_without(route, visibility, (epoch, incarnation), &[])
    }

    /// [`Self::open_children`] for a request that already goes on without
    /// the nodes at `left_out`, whichever of them are children here. The
    /// claim stands for the version of those, so there must be one.
    pub(super) fn open_children_without(
        &self,
        route: &str,
        visibility: Option<&crate::pb::DocumentVisibility>,
        claim: (u64, &[u8]),
        left_out: &[String],
    ) -> Result<Opened, Status> {
        if !left_out.is_empty() && claim.0 == 0 {
            return Err(Status::invalid_argument(format!(
                "relay: {route} names children to leave out and no expected version, which \
                 their part of the answer's version is read from"
            )));
        }
        self.open_for_first_read(route, visibility, claim, left_out)
    }

    /// As [`Self::open_children_without`], for a read whose answer's version marks
    /// each child without one as left out.
    pub(super) fn open_for_first_read(
        &self,
        route: &str,
        visibility: Option<&crate::pb::DocumentVisibility>,
        claim: (u64, &[u8]),
        left_out: &[String],
    ) -> Result<Opened, Status> {
        crate::visibility::VisibilityScope::new(visibility)?;
        let (pinned, frozen) = self.pin();
        let children = frozen.node_addresses().to_vec();
        if children.is_empty() {
            return Err(Status::failed_precondition(format!(
                "relay: a relay coordinator has no children ({route})"
            )));
        }
        let goes_without = !left_out.is_empty();
        let claims = self.child_claims(claim, &children, left_out)?;
        let left_out: Vec<bool> = children.iter().map(|c| left_out.contains(c)).collect();
        if left_out.iter().all(|left_out| *left_out) {
            // Each may have been lost to another call. The parent goes on without
            // this relay, as when none of its children answers.
            return Err(Status::unavailable(format!(
                "relay: {route} leaves out every child, so there is nothing to answer from: {}",
                children.join(", ")
            )));
        }
        Ok(Opened {
            pinned,
            frozen,
            children,
            claims,
            left_out,
            goes_without,
        })
    }

    /// The ids each child of `opened` is asked for: those its slot range
    /// holds, by its health. When the request goes on without a node, no
    /// range is read, since a relay among the others may have lost the node
    /// its own range needs: each child asked is sent every id and leaves out
    /// those of another shard, as it does whenever it is sent one.
    pub(super) async fn route_opened(
        &self,
        opened: &Opened,
        ids: &[u64],
        timeout: Option<Duration>,
    ) -> Result<Vec<Vec<u64>>, Status> {
        if opened.goes_without {
            return Ok(vec![ids.to_vec(); opened.children.len()]);
        }
        let ranges = self
            .ranges_of(&opened.frozen, &opened.children, timeout)
            .await?;
        super::merge_util::route_ids(&ranges, ids)
    }

    /// The slot range of each child under `frozen`, from their health.
    pub(super) async fn ranges_of(
        &self,
        frozen: &CoordinatorServiceImpl,
        children: &[String],
        timeout: Option<Duration>,
    ) -> Result<Vec<(u64, u64)>, Status> {
        let reports = self.children_health(frozen, timeout).await?;
        super::merge_util::child_ranges(&self.collection, children, &reports)
    }

    /// Every child's health under one map reading, in shard order; a
    /// child that does not answer fails the call by name.
    pub(super) async fn children_health(
        &self,
        frozen: &CoordinatorServiceImpl,
        timeout: Option<Duration>,
    ) -> Result<Vec<HealthResponse>, Status> {
        let children = frozen.node_addresses().to_vec();
        let requests = same_requests(&HealthRequest {}, children.len());
        let reports = fan_out(
            frozen,
            &children,
            requests,
            timeout,
            "health",
            |mut link, request| async move { link.health(request).await },
        )
        .await?;
        Ok(shares_only(reports))
    }

    /// The startup check and the `Health` body: the children's reports
    /// merged into the one shard the parent sees, refused by name when
    /// the children's slot ranges are not contiguous.
    pub async fn check_children(&self) -> Result<HealthResponse, Status> {
        let (pinned, frozen) = self.pin();
        let reports = self.children_health(&frozen, None).await?;
        let merged = merge_health(&self.collection, frozen.node_addresses(), &reports)?;
        self.still_current(&pinned, "Health")?;
        Ok(merged)
    }

    /// The relay's read receipt over its children's: every child's echo
    /// checked against the scope and the expected claims, the known
    /// columns ORed, and the epochs bound into a relay token.
    pub(super) fn read_receipt<R: crate::visibility::ScopedReadResponse>(
        &self,
        pinned: &MapSnapshot,
        children: Vec<String>,
        visibility: Option<&crate::pb::DocumentVisibility>,
        expected: Option<&[StatsClaim]>,
        shares: &[R],
    ) -> Result<crate::pb::VectorReadReceipt, Status> {
        if shares.len() != children.len() {
            return Err(Status::failed_precondition(
                "relay read receipt needs every child",
            ));
        }
        let shares = shares.iter().map(Some).collect::<Vec<_>>();
        self.receipt_over(pinned, children, visibility, expected, &shares)
    }

    /// The relay's receipt over the children `opened` asked, whose `shares`
    /// come in child order. A child left out keeps the version the parent
    /// holds of it, so the relay's own version stays the one it claimed.
    pub(super) fn opened_receipt<R: crate::visibility::ScopedReadResponse>(
        &self,
        opened: &Opened,
        visibility: Option<&crate::pb::DocumentVisibility>,
        shares: &[R],
    ) -> Result<crate::pb::VectorReadReceipt, Status> {
        let asked = opened.left_out.iter().filter(|left_out| !**left_out);
        if shares.len() != asked.count() {
            return Err(Status::failed_precondition(
                "relay read receipt needs every child it asked",
            ));
        }
        let mut answered = shares.iter();
        let shares: Vec<Option<&R>> = opened
            .left_out
            .iter()
            .map(|left_out| if *left_out { None } else { answered.next() })
            .collect();
        self.receipt_over(
            &opened.pinned,
            opened.children.clone(),
            visibility,
            Some(&opened.claims),
            &shares,
        )
    }

    /// The receipt over one share per child, `None` for a child left out:
    /// it stands under its expected claim, or its mark that it has none.
    pub(super) fn receipt_over<R: crate::visibility::ScopedReadResponse>(
        &self,
        pinned: &MapSnapshot,
        children: Vec<String>,
        visibility: Option<&crate::pb::DocumentVisibility>,
        expected: Option<&[StatsClaim]>,
        shares: &[Option<&R>],
    ) -> Result<crate::pb::VectorReadReceipt, Status> {
        let scope = crate::visibility::VisibilityScope::new(visibility)?;
        let changed = || Status::failed_precondition("relay child read version changed");
        let mut known = vec![false; scope.column_count()];
        let mut epochs = Vec::with_capacity(shares.len());
        for (child, share) in shares.iter().enumerate() {
            let held = expected
                .map(|claims| claims.get(child).copied().ok_or_else(changed))
                .transpose()?;
            let Some(share) = share else {
                epochs.push(held.ok_or_else(changed)?);
                continue;
            };
            let held = held.filter(|claim| claim.epoch != 0);
            let view = share.read_view();
            scope.validate_echo(view.fingerprint, view.columns_known)?;
            let claim = StatsClaim::required(view.epoch, view.incarnation)?;
            if held.is_some_and(|held| held != claim) {
                return Err(changed());
            }
            super::merge_util::or_into(&mut known, view.columns_known);
            epochs.push(claim);
        }
        if epochs.is_empty() {
            return Err(Status::failed_precondition(
                "relay read receipt needs every child",
            ));
        }
        self.still_current(pinned, "read receipt")?;
        let stats_epoch = self.allocate_token(pinned, children, epochs)?;
        Ok(crate::pb::VectorReadReceipt {
            vector_binding: None,
            stats_epoch,
            stats_incarnation: self.stats_incarnation.bytes()?,
            visibility_fingerprint: scope.fingerprint().to_vec(),
            visibility_columns_known: known,
        })
    }

    /// A relay token bound to `children` and their `epochs` under `pinned`.
    pub(super) fn allocate_token(
        &self,
        pinned: &MapSnapshot,
        children: Vec<String>,
        epochs: Vec<StatsClaim>,
    ) -> Result<u64, Status> {
        self.tokens
            .lock()
            .expect("relay token registry poisoned")
            .allocate(TokenTuple {
                collection: self.collection.clone(),
                control_revision: pinned.control_revision,
                topology_generation: pinned.topology_generation,
                children,
                epochs,
            })
    }
}
