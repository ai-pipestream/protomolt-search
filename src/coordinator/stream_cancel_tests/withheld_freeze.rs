//! A freeze whose answer the collection server withholds, because the access
//! policy changed before its caller got the token, freezes nothing.

use super::topology::route;
use super::*;
use crate::authorization::{Authorizer, PolicyAuthority, POLICY_FORMAT};
use crate::collections::CollectionSet;
use crate::pb::{AccessAction, AccessDecision, AccessPolicy, CollectionGrant, CollectionResource};
use crate::security::{PrincipalConfig, Principals};

const TOKEN: &str = "operator-0123456789abcdef0123456789";

/// One operator with an admin grant over the unnamed dataset.
fn policy(revision: u64) -> AccessPolicy {
    AccessPolicy {
        format_version: POLICY_FORMAT,
        revision,
        resources: vec![CollectionResource {
            workspace: "test".into(),
            collection: String::new(),
        }],
        grants: vec![CollectionGrant {
            principal: "operator".into(),
            workspace: "test".into(),
            actions: vec![AccessAction::Admin as i32],
            ..Default::default()
        }],
    }
}

fn hot_coordinator() -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(vec!["old".to_string()])
        .with_topology_generation(4)
        .with_hot_topology(vec![Some((0, u64::MAX))])
        .unwrap()
}

/// The collection server over `coordinator`, with `authority` deciding.
fn served(coordinator: &CoordinatorServiceImpl, authority: Arc<dyn Authorizer>) -> CollectionSet {
    let operator = PrincipalConfig {
        name: "operator".into(),
        token: TOKEN.into(),
        ..Default::default()
    };
    let principals = Principals::from_configs(&[operator]).unwrap();
    CollectionSet::single(coordinator.clone())
        .with_principals(Arc::new(principals.with_authorizer(authority)))
}

fn from_operator<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    let bearer = format!("Bearer {TOKEN}").parse().unwrap();
    request.metadata_mut().insert("authorization", bearer);
    request
}

fn freeze_at(generation: u64) -> Request<FreezeTopologyWritesRequest> {
    from_operator(FreezeTopologyWritesRequest {
        collection: String::new(),
        required_topology_generation: generation,
    })
}

fn assert_policy_changed(refusal: &Status) {
    assert_eq!(refusal.code(), tonic::Code::PermissionDenied, "{refusal}");
    assert!(refusal.message().contains("policy changed"), "{refusal}");
}

/// Routed writes, a reload and a new freeze all go through, and that new
/// freeze is a real one.
async fn assert_nothing_frozen(coordinator: &CoordinatorServiceImpl, server: &CollectionSet) {
    assert!(
        coordinator.write_gate.try_read().is_ok(),
        "a routed write waits on a freeze nobody holds the token of"
    );
    coordinator
        .reload_topology(5, vec![route("reloaded", 0, u64::MAX)], None)
        .expect("no freeze refuses the reload");
    let granted = SearchService::freeze_topology_writes(server, freeze_at(5))
        .await
        .expect("no other cutover is pending")
        .into_inner();
    let refusal = coordinator
        .reload_topology(6, vec![route("newer", 0, u64::MAX)], None)
        .unwrap_err();
    assert!(refusal.contains("frozen writes"), "{refusal}");
    let abort = from_operator(AbortTopologyCutoverRequest {
        collection: String::new(),
        cutover_token: granted.cutover_token,
    });
    SearchService::abort_topology_cutover(server, abort)
        .await
        .expect("the token the caller was given ends the freeze");
    coordinator
        .reload_topology(6, vec![route("newer", 0, u64::MAX)], None)
        .expect("the aborted cutover is over");
}

/// Replaces its policy at the first decision asked for while writes are
/// frozen: after a freeze was granted, before its caller has the answer.
#[derive(Debug)]
struct ReplacedUnderFreeze {
    policy: PolicyAuthority,
    replacement: Mutex<Option<AccessPolicy>>,
    write_gate: Arc<tokio::sync::RwLock<()>>,
}

impl Authorizer for ReplacedUnderFreeze {
    fn authorize(
        &self,
        principal: &str,
        collection: &str,
        action: AccessAction,
    ) -> Result<AccessDecision, Status> {
        if self.write_gate.try_read().is_err() {
            if let Some(replacement) = self.replacement.lock().unwrap().take() {
                self.policy.replace(replacement).unwrap();
            }
        }
        self.policy.authorize(principal, collection, action)
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.policy.subscribe()
    }
}

#[tokio::test]
async fn a_policy_replaced_between_the_grant_and_the_answer_leaves_nothing_frozen() {
    let coordinator = hot_coordinator();
    let authority = Arc::new(ReplacedUnderFreeze {
        policy: PolicyAuthority::new(policy(1)).unwrap(),
        replacement: Mutex::new(Some(policy(2))),
        write_gate: Arc::clone(&coordinator.write_gate),
    });
    let server = served(&coordinator, authority.clone());

    let refusal = SearchService::freeze_topology_writes(&server, freeze_at(4))
        .await
        .expect_err("the policy the freeze was admitted under is gone");
    assert_policy_changed(&refusal);
    let replacement = authority.replacement.lock().unwrap().take();
    assert_eq!(
        replacement, None,
        "the freeze was in force at the last check"
    );
    assert_nothing_frozen(&coordinator, &server).await;
}

#[tokio::test]
async fn a_policy_replaced_while_the_freeze_waits_leaves_nothing_frozen() {
    let coordinator = hot_coordinator();
    let authority = Arc::new(PolicyAuthority::new(policy(1)).unwrap());
    let server = served(&coordinator, authority.clone());

    let write = coordinator.write_gate.clone().read_owned().await;
    let mut freeze = SearchService::freeze_topology_writes(&server, freeze_at(4));
    let waiting = std::future::poll_fn(|cx| {
        let polled = std::future::Future::poll(freeze.as_mut(), cx);
        std::task::Poll::Ready(polled.is_pending())
    });
    assert!(waiting.await, "the freeze waits for the open write");
    authority.replace(policy(2)).unwrap();
    drop(write);

    let refusal = freeze
        .await
        .expect_err("the policy changed during the wait");
    assert_policy_changed(&refusal);
    assert_nothing_frozen(&coordinator, &server).await;
}
