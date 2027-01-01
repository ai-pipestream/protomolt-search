//! A copy open for clients whose shard the plane names as replaced by a split
//! takes no more rows, so none is confirmed that no search reads, and goes
//! when the plan lists its removal. A plan with no record of the shard (an
//! empty control state, a backup older than the shard) is no such proof: the
//! copy keeps its rows, and takes rows again once it is forced to be the
//! primary.

use serde_json::{json, Value};

use super::lead_tests::{started_again, two_copies};
use super::lifecycle_tests::channel_to;
use super::moves_tests::on_record_as_primary;
use super::replaced::{is_the_one, REPLACED};
use super::split::retry_tests::add_rows;
use super::takeover_tests::texts_at;
use super::{NodeAgent, PlacedShard};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{ClusterPlan, FlushRequest, PlacementActionKind, ReplacedShard};

/// The state of `backup` with a split of `s0` on `node` queued, at the
/// generation of its copy there.
fn with_a_split(backup: &str, node: &str) -> String {
    let mut state: Value = serde_json::from_str(backup).unwrap();
    let id = state["next_action"].as_u64().unwrap();
    state["next_action"] = json!(id + 1);
    let records = state["replicas"].as_object().unwrap();
    let is_it = |it: &&Value| it["shard_id"] == "s0" && it["node_id"] == node;
    let record = records.values().find(is_it).unwrap();
    let generation = record["generation"].as_u64().unwrap();
    let mebi = 1_u64 << 20;
    state["actions"].as_array_mut().unwrap().push(json!({
        "action_id": id, "kind": PlacementActionKind::SplitShard as i32, "shard_id": "s0",
        "peer_shard_id": "", "peer_source_generation": 0, "source_node_id": node,
        "target_node_id": node, "source_generation": generation,
        "target_generation": generation + 1, "hash_lo": 0, "hash_hi": u64::MAX,
        "reason": "the shard is large",
        "child_slot_ranges": [[mebi, 2 * mebi], [2 * mebi, 3 * mebi]],
    }));
    state.to_string()
}

/// The state of `backup` as it was before `s0` was placed, with a removal of
/// a shard of that name on `node` queued all the same.
fn from_before_the_shard(backup: &str, node: &str) -> String {
    let mut state: Value = serde_json::from_str(backup).unwrap();
    let id = state["next_action"].as_u64().unwrap();
    state["next_action"] = json!(id + 1);
    let records = state["replicas"].as_object_mut().unwrap();
    records.retain(|_, it| it["shard_id"] != "s0");
    let actions = state["actions"].as_array_mut().unwrap();
    actions.retain(|it| it["shard_id"] != "s0");
    actions.push(json!({
        "action_id": id, "kind": PlacementActionKind::DropReplica as i32, "shard_id": "s0",
        "peer_shard_id": "", "peer_source_generation": 0, "source_node_id": node,
        "target_node_id": node, "source_generation": 0, "target_generation": 0,
        "hash_lo": 0, "hash_hi": u64::MAX, "reason": "a split or a merge has replaced the shard",
        "child_slot_ranges": [],
    }));
    state.to_string()
}

/// How a client's write to `s0` at `agent` ends: the refusal, if any.
async fn refusal(agent: &NodeAgent, text: &str) -> Option<String> {
    let addr = agent.shard_addr("s0").expect("s0 is served");
    let added = add_rows(&addr, &[text.to_string()]).await;
    added.err().map(|status| status.message().to_string())
}

/// Rounds of `agents`, as when they run.
async fn rounds(agents: &[&NodeAgent], count: usize) {
    for _ in 0..count {
        for agent in agents {
            let _ = agent.register().await;
            let _ = agent.lead_once().await;
            let _ = agent.run_once().await;
            let _ = agent.report_all().await;
        }
    }
}

/// `c` takes over from `a` and takes a row, and is lost. An operator makes `a`
/// the primary again, and `a` splits `s0` while `c` is away. `c` is back: the
/// plan names its `s0` as replaced. `c` takes no more rows in it, and removes
/// it once the plan lists that.
async fn a_copy_left_out_of_a_split(restarts: bool) {
    let it = two_copies(&format!("replaced-copy-{restarts}")).await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    assert_eq!(refusal(&it.c, "by c").await, None, "c leads");
    it.c.report_all().await.unwrap();
    it.lose(&it.c).await;
    it.a.register().await.unwrap();
    let _ = it.a.report_all().await;
    on_record_as_primary(&mut it.control(), "s0", "a").await;
    it.a.run_once().await.unwrap();
    let _ = it.a.report_all().await;
    it.record_of_the_plane
        .restore(&with_a_split(&it.record_of_the_plane.backup(), "a"));
    rounds(&[&it.a], 3).await;
    assert!(!it.a.shard_ids().contains(&"s0".to_string()), "a split s0");
    let c = match restarts {
        true => started_again(&it, &it.c).await,
        false => it.c.clone(),
    };
    c.register().await.unwrap();
    let plan = it.plan().await;
    assert!(plan.replaced_shards.iter().any(|it| it.shard_id == "s0"));
    if !restarts {
        // A plan older than the one that made `c` the primary decides nothing.
        let older = ClusterPlan {
            control_revision: 1,
            ..plan.clone()
        };
        c.keep_out_replaced(&older).await.unwrap();
        assert!(!c.placed("s0").unwrap().replaced, "an older plan closed c");
    }
    c.run_once().await.unwrap();
    assert_eq!(c.shard_ids(), ["s0"]);
    let why = refusal(&c, "late")
        .await
        .expect("c takes rows that no search reads");
    assert!(why.contains(REPLACED), "{why}");
    // A plan that no longer names the copy, and has it as a replica, opens nothing.
    let forgotten = ClusterPlan {
        replaced_shards: Vec::new(),
        ..it.plan().await
    };
    c.keep_out_replaced(&forgotten).await.unwrap();
    assert!(c.placed("s0").unwrap().replaced);
    let c = match restarts {
        true => started_again(&it, &c).await,
        false => c,
    };
    // Before any plan is read again.
    let why = refusal(&c, "at the start")
        .await
        .expect("a start opened it");
    assert!(why.contains(REPLACED), "{why}");
    let mut gone = false;
    for _ in 0..10 {
        rounds(&[&c, &it.a], 1).await;
        gone = !c.shard_ids().contains(&"s0".to_string());
        if gone {
            break;
        }
        let why = refusal(&c, "later").await.expect("c took a row again");
        assert!(why.contains(REPLACED), "{why}");
    }
    assert!(gone, "the removal of the replaced copy never ended");
    c.stop();
    it.a.stop();
    it.ended();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_left_out_of_a_split_takes_no_rows_and_goes() {
    a_copy_left_out_of_a_split(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_left_out_of_a_split_takes_no_rows_and_goes_after_a_start() {
    a_copy_left_out_of_a_split(true).await;
}

/// `c` keeps `s0` and its rows under a plane that has no record of the shard,
/// and takes no rows into it as one that the plane replaced. A plane that has
/// never seen a placed copy records it as a replica (`replica_state`), so
/// `c` takes rows again once the operator forces it to be the primary, as
/// for any plane without a record of the shard.
async fn keeps_its_rows_and_is_promoted(
    it: &super::moves_tests::Move,
    mut control: ClusterControlClient<crate::http2::Channel>,
) {
    // A crash keeps only what a flush has sealed, and the
    // start below stops the shard as a crash would.
    let addr = it.c.shard_addr("s0").unwrap();
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    let had = texts_at(&addr).await;
    assert!(had.iter().any(|text| text.contains("by c")), "{had:?}");
    rounds(&[&it.c], 3).await;
    let c = started_again(it, &it.c).await;
    // The start reads the plane of the test's configuration.
    *c.inner.control.lock().unwrap() = Some(control.clone());
    rounds(&[&c], 3).await;
    assert_eq!(c.shard_ids(), ["s0"], "the only copy was removed");
    assert!(!c.placed("s0").unwrap().replaced, "closed as replaced");
    let why = refusal(&c, "unplaced").await.unwrap_or_default();
    assert!(!why.contains(REPLACED), "{why}");
    assert_eq!(
        texts_at(&c.shard_addr("s0").unwrap()).await,
        had,
        "rows are gone"
    );
    on_record_as_primary(&mut control, "s0", "c").await;
    rounds(&[&c], 2).await;
    assert_eq!(
        refusal(&c, "later").await,
        None,
        "the forced primary takes no rows"
    );
    assert!(!c.placed("s0").unwrap().replaced);
    c.stop();
}

/// The plane is restored from a backup older than `s0`, which lists a removal
/// of a shard of that name on `c` all the same. `c`, the only copy, keeps
/// the shard and its rows, also after a start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plane_from_before_the_shard_leaves_it_be() {
    let it = two_copies("replaced-before").await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    assert_eq!(refusal(&it.c, "by c").await, None, "c leads");
    it.record_of_the_plane.restore(&from_before_the_shard(
        &it.record_of_the_plane.backup(),
        "c",
    ));
    keeps_its_rows_and_is_promoted(&it, it.control()).await;
    it.a.stop();
    it.ended();
}

/// The operator starts a plane with an empty state while `c` is the only copy.
/// `c` keeps the shard and its rows, also after a start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_control_state_leaves_the_only_copy_be() {
    let it = two_copies("replaced-empty").await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    assert_eq!(refusal(&it.c, "by c").await, None, "c leads");
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let plane = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
    *it.c.inner.control.lock().unwrap() = Some(ClusterControlClient::new(plane.clone()));
    keeps_its_rows_and_is_promoted(&it, ClusterControlClient::new(plane)).await;
    it.a.stop();
    it.ended();
}

/// `c` takes over and a row, is lost, and `a`, forced to be the primary again,
/// splits `s0`. `c` is back and closed as replaced. The plane is restored from
/// before the split, `a` is lost, and an operator forces `c` to be the
/// primary: `c` takes rows again, also after a start.
async fn a_replaced_copy_forced_to_lead(restarts: bool) {
    let it = two_copies(&format!("early-forced-{restarts}")).await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    add_rows(&it.c.shard_addr("s0").unwrap(), &["by c".into()])
        .await
        .unwrap();
    it.c.report_all().await.unwrap();
    it.lose(&it.c).await;
    it.a.register().await.unwrap();
    let _ = it.a.report_all().await;
    on_record_as_primary(&mut it.control(), "s0", "a").await;
    it.a.run_once().await.unwrap();
    let _ = it.a.report_all().await;
    let backup = it.record_of_the_plane.backup();
    it.record_of_the_plane.restore(&with_a_split(&backup, "a"));
    for _ in 0..3 {
        let _ = it.a.run_once().await;
        let _ = it.a.report_all().await;
    }
    it.c.register().await.unwrap();
    it.c.run_once().await.unwrap();
    assert!(
        it.c.placed("s0").unwrap().replaced,
        "c is not closed as replaced"
    );
    it.record_of_the_plane.restore(&backup);
    it.a.register().await.unwrap();
    let _ = it.a.run_once().await;
    let _ = it.a.report_all().await;
    it.lose(&it.a).await;
    let c = match restarts {
        true => started_again(&it, &it.c).await,
        false => it.c.clone(),
    };
    c.register().await.unwrap();
    let _ = c.report_all().await;
    // The restored plane's revision passes the one that made `c` lead.
    for _ in 0..40 {
        c.register().await.unwrap();
    }
    on_record_as_primary(&mut it.control(), "s0", "c").await;
    for _ in 0..2 {
        let _ = c.register().await;
        let _ = c.lead_once().await;
        let _ = c.run_once().await;
    }
    assert!(!c.placed("s0").unwrap().replaced, "the note stayed");
    let added = add_rows(&c.shard_addr("s0").unwrap(), &["after".into()]).await;
    let why = added.err().map(|status| status.message().to_string());
    assert_eq!(why, None, "the forced primary takes no rows");
    let c = started_again(&it, &c).await;
    let _ = c.lead_once().await;
    let added = add_rows(&c.shard_addr("s0").unwrap(), &["later".into()]).await;
    let why = added.err().map(|status| status.message().to_string());
    assert!(
        why.as_deref().is_none_or(|why| !why.contains(REPLACED)),
        "{why:?}"
    );
    c.stop();
    it.a.stop();
    it.ended();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_copy_forced_to_lead_takes_rows_again() {
    a_replaced_copy_forced_to_lead(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_copy_forced_to_lead_after_a_start_takes_rows_again() {
    a_replaced_copy_forced_to_lead(true).await;
}

/// `c` is closed as replaced. The plane comes back from a state with no note
/// of the replaced shard and no record of `s0` at all: no plan makes `c` the
/// primary, so the note stays and `c` takes no rows, also once the plane's
/// revision passes the one that made `c` lead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plane_without_the_note_or_the_shard_does_not_open_a_replaced_copy() {
    let it = two_copies("replaced-unnamed").await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    it.c.report_all().await.unwrap();
    it.lose(&it.c).await;
    it.a.register().await.unwrap();
    let _ = it.a.report_all().await;
    // `c` took no row of a client after its takeover, so `a`, which has every row
    // of the log `c` followed, takes the shard back without an operator.
    it.control()
        .reconcile_cluster(crate::pb::ReconcileClusterRequest::default())
        .await
        .unwrap();
    assert_eq!(it.primary().await, "a");
    it.a.run_once().await.unwrap();
    let _ = it.a.report_all().await;
    it.record_of_the_plane
        .restore(&with_a_split(&it.record_of_the_plane.backup(), "a"));
    rounds(&[&it.a], 3).await;
    it.c.register().await.unwrap();
    it.c.run_once().await.unwrap();
    assert!(it.c.placed("s0").unwrap().replaced, "c is not closed");
    let mut state: Value = serde_json::from_str(&it.record_of_the_plane.backup()).unwrap();
    state["replicas"]
        .as_object_mut()
        .unwrap()
        .retain(|_, it| it["shard_id"] != "s0");
    state["actions"]
        .as_array_mut()
        .unwrap()
        .retain(|it| it["shard_id"] != "s0");
    state["replaced"] = json!([]);
    it.record_of_the_plane.restore(&state.to_string());
    for _ in 0..40 {
        it.c.register().await.unwrap();
    }
    rounds(&[&it.c], 3).await;
    assert!(it.c.placed("s0").unwrap().replaced, "the note was lifted");
    let why = refusal(&it.c, "after").await.expect("c takes rows again");
    assert!(why.contains(REPLACED), "{why}");
    it.c.stop();
    it.a.stop();
    it.ended();
}

/// A replaced shard of the name of the copy here is its own only with the same
/// hash range and first document id, at the copy's generation or above it: a
/// shard built again under the name has a higher generation or other ids.
#[test]
fn a_replaced_shard_of_the_same_name_is_not_always_this_one() {
    let placed = PlacedShard {
        shard_id: "s0".into(),
        slot_offset: 1 << 20,
        hash_hi: u64::MAX,
        source_generation: 4,
        leads: true,
        ..Default::default()
    };
    let replaced = ReplacedShard {
        shard_id: "s0".into(),
        generation: 4,
        hash_lo: 0,
        hash_hi: u64::MAX,
        slot_offset: 1 << 20,
    };
    assert!(is_the_one(&replaced, &placed));
    let older = ReplacedShard {
        generation: 3,
        ..replaced.clone()
    };
    assert!(
        !is_the_one(&older, &placed),
        "a shard of before is taken for this one"
    );
    let ids = ReplacedShard {
        slot_offset: 0,
        ..replaced.clone()
    };
    assert!(
        !is_the_one(&ids, &placed),
        "a shard with other ids is taken for this one"
    );
    let range = ReplacedShard {
        hash_lo: 1,
        ..replaced.clone()
    };
    assert!(
        !is_the_one(&range, &placed),
        "a shard with another range is taken for this one"
    );
    let name = ReplacedShard {
        shard_id: "s1".into(),
        ..replaced
    };
    assert!(!is_the_one(&name, &placed));
}
