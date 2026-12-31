//! Two shards under one name, each with rows: a node that was away comes back with those
//! of before, and nobody loses them without an operator's word.

use tonic::Code;

use super::began_anew::check_same_shard;
use super::closed_tests::over;
use super::empty_start_tests::{assert_closed, configured, writes_to, Pair};
use super::lost_rows_tests::{add_a_row, backup_of, connect, empty_plane, force, install, plan_of};
use super::moves_tests::lose;
use super::split::retry_tests::{agent_with, directory, shard_config, ROWS};
use super::{wait_for_the_plan, NodeAgent};
use crate::node::NodeServiceImpl;
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::{ClusterPlan, ShardReplicaRole, ShardReplicaState};

async fn rounds(agents: &[&NodeAgent], count: usize) {
    for _ in 0..count {
        for agent in agents {
            let _ = agent.renew().await;
            let _ = agent.report_all().await;
            let _ = agent.run_once().await;
            let _ = agent.report_all().await;
        }
    }
}

fn says(plan: &ClusterPlan, part: &str) -> bool {
    let mut refused = plan.refused_actions.iter();
    refused.any(|it| it.reason.contains(part))
}

/// The plane lost its records, and so did `a` with its disk. The empty shard took rows,
/// and another node has a copy of them, before `c` is back with the rows of before. No
/// search gets both, and `c` keeps its rows although the shard is large enough to split.
/// The other node comes before `c` in the order of names, or after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_the_shard_before_keeps_its_rows_and_is_in_no_route() {
    for other in ["b", "d"] {
        let it = Pair::not_compacted(&format!("other-rows-{other}")).await;
        let (plane, _clock) = empty_plane(2);
        connect(&it.c, &plane);
        let config = shard_config(Some(it.dir.join("empty")));
        let node = NodeServiceImpl::open(config, None).unwrap();
        wait_for_the_plan("s0", Some((0, u64::MAX)), &node);
        let (addr, _server) = crate::harness::serve_node(node.clone()).await;
        let a = configured(it.dir.join("a"), &plane, node, addr);
        a.register().await.unwrap();
        a.report_all().await.unwrap();
        writes_to(&a, "of a client").await.unwrap();
        let b = agent_with(&it.dir.join(other), other, "http://plane", Vec::new());
        let b = over(plane.clone(), b.inner.config.clone());
        b.register().await.unwrap();
        rounds(&[&a, &b], 3).await;
        let copy = b.shard_addr("s0").expect("the other node has a copy");
        it.c.register().await.unwrap();
        it.c.report_all().await.unwrap();
        for row in ["two", "three", "four"] {
            add_a_row(&a, row).await;
        }
        rounds(&[&a, &b, &it.c], 6).await;
        let plan = plan_of(&plane).await;
        assert_eq!(plan.topology[0].replica, copy, "{plan:?}");
        assert!(says(&plan, "node \"c\" has 8 rows of another shard"));
        assert_eq!(plan.actions, vec![]);
        assert_eq!(it.rows_of_c().await, ROWS);
        assert!(a.served("s0").unwrap().node.closed_for().is_none());
        b.stop();
        it.end();
    }
}

/// The plane was set back to a state from before the copy on `c`, `a` lost its disk, and
/// the backup lacks the last row. An operator who gives that row up believes that nobody
/// has it. `c` does, and reports before the image comes or after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_that_were_given_up_stay_where_they_still_are() {
    for is_before in [true, false] {
        let it = Pair::not_compacted(&format!("other-rows-given-up-{is_before}")).await;
        let (older, _clock) = empty_plane(u64::MAX);
        let backup = backup_of(&it, &it.a.shard_addr("s0").unwrap(), "backup").await;
        add_a_row(&it.a, "after the backup").await;
        it.a.report_all().await.unwrap();
        it.c.run_once().await.unwrap();
        assert_eq!(it.rows_of_c().await, ROWS + 1);
        connect(&it.a, &older);
        it.a.register().await.unwrap();
        it.a.report_all().await.unwrap();
        let again = it.starts_again("empty").await;
        connect(&again, &older);
        again.register().await.unwrap();
        again.report_all().await.unwrap();
        assert_closed(&again).await;
        connect(&it.c, &older);
        if is_before {
            it.c.register().await.unwrap();
            it.c.report_all().await.unwrap();
            // `again` has not read the plan since.
            let refused = install(&again, backup, true).await.unwrap_err();
            assert_eq!(refused.code(), Code::FailedPrecondition);
            assert!(refused.message().contains("Node \"c\" has a copy"));
        } else {
            install(&again, backup, true).await.unwrap();
            rounds(&[&again], 3).await;
            add_a_row(&again, "of the shard that goes on").await;
            again.report_all().await.unwrap();
            it.c.register().await.unwrap();
        }
        rounds(&[&again, &it.c], 4).await;
        assert_eq!(it.rows_of_c().await, ROWS + 1);
        assert_closed(&again).await;
        assert!(says(&plan_of(&older).await, "ForcePromoteReplica"));
        force(&older, "c").await;
        rounds(&[&again, &it.c], 4).await;
        assert_eq!(it.record_of("c").await.role(), ShardReplicaRole::Primary);
        add_a_row(&it.c, "of the shard before").await;
        assert_eq!(it.rows_of_c().await, ROWS + 2);
        it.end();
    }
}

/// Without the plane nobody can tell whether another node has the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_rows_are_given_up_while_the_plane_is_away() {
    let it = Pair::new("other-rows-no-plane", 1).await;
    let backup = backup_of(&it, &it.a.shard_addr("s0").unwrap(), "backup").await;
    add_a_row(&it.a, "after the backup").await;
    it.a.report_all().await.unwrap();
    let again = it.starts_again("empty").await;
    again.report_all().await.unwrap();
    assert_closed(&again).await;
    let away = tonic::transport::Endpoint::from_static("http://127.0.0.1:1");
    let away = crate::http2::dialing(away, crate::http2::Keepalive::default().timeout);
    connect(&again, &away);
    let refused = install(&again, backup.clone(), true).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    assert_closed(&again).await;
    connect(&again, &it.plane);
    install(&again, backup, true).await.unwrap();
    rounds(&[&again], 2).await;
    assert_eq!(it.record_of("a").await.rows, ROWS);
    it.end();
}

/// `a` loses its disk once more while the rows of before are on `c` and the good copy is on
/// `d`. The image of the good copy makes it a copy of that shard, not of the one before, so
/// `c` never takes its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_with_the_image_of_the_good_copy_is_not_named_as_the_one_before() {
    let it = Pair::not_compacted("other-rows-repaired").await;
    let (plane, clock) = empty_plane(u64::MAX);
    connect(&it.c, &plane);
    let config = shard_config(Some(it.dir.join("empty")));
    let node = NodeServiceImpl::open(config, None).unwrap();
    wait_for_the_plan("s0", Some((0, u64::MAX)), &node);
    let (addr, _server) = crate::harness::serve_node(node.clone()).await;
    let a = configured(it.dir.join("a"), &plane, node, addr);
    a.register().await.unwrap();
    a.report_all().await.unwrap();
    writes_to(&a, "of a client").await.unwrap();
    let d = agent_with(&it.dir.join("d"), "d", "http://plane", Vec::new());
    let d = over(plane.clone(), d.inner.config.clone());
    d.register().await.unwrap();
    rounds(&[&a, &d], 3).await;
    let good = d.shard_addr("s0").expect("the other node has a copy");
    it.c.register().await.unwrap();
    rounds(&[&a, &d, &it.c], 3).await;
    a.stop();
    let again = it.starts_again("empty again").await;
    connect(&again, &plane);
    again.register().await.unwrap();
    rounds(&[&again, &d, &it.c], 3).await;
    assert_closed(&again).await;
    // The way out is the copy of this shard, not the one of before.
    let why = again.served("s0").unwrap().node.closed_for().unwrap();
    assert!(
        why.contains("node \"d\" has") && !why.contains("node \"c\""),
        "{why}"
    );
    super::give_up_copy(&again.inner.config.data_dir, "", "s0").unwrap();
    rounds(&[&again, &d, &it.c], 3).await;
    let record_of = |plan: &ClusterPlan, node_id: &str| {
        let mut copies = plan.replicas.iter();
        copies.find(|it| it.node_id == node_id).unwrap().clone()
    };
    let leads = record_of(&plan_of(&plane).await, "d").role();
    assert_eq!(leads, ShardReplicaRole::Primary);
    install(&again, Source::PeerAddr(good), false)
        .await
        .unwrap();
    rounds(&[&again, &d, &it.c], 4).await;
    let plan = plan_of(&plane).await;
    let [here, there] = ["a", "d"].map(|it| record_of(&plan, it));
    assert_eq!(here.rows, there.rows);
    // `d` is lost, and an operator goes on with `a`, which has the same rows.
    d.stop();
    lose(&clock, &d, &[&again, &it.c]).await;
    force(&plane, "a").await;
    rounds(&[&again, &it.c], 10).await;
    assert_eq!(it.rows_of_c().await, ROWS);
    assert_eq!(here.first_log_id, there.first_log_id);
    it.end();
}

/// An image that says nothing of the shard that it is of can lack the rows here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_refuses_an_image_that_names_no_shard() {
    let it = Pair::not_compacted("other-rows-unnamed").await;
    let copy = it.c.served("s0").unwrap().node;
    let own = copy.first_log_id();
    assert_eq!(check_same_shard("s0", &copy, &own), Ok(()));
    let refused = check_same_shard("s0", &copy, "").unwrap_err();
    assert!(refused.contains("does not say"), "{refused}");
    drop(copy);
    it.end();
}

/// `c` got its copy while its machine still ran a version before the names, so its files
/// name no first log. It is in the log of the primary, and that one has a name: `c` takes
/// that, stays in the route and takes the next image.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_an_older_version_made_takes_the_name_of_its_primary() {
    let it = Pair::new("other-rows-upgraded", 2).await;
    let copy = it.c.served("s0").unwrap().node;
    let name = copy.first_log_id();
    assert!(!name.is_empty());
    // A compaction in the meantime hides nothing.
    for compactions in 0..2 {
        for _ in 0..compactions {
            it.compact().await;
            it.a.report_all().await.unwrap();
        }
        copy.forget_name();
        it.c.report_all().await.unwrap();
        assert_eq!(copy.first_log_id(), name);
        assert_eq!(it.record_of("c").await.first_log_id(), name);
        assert_eq!(check_same_shard("s0", &copy, &name), Ok(()));
    }
    // One whose log is not that of the primary keeps its rows without a name.
    copy.forget_name();
    let another = |placed: &mut super::PlacedShard| {
        placed.cursor_log = "of somebody else".into();
        placed.cursor_log_made_from = None;
    };
    it.c.update_placed("s0", another).unwrap();
    it.c.report_all().await.unwrap();
    assert_eq!(it.record_of("c").await.first_log_id.as_deref(), Some(""));
    let refused = check_same_shard("s0", &copy, &name).unwrap_err();
    assert!(refused.contains("began anew"), "{refused}");
    drop(copy);
    it.end();
}

/// A plane of a version before the names keeps none. The rows on its record of the node
/// here are those that the shard has, unless the shard is empty: then its disk is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_shard_stays_open_under_a_plane_that_keeps_no_names() {
    let dir = directory("older-plane");
    let a = agent_with(&dir, "a", "http://plane", Vec::new());
    let copy = |node_id: &str, name: Option<&str>| ShardReplicaState {
        shard_id: "s0".into(),
        node_id: node_id.into(),
        first_log_id: name.map(Into::into),
        rows: ROWS,
        ..Default::default()
    };
    for (others, is_empty, is_closed) in [
        (vec![], false, false),
        (vec![], true, true),
        (vec![copy("b", None)], false, false),
        (vec![copy("b", None)], true, true),
        (vec![copy("b", Some("other"))], false, true),
    ] {
        let case = format!("{others:?}, empty: {is_empty}");
        let mut replicas = others;
        replicas.push(copy("a", None));
        let plan = ClusterPlan {
            replicas,
            ..Default::default()
        };
        let lacks = a.begun_anew("s0", &plan, "one", is_empty).unwrap();
        assert_eq!(lacks.is_some(), is_closed, "{case}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
