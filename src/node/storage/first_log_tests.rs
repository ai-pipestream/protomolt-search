//! Which first log a shard names once it has the rows of an image.

use super::*;

impl NodeServiceImpl {
    /// Leave the shard as a version before the names does.
    pub(crate) fn forget_name(&self) {
        let mut shard = crate::node::write_shard(&self.state);
        shard.wal.as_mut().unwrap().forget_name();
    }
}

/// The image of `source`, installed on a shard with `rows` rows of its own. Returns
/// what that shard named before and names now, also after another start.
fn names(source: &NodeServiceImpl, rows: u64, becomes: Becomes) -> (String, String) {
    let config = shard_config("first-log", 0);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    if rows > 0 {
        append_rows(&node, "its own", rows);
        node.flush_index().unwrap();
    }
    let before = node.first_log_id();
    let staged = generation_tmp_dir(config.index_path.as_ref().unwrap());
    let exported = source.export_snapshot_blocking(&staged).unwrap();
    let manifest = RepositoryManifest::from_pb(&exported.manifest.unwrap()).unwrap();
    assert_eq!(manifest.wal_first_log_id, source.first_log_id());
    node.check_staged_repository(&staged, &manifest).unwrap();
    node.apply_segment_snapshot(&staged, &manifest, becomes)
        .unwrap();
    let after = node.first_log_id();
    drop(node);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(node.first_log_id(), after);
    drop(node);
    remove_shard(&config);
    (before, after)
}

/// Without rows, too, a shard that its node knows to be the right one is still that.
#[test]
fn a_new_shard_that_is_the_right_one_keeps_its_first_log() {
    let config = shard_config("first-log-of-another", 0);
    let source = NodeServiceImpl::open(config.clone(), None).unwrap();
    let own = shard_config("first-log-known", 0);
    let node = NodeServiceImpl::open(own.clone(), None).unwrap();
    let becomes_another = || node.becomes_that_of_an_image(&read_shard(&node.state));
    assert!(becomes_another());
    // The name that somebody read before an image came.
    assert!(!node.is_the_one(&source.first_log_id()) && becomes_another());
    assert!(node.is_the_one(&node.first_log_id()) && !becomes_another());
    node.close_for(None);
    assert!(!becomes_another());
    // Closed as one that began anew.
    node.close_for(Some("it has no files".into()));
    node.close_for(None);
    assert!(becomes_another());
    drop((source, node));
    remove_shard(&config);
    remove_shard(&own);
}

struct NobodyAsks;

#[tonic::async_trait]
impl KnowsTheRows for NobodyAsks {
    async fn lacks_now(&self) -> Result<Option<Lacks>, String> {
        unreachable!("no operator gives rows up here")
    }

    fn goes_on_without(&self) -> Result<(), String> {
        unreachable!("no operator gives rows up here")
    }
}

/// What the shard lacked while it was closed says nothing about a later image.
#[test]
fn a_shard_that_is_open_again_lacks_nothing() {
    let config = shard_config("first-log-lacks-nothing", 0);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    let own = node.first_log_id();
    let image = crate::snapshot_repository::tests::manifest();
    let name = || node.first_log_with(&read_shard(&node.state), &image, &GivenBy::default());
    let copy = crate::pb::ShardReplicaState {
        node_id: "a".into(),
        rows: 3,
        ..Default::default()
    };
    let lacks = Lacks {
        node_id: "a".into(),
        first_log_id: Some("first".into()),
        copies: vec![copy],
    };
    node.close_without_rows("it has no files".into(), lacks, Arc::new(NobodyAsks));
    assert!(name().is_err());
    node.close_for(None);
    assert!(node.is_the_one(&own));
    assert_eq!(name().unwrap(), own);
    drop(node);
    remove_shard(&config);
}

/// Knows that a shard without a name of its own yet should be the one named here.
struct Knows(Lacks);

#[tonic::async_trait]
impl KnowsTheRows for Knows {
    async fn lacks_now(&self) -> Result<Option<Lacks>, String> {
        Ok(Some(self.0.clone()))
    }

    fn goes_on_without(&self) -> Result<(), String> {
        Err("it lacks no row".into())
    }
}

/// The plane can know another shard as the one that counts by the time that an operator
/// gives rows up. With the name of that one no row was given up.
#[tokio::test]
async fn rows_are_given_up_by_what_the_plane_says_now() {
    let config = shard_config("first-log-asked", 0);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    let named = |name: &str| Lacks {
        node_id: "a".into(),
        first_log_id: Some(name.into()),
        copies: Vec::new(),
    };
    let agent = Arc::new(Knows(named(&node.first_log_id())));
    node.close_without_rows("it has no files".into(), named("another"), agent);
    assert!(node.note_rows_given_up().is_err());
    let accepting = GivenBy {
        accepts_loss: true,
        ..Default::default()
    };
    let given = node.ask_what_it_lacks(accepting).await.unwrap();
    assert_eq!(given.asked, Some(named(&node.first_log_id())));
    node.note_rows_given_up().unwrap();
    drop(node);
    remove_shard(&config);
}

/// A copy is the shard whose rows it has. Rows that somebody gives a shard do not make
/// it another one, or its good copies would refuse them. But a shard without rows,
/// like one whose disk was lost, is that of the image.
#[test]
fn a_shard_names_the_first_log_of_its_image() {
    let config = shard_config("first-log-source", 0);
    let source = NodeServiceImpl::open(config.clone(), None).unwrap();
    append_rows(&source, "of the image", 3);
    source.flush_index().unwrap();
    let of_the_image = source.first_log_id();
    assert!(!of_the_image.is_empty());
    let the_same = || Becomes::TheSame(Default::default());
    for (rows, becomes, takes_it) in [
        (0, Becomes::ACopy, true),
        (2, Becomes::ACopy, true),
        (0, the_same(), true),
        (2, the_same(), false),
    ] {
        let (before, after) = names(&source, rows, becomes.clone());
        assert!(!before.is_empty() && before != of_the_image);
        let expected = if takes_it { &of_the_image } else { &before };
        assert_eq!(&after, expected, "{rows} {becomes:?}");
    }
    drop(source);
    remove_shard(&config);
}
