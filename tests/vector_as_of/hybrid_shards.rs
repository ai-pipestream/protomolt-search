//! Hybrid searches whose shards do not all take part alike: one outside a
//! cascade's pool, one that grows, one behind a relay.

use pipestream_search::harness;
use pipestream_search::http2::{dialed, Keepalive};
use pipestream_search::placement::{Placement, PlacementNodeConfig, PlacementTreeConfig};

use super::hybrid::{ask, cold, cold_over, hybrid, Answer};
use super::queries::answer;
use super::*;

/// Add one row with this text and vector.
pub(super) async fn one(node: &Arc<NodeServiceImpl>, text: &str, vector: Vec<f32>) {
    let mut link = NodeLink::local(node.clone());
    let row = AddDocumentsRequest {
        open_from: link.health_now().await.waits_for_vector,
        text: text.into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    link.add_documents(tokio_stream::iter([row])).await.unwrap();
    let vectors = AddVectorsRequest::vectors_only(vector, DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(&link, tokio_stream::iter([vectors]))
        .await
        .unwrap();
}

/// Calls to the node behind `below` that pass a relay, which names no rows.
pub(super) async fn relayed(below: &NodeLink) -> NodeLink {
    let name = "in-process://below";
    let below = CoordinatorServiceImpl::new(vec![name.into()]).with_link(name, below.clone());
    let (relay, _service, _server) = harness::start_relay_over(below).await;
    let relay = tonic::transport::Endpoint::from_shared(relay).unwrap();
    let relay = dialed(relay, Keepalive::default().timeout).await;
    NodeLink::remote(relay.unwrap())
}

fn rows(answer: &Answer) -> Vec<u64> {
    answer.iter().map(|(row, ..)| *row).collect()
}

/// The two rows of the pool are shard 1's: one holds `apple`, one `pear`. Then
/// shard 0 gets rows with `apple` far from the query, which makes `pear` the
/// rarer word: statistics cached before that rank the two the wrong way.
#[tokio::test(flavor = "multi_thread")]
async fn a_cascade_sees_writes_to_a_shard_outside_its_pool() {
    for relay in [false, true] {
        let fleet = fleet().await;
        one(&fleet.nodes[1], "apple", target()).await;
        one(&fleet.nodes[1], "pear", target()).await;
        one(&fleet.nodes[0], "pear", unit_vectors(1, DIM, 900)).await;
        let mut links = fleet.links.clone();
        if relay {
            links[0] = relayed(&links[0]).await;
        }
        let search = HybridSearchRequest {
            text: "apple pear".into(),
            k: 2,
            ..hybrid(FusionMode::Cascade)
        };
        let cached = cold_over(&links, false);
        let before = ask(&cached, &search).await.unwrap();
        for seed in 0..30 {
            let far = unit_vectors(1, DIM, 1000 + seed);
            one(&fleet.nodes[0], "apple", far).await;
        }
        let now = ask(&cold_over(&links, false), &search).await.unwrap();
        assert_ne!(rows(&before), rows(&now), "the writes turn the order round");
        let answer = ask(&cached, &search).await.unwrap();
        assert_eq!(answer, now, "relay {relay}");
    }
}

/// Rows better than every other, added while a cascade runs under cached
/// statistics, are in the answer or were not counted: the pool is of the
/// state the scores are of. A shard that names rows is scanned under its
/// claim, so its scan is refused before it runs and never made twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_cascade_returns_the_rows_its_statistics_count() {
    for relay in [false, true] {
        for rpc in ["SearchShard", "Bm25Rescore"] {
            let case = format!("relay {relay}, rows added before {rpc}");
            let fleet = fleet().await;
            let mut links = fleet.links.clone();
            if relay {
                links[0] = relayed(&links[0]).await;
            }
            let search = hybrid(FusionMode::Cascade);
            let cached = cold_over(&links, false);
            let before = ask(&cached, &search).await.unwrap();
            let node = fleet.nodes[0].clone();
            let write = async move { one(&node, "row 5", target()).await };
            fleet.faults[0].change_after(rpc, 0, write);
            let scans = fleet.faults[1].calls("SearchShard");
            let answer = ask(&cached, &search).await.expect(&case);
            assert!(fleet.faults[0].changed(), "{case}");
            let after = ask(&cold_over(&links, false), &search).await.unwrap();
            assert_ne!(after, before, "{case}");
            let counted_before = !relay && rpc == "Bm25Rescore";
            let expected = if counted_before { &before } else { &after };
            assert_eq!(&answer, expected, "{case}");
            // The first search of the case, this one, and the last.
            let scans = fleet.faults[1].calls("SearchShard") - scans;
            assert_eq!(scans, if counted_before { 2 } else { 3 }, "{case}");
        }
    }
}

/// Rows with the search's words, added after the statistics, stay out of the
/// lexical leg of every mode, also when that leg is deeper than the shard.
#[tokio::test(flavor = "multi_thread")]
async fn rows_added_since_stay_out_of_a_deep_lexical_leg() {
    let modes = [
        (FusionMode::GlobalRank, "ShardLegs"),
        (FusionMode::ScoreBlend, "ShardLegs"),
        (FusionMode::Decomposed, "ShardLegs"),
        (FusionMode::TwoLevel, "HybridShard"),
    ];
    for (mode, rpc) in modes {
        for filter in ["", "color == 'red'"] {
            let fleet = fleet().await;
            let mut search = HybridSearchRequest {
                k: 200,
                filter: filter.into(),
                ..hybrid(mode)
            };
            search.legs.as_mut().unwrap().leg_k = 300;
            let before = ask(&cold(&fleet, true), &search).await.unwrap();
            let node = fleet.nodes[0].clone();
            let write = async move { add(&node, [target(), target()].concat(), 1 << 40).await };
            fleet.faults[0].change_after(rpc, 0, write);
            let answer = ask(&cold(&fleet, true), &search).await.unwrap();
            assert!(fleet.faults[0].changed());
            assert_eq!(answer, before, "{mode:?} {filter:?}");
        }
    }
}

/// A shard that names its rows, beside a relay that names none. No call names
/// any then, so the scan and the scoring of the first are of one state only
/// when it takes its claim: a write before the scan starts the search again.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_beside_a_relay_is_read_at_one_state() {
    for rpc in ["SearchShard", "Bm25Rescore"] {
        let fleet = fleet().await;
        let links = [fleet.links[0].clone(), relayed(&fleet.links[1]).await];
        let search = hybrid(FusionMode::Cascade);
        let before = ask(&cold_over(&links, false), &search).await.unwrap();
        let node = fleet.nodes[0].clone();
        let write = async move { one(&node, "row 5", target()).await };
        fleet.faults[0].change_after(rpc, 0, write);
        let answer = ask(&cold_over(&links, false), &search).await.unwrap();
        assert!(fleet.faults[0].changed(), "{rpc}");
        let after = ask(&cold_over(&links, false), &search).await.unwrap();
        assert_ne!(after, before, "{rpc}");
        assert_eq!(answer, after, "a write before {rpc}");
    }
}

/// A coordinator that has cached nothing, whose shard 0 holds only `red` rows
/// by its placement, so a search for others does not score there.
fn placed(fleet: &Fleet) -> CoordinatorServiceImpl {
    placed_over(&fleet.links)
}

pub(super) fn placed_over(links: &[NodeLink]) -> CoordinatorServiceImpl {
    placing(cold_over(links, true))
}

/// `coordinator`, with the red rows on its first shard and the rest on the other.
pub(super) fn placing(coordinator: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
    let node = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.into(),
        cel: cel.map(str::to_string),
        shards: 1,
        ..Default::default()
    };
    let tree = PlacementTreeConfig {
        column: "placement".into(),
        level_bits: 0,
        nodes: vec![node("red", Some("color == 'red'")), node("rest", None)],
    };
    let placement = Placement::validate(&tree).unwrap();
    let codes = ["red", "rest"].map(|name| Some(placement.leaf_by_name(name).unwrap().code));
    coordinator
        .with_topology_generation(1)
        .with_shard_pruning(true)
        .with_hot_topology_placed(vec![Some((0, u64::MAX)); 2], Some((tree, codes.to_vec())))
        .unwrap()
}

/// The words of a shard the filter rules out count in every score, so cached
/// statistics are checked there too, in every mode that ranks by words.
#[tokio::test(flavor = "multi_thread")]
async fn writes_to_a_shard_a_filter_rules_out_change_the_scores() {
    let fleet = fleet().await;
    let coordinator = placed(&fleet);
    let calls = ["ShardLegs", "HybridShard", "Bm25Query", "Bm25QueryStream"];
    let scored = || calls.map(|rpc| fleet.faults[0].calls(rpc));
    let words = Bm25SearchRequest {
        text: "row 5".into(),
        k: K,
        analysis: Some(body_spec()),
        filter: "color == 'blue'".into(),
        ..Default::default()
    };
    let bm25 = async |service: &CoordinatorServiceImpl| -> Vec<(u64, u32)> {
        let answer = service.bm25_search(Request::new(words.clone())).await;
        let hits = answer.unwrap().into_inner().hits;
        let hits = hits.iter().map(|hit| (hit.doc_id, hit.score.to_bits()));
        hits.collect()
    };
    let modes = [
        FusionMode::GlobalRank,
        FusionMode::ScoreBlend,
        FusionMode::TwoLevel,
        FusionMode::Decomposed,
        FusionMode::Cascade,
    ];
    for mode in modes {
        let search = HybridSearchRequest {
            filter: words.filter.clone(),
            ..hybrid(mode)
        };
        let before = ask(&coordinator, &search).await.unwrap();
        one(&fleet.nodes[0], "row 5", target()).await;
        let answer = ask(&coordinator, &search).await.unwrap();
        let now = ask(&placed(&fleet), &search).await.unwrap();
        assert_ne!(now, before, "{mode:?}");
        assert_eq!(answer, now, "{mode:?}");
    }
    let before = bm25(&coordinator).await;
    one(&fleet.nodes[0], "row 5", target()).await;
    let answer = bm25(&coordinator).await;
    let now = bm25(&placed(&fleet)).await;
    assert_ne!(now, before);
    assert_eq!(answer, now);
    assert_eq!(scored(), [0; 4], "the shard is not asked for scores");
}

/// The same of a `Query` with words and a filter, as a Boolean root and as a
/// composite, also when a relay holds the shard and names no rows.
#[tokio::test(flavor = "multi_thread")]
async fn writes_to_a_shard_a_filter_rules_out_change_a_query() {
    let words = || {
        selection_query::Node::Search(SearchQuery {
            id: "w".into(),
            query: Some(search_query::Query::Lexical(LexicalQuery {
                text: "row 5".into(),
                analysis: Some(body_spec()),
                ..Default::default()
            })),
        })
    };
    let blue = || {
        selection_query::Node::Filter(FilterQuery {
            id: "f".into(),
            predicate: Some(filter_query::Predicate::Cel("color == 'blue'".into())),
        })
    };
    let both = || [words(), blue()].map(|node| SelectionQuery { node: Some(node) });
    let boolean = selection_query::Node::Boolean(BooleanQuery {
        must: both().to_vec(),
        ..Default::default()
    });
    let composite = selection_query::Node::Composite(CompositeSearchStrategy {
        operator: SelectionOperator::And as i32,
        clauses: both().to_vec(),
        ..Default::default()
    });
    for (what, node) in [("boolean", boolean), ("composite", composite)] {
        let query = QueryRequest {
            selection: Some(SelectionQuery { node: Some(node) }),
            k: K,
            ..Default::default()
        };
        for relay in [false, true] {
            let case = format!("{what}, relay {relay}");
            let fleet = fleet().await;
            let mut links = fleet.links.clone();
            if relay {
                links[0] = relayed(&links[0]).await;
            }
            let coordinator = placed_over(&links);
            let before = answer(&coordinator, &query).await.expect(&case).hits;
            assert!(!before.is_empty(), "{case}");
            one(&fleet.nodes[0], "row 5", target()).await;
            let after = answer(&coordinator, &query).await.expect(&case).hits;
            let now = answer(&placed_over(&links), &query).await.unwrap().hits;
            assert_ne!(now, before, "{case}");
            assert_eq!(after, now, "{case}");
        }
    }
}

/// Beside a relay no call names rows, so the versions of a boosted hybrid are
/// read again at its end: a row deleted between its hits and their boost may
/// not stay in the answer without its boost.
#[tokio::test(flavor = "multi_thread")]
async fn a_boosted_hybrid_beside_a_relay_reads_one_version() {
    let modes = [
        FusionMode::GlobalRank,
        FusionMode::ScoreBlend,
        FusionMode::Decomposed,
        FusionMode::Cascade,
    ];
    for (behind, mode) in [0, 1].into_iter().flat_map(|b| modes.map(|mode| (b, mode))) {
        let search = HybridSearchRequest {
            boost: Some(BoostRescore {
                text: "row".into(),
                boost_weight: 3.0,
                ..Default::default()
            }),
            ..hybrid(mode)
        };
        for passed in 0.. {
            let case = format!("relay before {behind}, {mode:?}, a delete before call {passed}");
            let fleet = fleet().await;
            let mut links = fleet.links.clone();
            links[behind] = relayed(&links[behind]).await;
            let before = ask(&cold_over(&links, false), &search).await.expect(&case);
            let gone = before.iter().map(|hit| hit.0).find(|row| *row < 1000);
            let node = fleet.nodes[0].clone();
            let gone = gone.expect(&case);
            fleet.faults[0]
                .change_after_any(passed, async move { delete(&node, vec![gone]).await });
            let answer = ask(&cold_over(&links, false), &search).await;
            if !fleet.faults[0].changed() {
                assert!(passed > 4, "{case}: the shard got too few calls");
                break;
            }
            let after = ask(&cold_over(&links, false), &search).await.unwrap();
            assert_ne!(after, before, "{case}");
            // Refused at first, and read again at the new version.
            let answer = answer.expect(&case);
            assert!(answer == before || answer == after, "{case}: {answer:?}");
        }
    }
}

/// A relay names no rows, so a query over one is of one state only when its
/// shards still stand where they did: it is refused otherwise.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_over_a_relay_is_of_one_state_or_refused() {
    let grouped = QueryRequest {
        collapse: Some(CollapseSpec {
            column: "parent_id".into(),
            ..Default::default()
        }),
        ..super::queries::of(super::queries::words("row 5"))
    };
    let fleet = fleet().await;
    let links = [relayed(&fleet.links[0]).await, fleet.links[1].clone()];
    let mut refused = 0;
    for passed in 1.. {
        let case = format!("a write before call {passed}");
        let before = answer(&cold_over(&links, false), &grouped).await.unwrap();
        let gone = before.hits.iter().find(|hit| hit.doc_id < 1000);
        let write = overtake(fleet.nodes[0].clone(), gone.expect(&case).doc_id);
        fleet.faults[0].change_after_any(passed, write);
        let read = answer(&cold_over(&links, false), &grouped).await;
        if !fleet.faults[0].changed() {
            break;
        }
        let after = answer(&cold_over(&links, false), &grouped).await.unwrap();
        assert_ne!(after, before, "{case}");
        match read {
            Ok(read) => assert!(read == before || read == after, "{case}: {read:?}"),
            Err(error) => {
                let code = error.code();
                assert_eq!(code, tonic::Code::FailedPrecondition, "{case}: {error}");
                refused += 1;
            }
        }
    }
    assert!(refused > 1, "{refused} writes fell between two reads");
}
