//! `Bm25Search` and `HybridSearch` for words by their beginning, while a new
//! such word is added.

use super::boolean::{of_beginnings, of_clauses};
use super::hybrid::{ask, cold_over, hybrid};
use super::hybrid_shards::relayed;
use super::queries::answer;
use super::*;

/// One search of every route that reads the word list.
#[derive(Clone, Copy, Debug)]
enum Route {
    Body,
    Fields,
    Hybrid(FusionMode),
}

const ROUTES: [Route; 5] = [
    Route::Body,
    Route::Fields,
    Route::Hybrid(FusionMode::GlobalRank),
    Route::Hybrid(FusionMode::Decomposed),
    Route::Hybrid(FusionMode::Cascade),
];

/// The rows with their scores, and the words that were searched.
async fn sevens(route: Route, over: &CoordinatorServiceImpl) -> Result<String, Status> {
    let prefixes = vec![TermPrefix {
        prefix: "7".into(),
        max_expansions: 50,
    }];
    let search = match route {
        Route::Hybrid(mode) => {
            let search = HybridSearchRequest {
                text: "row".into(),
                prefixes,
                ..hybrid(mode)
            };
            return Ok(format!("{:?}", ask(over, &search).await?));
        }
        Route::Body => Bm25SearchRequest {
            text: "row".into(),
            k: 6,
            analysis: Some(body_spec()),
            prefixes,
            ..Default::default()
        },
        Route::Fields => Bm25SearchRequest {
            text: "row".into(),
            k: 6,
            fields: vec![QueryField {
                field: "body".into(),
                analysis: Some(body_spec()),
                weight: 1.0,
                prefixes,
                ..Default::default()
            }],
            ..Default::default()
        },
    };
    let found = over.bm25_search(Request::new(search)).await?.into_inner();
    let words = &found.prefix_expansions;
    Ok(format!("{:?} {words:?}", found.hits))
}

/// The word list and the statistics are read apart. An answer over the counts
/// with the new word and a list without it is of no state.
#[tokio::test(flavor = "multi_thread")]
async fn a_word_added_beside_a_search_for_beginnings_is_in_all_of_it_or_none() {
    for (relay, route) in [false, true]
        .into_iter()
        .flat_map(|relay| ROUTES.map(|route| (relay, route)))
    {
        for passed in 0.. {
            let case = format!("{route:?}, relay {relay}, a new word before call {passed}");
            let fleet = fleet().await;
            let mut links = fleet.links.clone();
            if relay {
                links[0] = relayed(&links[0]).await;
            }
            let before = sevens(route, &cold_over(&links, false)).await.expect(&case);
            let node = fleet.nodes[0].clone();
            let write = async move { document(&node, "row 7new 7new").await };
            fleet.faults[0].change_after_any(passed, write);
            let read = sevens(route, &cold_over(&links, false)).await;
            if !fleet.faults[0].changed() {
                assert!(passed > 2, "{case}: the shard got too few calls");
                break;
            }
            let after = sevens(route, &cold_over(&links, false)).await.unwrap();
            assert_ne!(after, before, "{case}");
            // Beside a relay it is refused at first, and read again.
            let read = read.expect(&case);
            assert!(read == before || read == after, "{case}: {read}");
        }
    }
}

pub(super) async fn document(node: &Arc<NodeServiceImpl>, text: &str) {
    let mut link = NodeLink::local(node.clone());
    let row = AddDocumentsRequest {
        open_from: link.health_now().await.waits_for_vector,
        text: text.into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    link.add_documents(tokio_stream::iter([row])).await.unwrap();
}

/// Every search lists the words in the call that pins its versions, a `Query`
/// also for its boosts and the clauses of a boolean tree.
#[tokio::test(flavor = "multi_thread")]
async fn no_search_asks_for_the_words_by_themselves() {
    let fleet = fleet().await;
    let mut links = fleet.links.clone();
    links[1] = relayed(&links[1]).await;
    let over = cold_over(&links, false);
    for route in ROUTES {
        sevens(route, &over).await.unwrap();
    }
    let queries = of_beginnings().into_iter().chain(of_clauses());
    let mut listed = 0;
    for (name, query) in queries.filter(|(name, _)| name.contains("beginning")) {
        let found = answer(&over, &query).await.expect(name);
        assert!(!found.prefix_expansions.is_empty(), "{name}");
        listed += found.prefix_expansions.len();
    }
    assert_eq!(listed, 4, "one a query, and one for the boost");
    for faults in &fleet.faults {
        assert_eq!(faults.calls("ExpandTermPrefix"), 0);
        assert!(faults.calls("TermStats") > 0);
    }
}

/// A node and a relay list with the version what they list by themselves.
#[tokio::test(flavor = "multi_thread")]
async fn the_words_with_a_version_are_those_of_the_dictionary() {
    let fleet = fleet().await;
    let relay = relayed(&fleet.links[0]).await;
    let lookup = |field: &str, cap| TermPrefixLookup {
        field: field.into(),
        prefix: "7".into(),
        cap,
    };
    let prefixes = vec![lookup("body", 50), lookup("body", 2), lookup("none", 50)];
    for mut link in [fleet.links[0].clone(), relay] {
        let probe = TermStatsRequest {
            version_only: true,
            prefixes: prefixes.clone(),
            ..Default::default()
        };
        let told = link.term_stats(probe.clone()).await.unwrap().into_inner();
        assert!(told.stats_epoch > 0);
        assert_eq!(told.prefix_matches.len(), prefixes.len());
        for (asked, told) in prefixes.iter().zip(told.prefix_matches) {
            let alone = ExpandTermPrefixRequest {
                field: asked.field.clone(),
                prefix: asked.prefix.clone(),
                cap: asked.cap,
                ..Default::default()
            };
            let alone = link.expand_term_prefix(alone).await.unwrap().into_inner();
            let told = (told.terms, told.count, told.known);
            assert_eq!(told, (alone.terms, alone.count, alone.known), "{asked:?}");
        }
        let counting = TermStatsRequest {
            version_only: false,
            ..probe
        };
        let refused = link.term_stats(counting).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    }
}

/// No shard has more words than the cap, but together they have one more.
#[tokio::test(flavor = "multi_thread")]
async fn words_within_the_cap_of_each_shard_may_exceed_it_together() {
    let fleet = fleet().await;
    for (shard, node) in fleet.nodes.iter().enumerate() {
        document(node, &format!("row 7only{shard}")).await;
    }
    let search = |cap| Bm25SearchRequest {
        text: "row".into(),
        k: 3,
        analysis: Some(body_spec()),
        prefixes: vec![TermPrefix {
            prefix: "7only".into(),
            max_expansions: cap,
        }],
        ..Default::default()
    };
    let all = fleet.nodes.len();
    let over = cold_over(&fleet.links, false);
    let found = over.bm25_search(Request::new(search(all as u32))).await;
    let found = found.unwrap().into_inner();
    assert_eq!(found.prefix_expansions[0].terms.len(), all);
    let refused = over.bm25_search(Request::new(search(all as u32 - 1))).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    let told = format!("expands to {all} terms across the fleet");
    assert!(refused.message().contains(&told), "{refused}");
}
