//! `Bm25Search` and `HybridSearch` for words by their beginning, while a new
//! such word is added.

use super::hybrid::{ask, cold_over, hybrid};
use super::hybrid_shards::relayed;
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

async fn document(node: &Arc<NodeServiceImpl>, text: &str) {
    let row = AddDocumentsRequest {
        text: text.into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let mut link = NodeLink::local(node.clone());
    link.add_documents(tokio_stream::iter([row])).await.unwrap();
}
