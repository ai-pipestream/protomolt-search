//! A walk that lands in a pocket, a few near-equal rows that link to each
//! other only, goes on from the graph's entry instead of ending there: at
//! once and streamed, filtered, and with an opportunistic phase. A walk
//! that a floor ended is left alone.

use std::sync::atomic::Ordering as Atomic;

use super::super::distance::Kernel;
use super::super::graph::Store;
use super::live_floor::stream;
use super::*;
use crate::vector::{FloorPruneSpec, PatienceSpec, PatienceWindow};

const DIM: usize = 16;
const ROWS: usize = 3_000;
const K: usize = 50;
const POCKET: usize = 6;
const NEARER: usize = 60;
const GROUP: usize = 480;

/// The rows layer-0 links lead to from `node`, itself among them.
fn reached_from(index: &HnswIndex, node: u32) -> usize {
    with_view!(index, |view| {
        let mut seen = vec![false; view.n()];
        let (mut queue, mut links) = (vec![node], Vec::new());
        seen[node as usize] = true;
        let mut at = 0;
        while at < queue.len() {
            view.copy_links(queue[at], 0, None, &mut links);
            at += 1;
            for &next in &links {
                if !std::mem::replace(&mut seen[next as usize], true) {
                    queue.push(next);
                }
            }
        }
        queue.len()
    })
}

/// A graph over random rows in which a row of the upper layers leads only
/// into a closed group of rows, and that row as the query.
struct Pocketed {
    index: HnswIndex,
    vectors: Vec<f32>,
    query: Vec<f32>,
}

/// The row's nearest rows link to each other only.
fn pocketed() -> Pocketed {
    closed_group(0x90C_4E7, POCKET, |nearest| {
        let others = |node| nearest.iter().copied().filter(move |other| *other != node);
        let links = |&node| (node, others(node).collect());
        nearest.iter().map(links).collect()
    })
}

/// The row and every fifth of the `GROUP` rows after its `NEARER` nearest
/// link in a chain that comes closer with every row, so a walk with a beam of
/// `K` expands them all and ends with a full beam and an empty frontier.
fn grouped() -> Pocketed {
    closed_group(2, NEARER + GROUP, |nearest| {
        let mut chain = vec![nearest[0]];
        chain.extend(nearest[NEARER..].iter().step_by(5).rev());
        let next = chain.iter().skip(1).map(|&row| vec![row]).chain([vec![]]);
        chain.iter().copied().zip(next).collect()
    })
}

/// A graph over random rows of `seed` in which `rewire`, given the
/// `nearest` rows to the query, best first, replaces layer-0 links.
fn closed_group(
    seed: u64,
    nearest: usize,
    rewire: impl Fn(&[u32]) -> Vec<(u32, Vec<u32>)>,
) -> Pocketed {
    let vectors = corpus(ROWS, DIM, seed);
    let cfg = config(BuildMode::FixedOrder);
    let mut store = Store::new(
        DIM,
        cfg.m as usize,
        cfg.ef_construction as usize,
        cfg.seed,
        Kernel::detect(),
    );
    store.append_unlinked(&vectors).unwrap();
    let links = store.build_links(false).unwrap();
    let entry = links.entry_state().0;
    let center = (0..ROWS as u32)
        .find(|&node| node != entry && links.level[node as usize] > 0)
        .unwrap();
    let query = vectors[center as usize * DIM..][..DIM].to_vec();
    let group = rewire(&exact_top(&vectors, DIM, &query, nearest));
    assert!(group.iter().all(|(node, _)| *node != entry));
    for (node, others) in &group {
        let list = *node as usize * (2 * cfg.m as usize + 1);
        for (at, &other) in others.iter().enumerate() {
            links.links0[list + 1 + at].store(other, Atomic::Relaxed);
        }
        links.links0[list].store(others.len() as u32, Atomic::Relaxed);
    }
    store.install_links(links);
    let index = HnswIndex {
        dim: DIM,
        config: cfg,
        kernel: Kernel::detect(),
        backing: super::super::Backing::Heap(store),
        largest_norm: Default::default(),
    };
    assert_eq!(index.unreachable_from_entry(), 0);
    assert_eq!(reached_from(&index, center), group.len());
    Pocketed {
        index,
        vectors,
        query,
    }
}

fn assert_nearly_exact(found: &[u32], truth: &[u32], case: &str) {
    let right = truth.iter().filter(|row| found.contains(row)).count();
    assert!(
        right * 100 >= truth.len() * 96,
        "{case}: {right} of {} right rows",
        truth.len()
    );
}

#[test]
fn a_walk_that_lands_in_a_pocket_finds_the_rows_outside_it() {
    let Pocketed {
        index,
        vectors,
        query,
    } = pocketed();
    let options = || VectorSearchOptions::new().with_candidate_depth(K);
    let truth = exact_top(&vectors, DIM, &query, K);
    let (hits, answer) = index.search_with_stats(&query, K, K, options()).unwrap();
    let rows: Vec<u32> = hits.iter().map(|hit| hit.0).collect();
    assert_nearly_exact(&rows, &truth, "at once");
    assert_eq!(answer.stats.restarts, 1, "the walk set out again once");

    let streamed = stream(&index, &query, options().with_top_rows(K), None);
    assert!(streamed.summary.completed);
    let rows: Vec<u32> = streamed.emitted.keys().map(|row| *row as u32).collect();
    assert_nearly_exact(&rows, &truth, "streamed");
    assert_eq!(streamed.summary.parts.entry_restarts, 1);

    let allow: Vec<bool> = (0..ROWS).map(|row| row % 3 != 1).collect();
    let truth: Vec<u32> = exact_top_masked(&vectors, DIM, &query, &allow, K)
        .into_iter()
        .map(|hit| hit.0)
        .collect();
    for regime in [None, Some(FilterRegime::Plain)] {
        let mut filtered = options().with_mask(&allow);
        filtered.filter_regime = regime;
        let (hits, _) = index.search_with_stats(&query, K, K, filtered).unwrap();
        let rows: Vec<u32> = hits.iter().map(|hit| hit.0).collect();
        assert_nearly_exact(&rows, &truth, "filtered");
    }
}

/// The beam is full of the group's rows, all worse than the right ones.
#[test]
fn a_walk_that_fills_its_beam_in_a_closed_group_finds_the_rows_outside_it() {
    let Pocketed {
        index,
        vectors,
        query,
    } = grouped();
    let truth = exact_top(&vectors, DIM, &query, K);
    let patience = PatienceSpec {
        saturation: 1.0,
        saturation_ppm: None,
        patience: 8,
        ascent_gate: 0,
        window: PatienceWindow::TopK,
    };
    for patience in [PatienceSpec::OFF, patience] {
        let options = VectorSearchOptions::new()
            .with_candidate_depth(K)
            .with_patience(patience);
        let (hits, answer) = index.search_with_stats(&query, K, K, options).unwrap();
        let rows: Vec<u32> = hits.iter().map(|hit| hit.0).collect();
        assert_nearly_exact(&rows, &truth, "at once");
        assert_eq!(answer.stats.restarts, 1, "the walk set out again once");
        let streamed = stream(&index, &query, options.with_top_rows(K), None);
        let rows: Vec<u32> = streamed.emitted.keys().map(|row| *row as u32).collect();
        assert_nearly_exact(&rows, &truth, "streamed");
        assert_eq!(streamed.summary.parts.entry_restarts, 1);
    }
}

/// The score every row must reach is the pocket's best in one case, so the
/// floor prunes the rest of the pocket and that is the end of the walk. In
/// the other it is the last right row's: the floor prunes nothing in the
/// pocket, and must not prune the way back from the entry either.
#[test]
fn only_a_walk_that_no_floor_ended_starts_over() {
    let Pocketed {
        index,
        vectors,
        query,
    } = pocketed();
    let prune = FloorPruneSpec {
        enabled: true,
        floor_k: K,
        share_ppm: 1_000_000,
        greediness_ppm: 1_000_000,
        clamp_min: 1,
    };
    let truth = exact_top(&vectors, DIM, &query, K);
    let score = |row: u32| crate::exact_vectors::dot(&vectors[row as usize * DIM..][..DIM], &query);
    let pruned = VectorSearchOptions::new()
        .with_candidate_depth(K)
        .with_floor_prune(prune);
    let ended = score(truth[0]);
    let open = score(truth[K - 1]);
    let at = |floor: f32| pruned.with_prune_floor(floor);

    let (hits, answer) = index.search_with_stats(&query, K, K, at(ended)).unwrap();
    assert!(answer.floor_pruned && hits.len() <= POCKET);
    assert_eq!(answer.stats.restarts, 0, "a floor that ended the walk");
    let (hits, _) = index.search_with_stats(&query, K, K, at(open)).unwrap();
    let rows: Vec<u32> = hits.iter().map(|hit| hit.0).collect();
    assert_nearly_exact(&rows, &truth, "under a floor");

    let rows = |options: VectorSearchOptions<'static>| -> Vec<u32> {
        let streamed = stream(&index, &query, options.with_top_rows(K), None);
        streamed.emitted.keys().map(|row| *row as u32).collect()
    };
    for hops in [None, Some(8)] {
        let with_hops = |floor: f32| match hops {
            Some(hops) => at(floor).with_opportunistic_hops(hops),
            None => at(floor),
        };
        assert!(rows(with_hops(ended)).len() < K, "{hops:?} hops");
        assert_nearly_exact(&rows(with_hops(open)), &truth, "streamed under a floor");
    }
}

/// The builder makes pockets itself where rows repeat: a row keeps no
/// neighbor that is as close to one it already keeps, so equal rows are
/// each other's only links once their lists have been full.
#[test]
fn walks_get_out_of_the_pockets_the_builder_makes() {
    for copies in [2, 4] {
        let mut vectors = corpus(ROWS, DIM, 0x90C_4E8);
        for first in (0..ROWS / 4).step_by(copies) {
            for copy in 1..copies {
                vectors.copy_within(first * DIM..(first + 1) * DIM, (first + copy) * DIM);
            }
        }
        let cfg = HnswConfig {
            m: 8,
            ..config(BuildMode::FixedOrder)
        };
        let mut index = HnswIndex::new(DIM, cfg).unwrap();
        index.add(&vectors, DIM).unwrap();
        index.prepare().unwrap();
        let pockets: Vec<u32> = (0..ROWS as u32)
            .filter(|&node| reached_from(&index, node) < K)
            .collect();
        assert!(!pockets.is_empty(), "no pocket with {copies} copies");
        for node in pockets {
            let query = &vectors[node as usize * DIM..][..DIM];
            let options = VectorSearchOptions::new();
            let (hits, _) = index.search_with_stats(query, K, K, options).unwrap();
            assert_eq!(hits.len(), K, "row {node}, {copies} copies");
        }
    }
}

/// A share-sized first beam ends in the pocket, full or not, and the
/// widened walk goes on from the entry.
#[test]
fn a_walk_that_widens_gets_out_of_a_pocket() {
    let Pocketed {
        index,
        vectors,
        query,
    } = pocketed();
    let truth = exact_top(&vectors, DIM, &query, K);
    let prune = FloorPruneSpec {
        enabled: true,
        floor_k: K,
        share_ppm: 100_000,
        greediness_ppm: 1_000_000,
        clamp_min: 1,
    };
    for (lambda, spare) in [(0.0, 0.0), (0.0, 0.1), (1.0, 0.4), (16.0, 0.4)] {
        let options = VectorSearchOptions::new()
            .with_candidate_depth(K)
            .with_floor_prune(prune)
            .with_share_first(crate::vector::ShareFirst { lambda, spare })
            .with_top_rows(K);
        let streamed = stream(&index, &query, options, None);
        assert!(streamed.summary.completed);
        let rows: Vec<u32> = streamed.emitted.keys().map(|row| *row as u32).collect();
        assert_nearly_exact(&rows, &truth, &format!("lambda {lambda}, spare {spare}"));
    }
}
