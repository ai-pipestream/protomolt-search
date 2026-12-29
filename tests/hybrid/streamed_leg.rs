//! The vector leg of a fused hybrid as a stream of its own (#510): the
//! hits, their order, their ranks and their score bits are those of the one
//! call per shard that serves both legs.

use super::*;
use common::fanout::{hybrid_debug, hybrid_filtered};
use pipestream_search::coordinator::RequestFilters;
use pipestream_search::pb::{HybridDebug, HybridHit};

const ROWS: usize = 120;
const VECTORS: usize = 25;

/// Three shards of 120 rows with 25 vectors between them, so every leg has
/// ties inside a shard and across shards, and every third row in one of the
/// two lexical tie groups. Their coordinator asks for both legs in one call.
async fn start_tied_shards(
    analysis: &str,
    distinct: &[f32],
) -> (
    CoordinatorServiceImpl,
    Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
) {
    let (shift, scale) = fit_calibration(DIM, 4, distinct);
    let (mut addrs, mut tasks) = (Vec::new(), Vec::new());
    for shard in 0..3 {
        let rows = (0..ROWS).map(|row| row * 7 + shard * 3);
        let vectors = rows
            .clone()
            .flat_map(|row| {
                let at = row % VECTORS * DIM;
                distinct[at..at + DIM].to_vec()
            })
            .collect();
        let texts: Vec<String> = rows
            .map(|row| match row % 6 {
                0 => "zebra zebra on plains".into(),
                3 => "one zebra on plains".into(),
                _ => "nothing striped is here".into(),
            })
            .collect();
        let first = (shard * ROWS) as u64;
        let (addr, task) =
            start_hybrid_shard(analysis, first, &texts, vectors, &shift, &scale).await;
        addrs.push(addr);
        tasks.push(task);
    }
    let coordinator =
        CoordinatorServiceImpl::new(addrs).with_bm25(Some(analysis.into()), Default::default());
    (coordinator.with_stream_search(false), tasks)
}

fn all_modes() -> [HybridLegs; 5] {
    [
        legs_default(),
        legs_blend(Normalization::MinMax, Combination::Arithmetic),
        legs_blend(Normalization::ZScore, Combination::Arithmetic),
        legs_blend(Normalization::MinMax, Combination::Geometric),
        legs_blend(Normalization::None, Combination::Harmonic),
    ]
}

/// Everything a hit says, scores as bits.
fn told(hits: &[HybridHit]) -> Vec<String> {
    let told = |hit: &HybridHit| {
        let bits = [hit.fused_score, hit.vector_score, hit.bm25_score].map(f32::to_bits);
        let norms = [hit.vector_normalized, hit.bm25_normalized].map(|norm| norm.map(f64::to_bits));
        let ranks = (hit.vector_rank, hit.bm25_rank);
        format!("{} {} {bits:?} {ranks:?} {norms:?}", hit.doc_id, hit.shard)
    };
    hits.iter().map(told).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_vector_leg_fuses_to_the_unary_answer() {
    let (analysis, mock) = start_mock_analysis().await;
    let distinct = unit_vectors(VECTORS, DIM, 0x5100_0001);
    let (unary, tasks) = start_tied_shards(&analysis, &distinct).await;
    let streamed = unary.clone().with_stream_search(true);
    let filters = RequestFilters::default();
    let query = &distinct[..DIM];
    for legs in all_modes() {
        for leg_k in [1, 5, 14, 15, 60, 200, 360] {
            for min_vector_score in [0.0, 0.05] {
                let legs = HybridLegs {
                    leg_k,
                    min_vector_score,
                    ..legs
                };
                let k = leg_k.min(50);
                let ask = |coordinator| {
                    hybrid_filtered(coordinator, "leg", "zebra", query, k, legs, &filters)
                };
                let got = ask(&streamed).await.unwrap().0;
                let want = ask(&unary).await.unwrap().0;
                assert!(!want.is_empty());
                let mode = (legs.fusion_mode, legs.normalization, legs.combination);
                let depth = (leg_k, min_vector_score);
                assert_eq!(told(&got), told(&want), "{mode:?} {depth:?}");
            }
        }
    }
    for task in tasks {
        task.abort();
    }
    mock.abort();
}

/// The profile names each shard's rows in the leg and what its scan did.
/// A shared floor leaves fewer rows to send than one list per shard does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_leg_is_profiled_per_shard() {
    let (analysis, mock) = start_mock_analysis().await;
    let distinct = unit_vectors(VECTORS, DIM, 0x5100_0002);
    let (unary, tasks) = start_tied_shards(&analysis, &distinct).await;
    let streamed = unary.clone().with_stream_search(true);
    let query = &distinct[..DIM];
    let rows = |debug: HybridDebug| -> u32 {
        assert_eq!(debug.shards.len(), 3);
        assert!(debug.shards.iter().all(|shard| shard.scan.is_some()));
        debug.shards.iter().map(|shard| shard.vector_hits).sum()
    };
    let legs = HybridLegs {
        leg_k: 20,
        ..legs_default()
    };
    let ask = |coordinator| hybrid_debug(coordinator, "profile", "zebra", query, 10, legs);
    let in_leg = rows(ask(&streamed).await.unwrap().1.unwrap());
    let sent = rows(ask(&unary).await.unwrap().1.unwrap());
    assert!((20..=45).contains(&in_leg), "{in_leg}");
    assert!(sent >= 60, "{sent}");
    for task in tasks {
        task.abort();
    }
    mock.abort();
}

/// Past turbovec's 32,768-row bit-plane threshold, where the one call's own
/// vector search takes another path than a stream does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_leg_agrees_past_the_bit_plane_threshold() {
    const PER_SHARD: usize = 33_000;
    let (analysis, mock) = start_mock_analysis().await;
    let vectors = unit_vectors(2 * PER_SHARD, DIM, 0x5100_0003);
    let (shift, scale) = fit_calibration(DIM, 4, &vectors);
    let (mut addrs, mut tasks) = (Vec::new(), Vec::new());
    for (shard, vectors) in vectors.chunks(PER_SHARD * DIM).enumerate() {
        let text = |row| if row % 97 == 0 { "zebra" } else { "x" };
        let texts: Vec<String> = (0..PER_SHARD).map(|row| text(row).into()).collect();
        let first = (shard * PER_SHARD) as u64;
        let (addr, task) =
            start_hybrid_shard(&analysis, first, &texts, vectors.to_vec(), &shift, &scale).await;
        addrs.push(addr);
        tasks.push(task);
    }
    let unary = CoordinatorServiceImpl::new(addrs)
        .with_bm25(Some(analysis), Default::default())
        .with_stream_search(false);
    let streamed = unary.clone().with_stream_search(true);
    let query = &unit_vectors(1, DIM, 0x5100_0004);
    for base in [
        legs_default(),
        legs_blend(Normalization::MinMax, Combination::Arithmetic),
    ] {
        for leg_k in [10, 1_000] {
            let legs = HybridLegs { leg_k, ..base };
            let ask = |coordinator| hybrid_debug(coordinator, "deep", "zebra", query, leg_k, legs);
            let got = ask(&streamed).await.unwrap().0;
            let want = ask(&unary).await.unwrap().0;
            assert_eq!(want.len(), leg_k as usize);
            assert_eq!(told(&got), told(&want), "{:?} {leg_k}", legs.fusion_mode);
        }
    }
    for task in tasks {
        task.abort();
    }
    mock.abort();
}

/// Rerank candidates come with the one call that serves both legs, so a
/// request for them keeps that call on a streaming coordinator.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_for_rerank_candidates_gets_them_on_a_streaming_coordinator() {
    let (analysis, mock) = start_mock_analysis().await;
    let distinct = unit_vectors(VECTORS, DIM, 0x5100_0005);
    let (unary, tasks) = start_tied_shards(&analysis, &distinct).await;
    let streamed = unary.clone().with_stream_search(true);
    let query = &distinct[..DIM];
    let filters = RequestFilters {
        include_rerank_candidate: true,
        ..Default::default()
    };
    for legs in [legs_default(), all_modes()[1]] {
        let ask = |coordinator| {
            hybrid_filtered(coordinator, "rerank", "zebra", query, 20, legs, &filters)
        };
        let got = ask(&streamed).await.unwrap().0;
        let want = ask(&unary).await.unwrap().0;
        assert_eq!(got.len(), 20);
        assert!(got.iter().all(|hit| hit.rerank_candidate.is_some()));
        assert_eq!(got, want, "{:?}", legs.fusion_mode);
    }
    for task in tasks {
        task.abort();
    }
    mock.abort();
}
