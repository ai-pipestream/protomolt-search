//! `leg_k` cuts a leg at the same rows however many shards hold them.

use super::*;
use common::fanout::hybrid;
use pipestream_search::harness::start_relay;
use pipestream_search::pb::HybridHit;

/// The same twelve documents, with the same ids, in one shard, in three, in
/// the same three in reverse order, and with two of them behind a relay.
struct Layouts {
    one: CoordinatorServiceImpl,
    several: [(&'static str, CoordinatorServiceImpl); 3],
    tasks: Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
}

impl Layouts {
    async fn start(analysis: &str, texts: &[String], corpus: &[f32]) -> Self {
        let (shift, scale) = fit_calibration(DIM, 4, corpus);
        let mut addrs = Vec::new();
        let mut tasks = Vec::new();
        for docs in (0..N_SHARDS)
            .map(|shard| shard * SHARD_DOCS..(shard + 1) * SHARD_DOCS)
            .chain(std::iter::once(0..N_DOCS))
        {
            let vectors = corpus[docs.start * DIM..docs.end * DIM].to_vec();
            let first = docs.start as u64;
            let texts = &texts[docs];
            let (addr, task) =
                start_hybrid_shard(analysis, first, texts, vectors, &shift, &scale).await;
            addrs.push(addr);
            tasks.push(task);
        }
        let over = |addrs| {
            let analysis = Some(analysis.to_string());
            CoordinatorServiceImpl::new(addrs).with_bm25(analysis, Default::default())
        };
        let one = over(addrs.split_off(N_SHARDS));
        let reversed: Vec<String> = addrs.iter().rev().cloned().collect();
        // The first and last shard behind a relay that stands before the
        // middle one: neither the shard nor the arrival order is the ids'.
        let ends = vec![addrs[2].clone(), addrs[0].clone()];
        let (relay, _service, task) = start_relay(ends).await;
        tasks.push(task);
        let relayed = vec![relay, addrs[1].clone()];
        Self {
            one,
            several: [
                ("in order", over(addrs)),
                ("reversed", over(reversed)),
                ("relayed", over(relayed)),
            ],
            tasks,
        }
    }

    /// The hits for "zebra", which are the same, in the same order, with
    /// the same ranks and score bits, on every layout.
    async fn same(&self, query: &[f32], k: u32, legs: HybridLegs) -> Vec<HybridHit> {
        let want = hybrid(&self.one, "one", "zebra", query, k, legs).await;
        let want = want.unwrap().0;
        for (layout, coordinator) in &self.several {
            let got = hybrid(coordinator, layout, "zebra", query, k, legs).await;
            let mode = (legs.fusion_mode, legs.normalization, legs.combination);
            assert_eq!(
                told(&got.unwrap().0),
                told(&want),
                "{layout}: {mode:?}, k {k}, {}",
                legs.leg_k
            );
        }
        want
    }

    fn stop(self) {
        for task in self.tasks {
            task.abort();
        }
    }
}

/// A hit's row and fused score, and its rank and score in each leg. Scores
/// are bits.
type Told = (u64, u32, [(Option<u32>, u32); 2]);

fn told(hits: &[HybridHit]) -> Vec<Told> {
    let bits = |score: f32| score.to_bits();
    let told = |hit: &HybridHit| {
        let vector = (hit.vector_rank, bits(hit.vector_score));
        let bm25 = (hit.bm25_rank, bits(hit.bm25_score));
        (hit.doc_id, bits(hit.fused_score), [vector, bm25])
    };
    hits.iter().map(told).collect()
}

/// Two vectors and three texts between twelve documents, so each leg is
/// made of tie groups that span the shards and repeat inside one. Every
/// depth cuts the legs somewhere else, most of them inside a tie.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tied_legs_are_cut_alike_on_one_shard_and_on_several() {
    let (analysis, mock) = start_mock_analysis().await;
    let distinct = unit_vectors(2, DIM, 0x5480_0001);
    let texts: Vec<String> = (0..N_DOCS)
        .map(|doc| ["zebra zebra plains", "zebra on plains", "some other text"][doc % 3].into())
        .collect();
    let layouts = Layouts::start(&analysis, &texts, &distinct.repeat(N_DOCS / 2)).await;
    for legs in [
        legs_default(),
        legs_blend(Normalization::MinMax, Combination::Arithmetic),
        legs_blend(Normalization::ZScore, Combination::Arithmetic),
        legs_blend(Normalization::MinMax, Combination::Geometric),
        legs_blend(Normalization::None, Combination::Harmonic),
    ] {
        for leg_k in 1..=N_DOCS as u32 {
            let legs = HybridLegs { leg_k, ..legs };
            for k in [1, leg_k.div_ceil(2), leg_k] {
                let hits = layouts.same(&distinct[..DIM], k, legs).await;
                assert_eq!(hits.len(), k as usize);
            }
        }
    }
    // A blend's leg goes on to the end of its tie: six rows share the best
    // vector and four the best text.
    let blend = HybridLegs {
        leg_k: 1,
        ..legs_blend(Normalization::MinMax, Combination::Arithmetic)
    };
    let hits = layouts.same(&distinct[..DIM], N_DOCS as u32, blend).await;
    let in_leg = |rank: fn(&HybridHit) -> Option<u32>| hits.iter().filter_map(rank).count();
    assert_eq!(in_leg(|hit| hit.vector_rank), 6);
    assert_eq!(in_leg(|hit| hit.bm25_rank), 4);
    layouts.stop();
    mock.abort();
}

/// A vector floor keeps a lexical hit only when the vector leg holds it.
/// Documents rank by their id in the vector leg and all pass the floor, so
/// on one shard the leg is documents 0 to 3 and the lexical hits 5 and 11
/// are out. Their own shards sent them in vector lists of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_floor_gates_the_lexical_leg_by_the_cut_vector_leg() {
    let (analysis, mock) = start_mock_analysis().await;
    let axes = unit_vectors(2, DIM, 0x5480_0002);
    let corpus: Vec<f32> = (0..N_DOCS)
        .flat_map(|doc| {
            let away = doc as f32 / N_DOCS as f32;
            let row: Vec<f32> = (0..DIM)
                .map(|at| axes[at] + away * axes[DIM + at])
                .collect();
            let norm = row.iter().map(|value| value * value).sum::<f32>().sqrt();
            row.into_iter().map(move |value| value / norm)
        })
        .collect();
    let mut texts = vec!["plain text".to_string(); N_DOCS];
    for doc in [2, 5, 11] {
        texts[doc] = "a zebra".into();
    }
    let layouts = Layouts::start(&analysis, &texts, &corpus).await;
    for legs in [
        legs_default(),
        legs_blend(Normalization::MinMax, Combination::Arithmetic),
        legs_blend(Normalization::None, Combination::Arithmetic),
    ] {
        let legs = HybridLegs {
            leg_k: 4,
            min_vector_score: 0.1,
            ..legs
        };
        let hits = layouts.same(&axes[..DIM], 4, legs).await;
        assert_eq!(hits[0].doc_id, 2, "{:?}", legs.fusion_mode);
        assert!(hits.iter().all(|hit| hit.doc_id < 4));
        assert_eq!(hits.len(), 4);
    }
    layouts.stop();
    mock.abort();
}
