//! How fast exact vectors are scored: whole scans and rescored candidates,
//! for several vector lengths and numbers of threads, beside scoring one row
//! after the other on one thread.
//!
//! ```text
//! cargo run --release --example exact_score_speed [directory] [MiB of rows]
//! ```
//!
//! The rows are written to `directory` (the system's temporary one) and read
//! from the mapped file, as a shard reads them. They are in memory.

use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use pipestream_search::exact_vectors::{dot, ExactVectorStore};
use pipestream_search::harness::unit_vectors;

const LENGTHS: [usize; 5] = [16, 256, 384, 768, 1536];
/// Rows a scan scores at a time.
const PIECE: usize = 4096;
const CANDIDATES: [usize; 2] = [1_000, 10_000];
const LONG_ENOUGH: Duration = Duration::from_secs(1);

/// The median time of `work`, in milliseconds.
fn median(mut work: impl FnMut()) -> f64 {
    let (started, mut times) = (Instant::now(), Vec::new());
    while started.elapsed() < LONG_ENOUGH || times.len() < 5 {
        let run = Instant::now();
        work();
        times.push(run.elapsed().as_secs_f64() * 1e3);
    }
    times.sort_by(f64::total_cmp);
    times[times.len() / 2]
}

/// One line: the time for one row after the other, and for the store's own
/// scoring of `slots` in pieces of `piece` on 1 to 4 threads.
fn report(what: &str, rows: &[f32], store: &ExactVectorStore, slots: &[usize], piece: usize) {
    let length = store.dim().unwrap();
    let query = unit_vectors(1, length, 9);
    let mut scores = vec![0.0; slots.len()];
    let one_by_one = median(|| {
        for (score, &slot) in scores.iter_mut().zip(slots) {
            *score = dot(&rows[slot * length..][..length], &query);
        }
        black_box(&scores);
    });
    let threads = [1, 2, 3, 4].map(|threads| {
        median(|| {
            for slots in slots.chunks(piece) {
                black_box(store.score_slots_profiled(&query, slots, threads)).unwrap();
            }
        })
    });
    let [one, two, three, four] = threads;
    println!(
        "{length:5} values, {what} of {:8} rows: one by one {one_by_one:8.3} ms, \
         on 1 to 4 threads {one:8.3} {two:8.3} {three:8.3} {four:8.3} ms",
        slots.len()
    );
}

/// `count` rows of `rows`, in no order.
fn anywhere(count: usize, rows: usize) -> Vec<usize> {
    let mut state = 1u64;
    let next = || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) as usize % rows
    };
    std::iter::repeat_with(next).take(count).collect()
}

fn main() {
    let mut args = std::env::args().skip(1);
    let directory = args.next().map_or_else(std::env::temp_dir, PathBuf::from);
    let mib: usize = args.next().map_or(256, |mib| mib.parse().expect("MiB"));
    let path = directory.join(format!("exact-score-speed-{}.f32", std::process::id()));
    for length in LENGTHS {
        let count = (mib << 20) / 4 / length;
        let rows = unit_vectors(count, length, 7);
        let store = ExactVectorStore::from_values(length, rows.clone())
            .and_then(|store| store.write(&path))
            .expect("write the rows");
        let every: Vec<usize> = (0..count).collect();
        report("scan   ", &rows, &store, &every, PIECE);
        for candidates in CANDIDATES.into_iter().filter(|&c| c < count) {
            let slots = anywhere(candidates, count);
            report("rescore", &rows, &store, &slots, candidates);
        }
        std::fs::remove_file(&path).expect("remove the rows");
    }
}
