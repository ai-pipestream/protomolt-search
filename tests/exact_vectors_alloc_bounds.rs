//! What [`ExactVectorStore::score_slots_profiled`] allocates: its result,
//! its schedule, its worker threads and one read buffer per worker, and so
//! nothing that grows with the number of rows.
//!
//! The allocator below counts every thread of the process, because the
//! workers' allocations are the point. This check therefore has a process
//! to itself (`harness = false`) and runs on its main thread with no other
//! thread alive. Under libtest the count moved with the other tests: the
//! harness adds allocations to each thread a test starts, and the standard
//! library keeps the live threads in one map, where adding a worker
//! allocates or not depending on which other threads are in it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

use libtest_mimic::Trial;
use pipestream_search::exact_vectors::ExactVectorStore;

#[path = "common/one_trial.rs"]
mod one_trial;
#[path = "common/scratch.rs"]
mod scratch;

#[path = "common/exact_vector_fixtures.rs"]
mod fixtures;
use fixtures::{build_segmented_store, deterministic_values, fresh_dir};

/// Rows long enough that half of them give every worker something to do.
const DIM: usize = 1104;
const ROWS: usize = 2048;
const WORKERS: usize = 4;

struct CountingAlloc;

static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

fn count_allocs<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = ALLOC_COUNT.load(Ordering::Relaxed);
    let out = f();
    let after = ALLOC_COUNT.load(Ordering::Relaxed);
    (out, after - before)
}

/// What the standard library allocates to start and join the scoped threads
/// of `WORKERS` workers, one of which is the calling thread, and to list their
/// handles.
fn worker_thread_allocs() -> usize {
    let start_and_join = || {
        std::thread::scope(|scope| {
            let handles: Vec<_> = (1..WORKERS).map(|_| scope.spawn(|| ())).collect();
            for handle in handles {
                handle.join().unwrap();
            }
        })
    };
    count_allocs(start_and_join).1
}

/// Make this thread the whole of the pool that building an index runs on.
/// The global pool would start threads that never exit.
fn build_indexes_on_this_thread() -> rayon::ThreadPool {
    rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .use_current_thread()
        .build()
        .unwrap()
}

/// The process's threads, by name.
#[cfg(target_os = "linux")]
fn live_threads() -> Vec<String> {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .map(|task| std::fs::read_to_string(task.unwrap().path().join("comm")).unwrap())
        .collect()
}

/// Segments of so many rows, each with or without vectors.
const PARTS: [(usize, bool); 4] = [(500, true), (48, false), (700, true), (800, true)];
/// Rows in the first half of [`PARTS`] and in the whole that have no vector.
const ROWS_WITHOUT_VECTOR: usize = 48;

struct Case {
    name: &'static str,
    store: ExactVectorStore,
    /// Rows without a vector, which a call for them leaves out.
    absent: usize,
    /// Buffers each thread reads rows into, for a store that is not in
    /// memory.
    read_buffers: usize,
}

fn cases(dir: &Path) -> [Case; 3] {
    let values = deterministic_values(ROWS, DIM, 0x4020_5555);
    let mapped = ExactVectorStore::from_values(DIM, values.clone())
        .unwrap()
        .write(&dir.join("mapped.f32"))
        .unwrap();
    let mut spilled = ExactVectorStore::spilling(&dir.join("spilled.f32"), Some(DIM)).unwrap();
    spilled.append(&values, DIM).unwrap();
    let segmented = build_segmented_store(&dir.join("seg"), DIM, &PARTS, &values);
    let case = |name, store, absent, read_buffers| Case {
        name,
        store,
        absent,
        read_buffers,
    };
    [
        case("mapped", mapped, 0, 0),
        case("segmented", segmented, ROWS_WITHOUT_VECTOR, 0),
        case("spilled", spilled, 0, 1),
    ]
}

/// Check what scoring `slots` allocates, with one task on the caller's
/// thread and with `WORKERS` of them. `scheduled` says that the slots are
/// not ascending: the call then schedules them in storage order, and its
/// workers leave their scores in a list instead of the result.
fn check(case: &Case, slots: &[usize], scheduled: bool, thread_allocs: usize) {
    let query = deterministic_values(1, DIM, 0x4020_6666);
    let score = |parallelism| {
        let (scored, allocs) =
            count_allocs(|| case.store.score_slots_profiled(&query, slots, parallelism));
        let scored = scored.unwrap();
        (scored.rows.len(), scored.tasks as usize, allocs)
    };
    let rows = slots.len() - case.absent;
    let told = format!("{}, {rows} rows, scheduled: {scheduled}", case.name);
    let (result, schedule, scores) = (1, usize::from(scheduled), usize::from(scheduled));

    let on_one_thread = result + schedule + case.read_buffers;
    assert_eq!(score(1), (rows, 1, on_one_thread), "{told}");
    let on_workers = result + schedule + scores + thread_allocs + WORKERS * case.read_buffers;
    assert_eq!(score(WORKERS), (rows, WORKERS, on_workers), "{told}");
}

fn scoring_allocates_nothing_per_row() {
    let _pool = build_indexes_on_this_thread();
    let dir = fresh_dir("alloc-bounds");
    let cases = cases(&dir);
    #[cfg(target_os = "linux")]
    assert_eq!(live_threads().len(), 1, "threads: {:?}", live_threads());

    let thread_allocs = worker_thread_allocs();
    for case in &cases {
        for asked in [ROWS / 2, ROWS] {
            let ascending: Vec<usize> = (0..asked).collect();
            let descending: Vec<usize> = (0..asked).rev().collect();
            check(case, &ascending, false, thread_allocs);
            check(case, &descending, true, thread_allocs);
        }
    }
}

fn main() {
    let trial = Trial::test("scoring_allocates_nothing_per_row", || {
        scoring_allocates_nothing_per_row();
        Ok(())
    });
    let mut args = one_trial::arguments(&trial);
    // On the main thread: a thread of the harness would be one more alive.
    args.test_threads = Some(1);
    libtest_mimic::run(&args, vec![trial]).exit();
}
