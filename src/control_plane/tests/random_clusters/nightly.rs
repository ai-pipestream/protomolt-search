//! More clusters than there is time for at each push.

use std::sync::atomic::{AtomicU64, Ordering};

use super::*;

const LAST: u64 = 33_000;
/// As many as the CI runs tests at a time.
const AT_ONCE: usize = 4;

/// The message of a failure names the seed. Each change to what can happen here makes
/// another cluster of the same seed, so what one has shown gets a test of its own.
#[test]
#[ignore = "takes minutes, so the nightly run has it"]
fn no_listed_removal_takes_the_last_copy_of_a_row_in_many_more_clusters() {
    let next = AtomicU64::new(MOST_CLUSTERS);
    let play_on = || loop {
        let seed = next.fetch_add(1, Ordering::Relaxed);
        if seed >= LAST {
            return;
        }
        play(seed);
    };
    std::thread::scope(|scope| {
        for _ in 0..AT_ONCE {
            scope.spawn(play_on);
        }
    });
}
