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

#[test]
#[ignore = "temporary"]
fn zz_range() {
    let next = AtomicU64::new(0);
    let counts = std::sync::Mutex::new((0u64, 0u64, 0u64, Vec::new(), 0u64));
    std::thread::scope(|scope| {
        for _ in 0..AT_ONCE {
            scope.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let list: Vec<u64> = std::env::var("ZZSEEDS").map(|v| v.split(',').map(|x| x.parse().unwrap()).collect()).unwrap_or_default();
                let seed = if list.is_empty() { i } else if (i as usize) < list.len() { list[i as usize] } else { return };
                if seed >= LAST {
                    return;
                }
                match std::panic::catch_unwind(|| played(seed)) {
                    Ok(c) => {
                        let mut it = counts.lock().unwrap();
                        it.0 += 1;
                        it.1 += u64::from(c.waited_for_an_unproven_takeover.get() > 0);
                        it.2 += u64::from(c.waited_past_the_takeover.get() > 0);
                    }
                    Err(_) => counts.lock().unwrap().3.push(seed),
                }
            });
        }
    });
    let it = counts.into_inner().unwrap();
    println!("ZZRANGE played {} unproven-seeds {} past-seeds {} other-copy-seeds {} failed {:?}", it.0, it.1, it.2, it.4, it.3);
}
