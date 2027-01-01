//! Stops one after the other, on a disk that is well, on one that takes nothing, and without
//! a last flush: what a stop says is lost is what the next start lacks.

use super::random::Trial;
use super::*;
use crate::node::LostWrites;

impl Trial {
    /// End the process and start again. Returns what the stop said is lost.
    async fn stops(&mut self) -> LostWrites {
        let lost = match self.random.below(16) {
            0..=9 => {
                let last = self.node.flush_before_exit().await;
                assert_eq!(last.kept, Ok(()));
                last.lost.clone()
            }
            10 => {
                let after = self.random.below(4) as usize;
                faults::fail(shard_dir(&self.config), Step::Sync, after, usize::MAX);
                let last = self.node.flush_before_exit().await;
                faults::clear(shard_dir(&self.config));
                assert!(last.kept.is_err() || last.lost.is_nothing());
                last.lost.clone()
            }
            _ => self.node.writes_a_stop_loses(),
        };
        self.node = NodeServiceImpl::open(self.config.clone(), None).unwrap();
        lost
    }

    /// Take over what the shard has after the start, and return what is gone of the rest.
    fn lacks(&mut self) -> (u64, Vec<u64>) {
        let guard = read_shard(&self.node.state);
        let rows = physical_rows(&guard) as usize;
        let gone = self.rows.len() - rows;
        self.rows.truncate(rows);
        self.vectors = guard.index.as_ref().map_or(0, VectorIndex::len);
        let mut undone = Vec::new();
        for (row, (_, is_deleted)) in self.rows.iter_mut().enumerate() {
            if *is_deleted && !guard.live_docs.is_deleted(row) {
                *is_deleted = false;
                undone.push(row as u64);
            }
        }
        (gone as u64, undone)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_names_what_the_next_start_lacks() {
    let seeds = |name, default: u64| {
        std::env::var(name).map_or(default, |it| it.parse().expect("a number"))
    };
    let (mut rows, mut deletes, mut unsure) = (0, 0, 0);
    let from = seeds("FROM", 1);
    // The last two have a flush that failed behind its marker, which keeps the deletes.
    for seed in (from..from + seeds("SEEDS", 12)).chain([1008, 3001]) {
        let mut trial = Trial::new(seed);
        for stop in 0..6 {
            for _ in 0..trial.random.below(30) {
                if trial.random.below(6) == 0 {
                    trial.fault();
                }
                let _ = trial.write();
            }
            faults::clear(shard_dir(&trial.config));
            let lost = trial.stops().await;
            if trial.random.below(4) == 0 {
                // Another stop, while the rows of this one are on their way back.
                assert!(trial.node.writes_a_stop_loses().is_nothing());
                trial.node = NodeServiceImpl::open(trial.config.clone(), None).unwrap();
            }
            trial.node.rows_restored().await.unwrap();
            let lacks = trial.lacks();
            assert!(lost.is_sure || lost.is_nothing());
            assert_eq!(lost.rows, lacks.0, "{seed}/{stop}");
            match lost.deletes_are_sure || lost.is_nothing() {
                true => assert_eq!(lost.deletes, lacks.1, "{seed}/{stop}"),
                false => {
                    unsure += 1;
                    let named = |id| lost.deletes.contains(id);
                    assert!(
                        lacks.1.iter().all(named),
                        "{seed}/{stop}: {lost:?}, {lacks:?}"
                    );
                }
            }
            rows += lacks.0;
            deletes += lacks.1.len();
            trial.check();
        }
        let config = trial.config.clone();
        drop(trial);
        remove_shard(&config);
    }
    eprintln!("{rows} rows and {deletes} deletes lost, {unsure} times not sure of the deletes");
    assert!(rows > 10 && deletes > 3, "{rows} rows, {deletes} deletes");
}
