//! Random writes with random faults of the log's files, against the list of what was
//! confirmed.

use super::*;

pub(super) struct Random(u64);

impl Random {
    pub(super) fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }
}

/// A shard under random writes and random faults against the list of what was confirmed.
pub(super) struct Trial {
    pub(super) config: NodeConfig,
    pub(super) node: NodeServiceImpl,
    pub(super) random: Random,
    /// Each row's text, and whether it is deleted.
    pub(super) rows: Vec<(String, bool)>,
    pub(super) vectors: usize,
    refused: usize,
    /// Whether the last step was a flush: it stores nothing new, so its refusal says nothing
    /// of what is stored.
    has_flushed: bool,
}

impl Trial {
    pub(super) fn new(seed: u64) -> Self {
        let (config, node) = wal_shard(&format!("random-{seed}"));
        Self {
            config,
            node,
            random: Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
            rows: Vec::new(),
            vectors: 0,
            refused: 0,
            has_flushed: false,
        }
    }

    pub(super) fn fault(&mut self) {
        let step = STEPS[self.random.below(4) as usize];
        let (after, times) = (self.random.below(6), 1 + self.random.below(4));
        faults::fail(
            shard_dir(&self.config),
            step,
            after as usize,
            times as usize,
        );
    }

    pub(super) fn write(&mut self) -> Result<(), Status> {
        let waiting = self.rows.len() - self.vectors;
        let count = self.rows.len() as u64;
        let text = format!("row {count} common");
        self.has_flushed = false;
        match self.random.below(10) {
            0..=2 if waiting == 0 => {
                let vector = crate::harness::unit_vectors(1, DIM, count);
                append_row(&self.node, text.clone(), Some(vector))?;
                self.rows.push((text, false));
                self.vectors += 1;
            }
            0..=5 if waiting < 12 => {
                append_row(&self.node, text.clone(), None)?;
                self.rows.push((text, false));
            }
            0..=6 if waiting > 0 => {
                let batch = vectors(self.vectors as u64, waiting as u64);
                self.node.apply_batch(batch, None)?;
                self.vectors += waiting;
            }
            7 if count > 2 => {
                let ids = [self.random.below(count), self.random.below(count)];
                delete(&self.node, &ids)?;
                for id in ids {
                    self.rows[id as usize].1 = true;
                }
            }
            8 if count > 2 => {
                let (old, new) = (self.random.below(count), self.random.below(count));
                if old != new && !self.rows[new as usize].1 {
                    let whole = self.vectors as u64;
                    if old < whole && new < whole {
                        replace(&self.node, old, new)?;
                        self.rows[old as usize].1 = true;
                    }
                }
            }
            _ if waiting == 0 => {
                self.has_flushed = true;
                self.node.flush_index()?;
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn check(&self) {
        let served = match self.rows.is_empty() {
            true => Vec::new(),
            false => served_texts(&self.node),
        };
        let live = self.rows.iter().filter(|(_, is_deleted)| !is_deleted);
        let live: Vec<String> = live.map(|(text, _)| text.clone()).collect();
        assert_eq!(served, live);
        let guard = read_shard(&self.node.state);
        let held = guard.index.as_ref().map_or(0, VectorIndex::len);
        assert_eq!(held, self.vectors);
        let exact = guard.exact_vectors.as_ref();
        assert_eq!(exact.map_or(0, |it| it.len()), self.vectors);
    }

    /// Whether the log says of each row what the shard has: no record twice, none missing.
    fn check_log(&self) {
        let (mut documents, mut held) = (0, 0);
        let mut deleted = vec![false; self.rows.len()];
        for op in replayable_log(&self.config, &self.node) {
            match op {
                Op::AddDocuments(add) => {
                    assert_eq!(add.first_id, documents);
                    assert_eq!(add.documents[0].text, self.rows[documents as usize].0);
                    documents += 1;
                }
                Op::AddVectors(add) => {
                    assert_eq!(add.first_id, held);
                    held += 1;
                }
                Op::DeleteDocument(it) => deleted[it.doc_id as usize] = true,
                Op::Replacement(it) => deleted[it.old_doc_id as usize] = true,
                _ => {}
            }
        }
        assert_eq!(documents, self.rows.len() as u64);
        assert_eq!(held, self.vectors as u64);
        assert!(deleted.iter().eq(self.rows.iter().map(|(_, it)| it)));
    }

    fn run(mut self) -> usize {
        for _ in 0..120 {
            if self.random.below(3) == 0 {
                self.fault();
            }
            let outcome = self.write();
            if let Err(refusal) = &outcome {
                assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
                assert!(
                    self.has_flushed || crate::write_outcome::has_stored_nothing(refusal),
                    "{refusal:?}"
                );
                self.refused += 1;
            }
            self.check();
            if self.random.below(3) == 0 {
                faults::clear(shard_dir(&self.config));
                look_after(&self.node.sealer);
                assert_eq!(trouble(&self.node), None);
                self.check_log();
            }
        }
        faults::clear(shard_dir(&self.config));
        look_after(&self.node.sealer);
        let waiting = (self.rows.len() - self.vectors) as u64;
        if waiting > 0 {
            let batch = vectors(self.vectors as u64, waiting);
            self.node.apply_batch(batch, None).unwrap();
            self.vectors += waiting as usize;
        }
        self.check_log();
        self.node.flush_index().unwrap();
        self.node = NodeServiceImpl::open(self.config.clone(), None).unwrap();
        self.check();
        compacts_to_what_it_serves(&self.node);
        let refused = self.refused;
        drop(self.node);
        remove_shard(&self.config);
        refused
    }
}

#[test]
fn random_faults_leave_what_was_confirmed() {
    let runtime = runtime();
    let _inside = runtime.enter();
    let seeds = |name, default: u64| {
        std::env::var(name).map_or(default, |it| it.parse().expect("a number"))
    };
    let from = seeds("FROM", 1);
    let refused = (from..from + seeds("SEEDS", 6)).map(|seed| {
        eprintln!("seed {seed}");
        Trial::new(seed).run()
    });
    assert!(refused.sum::<usize>() > 20, "the faults were met");
}
