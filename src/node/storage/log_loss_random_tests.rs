//! Random writes, losses of the log, damage to it and stops. Whatever the next log claims to
//! have of the lost one, the shard must have.

use super::*;
use crate::pb::wal::WalRecord;

struct Random(u64);

impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }
}

/// A row as the shard serves it: its text, its vector's bits, and whether it is deleted.
type Row = (Option<String>, Vec<u32>, bool);

fn rows_of(node: &NodeServiceImpl) -> Vec<Row> {
    let guard = read_shard(&node.state);
    let vectors = guard.index.as_ref().map_or(0, VectorIndex::len);
    let row = |slot: u64| {
        let text = match guard.bm25.as_ref() {
            Some(Bm25Shard::Segmented(shard)) => shard.text(slot as u32),
            _ => None,
        };
        let slot = slot as usize;
        let exact = guard.exact_vectors.as_ref().filter(|_| slot < vectors);
        let vector = exact.map_or_else(Vec::new, |it| it.row_values(slot, slot + 1).unwrap());
        let bits = vector.into_iter().map(f32::to_bits).collect();
        (text, bits, guard.live_docs.is_deleted(slot))
    };
    (0..physical_rows(&guard)).map(row).collect()
}

fn bits(add: &crate::pb::wal::LoggedAddVectors) -> Vec<u32> {
    let batch = add.batch.as_ref().unwrap();
    batch.vectors.iter().map(|it| it.to_bits()).collect()
}

/// Whether the shard has what `record` says.
fn has(rows: &[Row], record: &WalRecord) -> bool {
    let row = |id: u64| rows.get(id as usize);
    match record.op.as_ref().unwrap() {
        Op::AddDocuments(add) => {
            row(add.first_id).is_some_and(|it| it.0.as_ref() == Some(&add.documents[0].text))
        }
        Op::AddVectors(add) => row(add.first_id).is_some_and(|it| it.1 == bits(add)),
        Op::DeleteDocument(it) => row(it.doc_id).is_some_and(|it| it.2),
        Op::Replacement(it) => row(it.old_doc_id).is_some_and(|it| it.2),
        _ => true,
    }
}

struct Trial {
    config: NodeConfig,
    node: NodeServiceImpl,
    random: Random,
    written: u64,
    /// Whole and partial claims, and losses without one.
    seen: [usize; 3],
}

impl Trial {
    fn new(seed: u64) -> Self {
        let (config, node) = wal_shard(&format!("loss-random-{seed}"));
        Self {
            config,
            node,
            random: Random(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
            written: 0,
            seen: [0; 3],
        }
    }

    fn waiting(&self) -> u64 {
        let guard = read_shard(&self.node.state);
        let vectors = guard.index.as_ref().map_or(0, VectorIndex::len) as u64;
        physical_rows(&guard) - vectors
    }

    fn write(&mut self) {
        let waiting = self.waiting();
        let count = physical_rows(&read_shard(&self.node.state));
        self.written += 1;
        // Few texts, so that other rows often look alike.
        let text = format!("row {} common", self.random.below(3));
        let vector = crate::harness::unit_vectors(1, DIM, self.random.below(3));
        match self.random.below(12) {
            0..=3 if waiting == 0 => append_row(&self.node, text, Some(vector)).unwrap(),
            0..=5 if waiting < 5 => append_row(&self.node, text, None).unwrap(),
            0..=7 if waiting > 0 => {
                let batch = vectors(self.random.below(3), waiting);
                self.node.apply_batch(batch, None).unwrap();
            }
            8 | 9 if count > 0 => delete(&self.node, &[self.random.below(count)]).unwrap(),
            _ if waiting == 0 && self.random.below(2) == 0 => {
                self.node.flush_index().unwrap();
            }
            _ if waiting == 0 => drop(self.node.seal_tail().unwrap()),
            _ => {}
        }
    }

    fn writes(&mut self, most: u64) {
        for _ in 0..self.random.below(most) {
            self.write();
        }
    }

    /// Damage the lost log in `lost` in one place. Returns false if it stays whole.
    fn damage(&mut self, lost: &Path) -> bool {
        let files: Vec<_> = files_in(lost).into_iter().collect();
        let at = self.random.below(files.len() as u64) as usize;
        let (path, mut bytes) = files[at].clone();
        if bytes.is_empty() {
            return false;
        }
        let place = self.random.below(bytes.len() as u64) as usize;
        match self.random.below(6) {
            0 => bytes[place] ^= 1 << self.random.below(8),
            1 => bytes.truncate(place),
            2 => {
                std::fs::remove_file(path).unwrap();
                return true;
            }
            _ => return false,
        }
        std::fs::write(path, bytes).unwrap();
        true
    }

    /// Without its manifest a lost log does not say which older one it went on from. Then a
    /// start asks for one of them to be moved away.
    fn removes_a_log_that_no_other_names(&self, is_damaged: bool) {
        let logs = logs_of(&self.config);
        if crate::wal::newest_gen(&logs).is_ok() {
            return;
        }
        assert!(is_damaged);
        NodeServiceImpl::open(self.config.clone(), None)
            .map(drop)
            .unwrap_err();
        for entry in std::fs::read_dir(&logs).unwrap() {
            let entry = entry.unwrap();
            if entry.path().extension().is_none() {
                std::fs::remove_dir_all(entry.path()).unwrap();
            }
        }
        crate::wal::newest_gen(&logs).unwrap();
    }

    /// Half of the time the unsealed rows are gone, and others take their numbers.
    fn crashes_without_it(&mut self) {
        if self.random.below(2) == 0 {
            let config = NodeConfig {
                wal: false,
                ..self.config.clone()
            };
            self.node = NodeServiceImpl::open(config, None).unwrap();
        }
    }

    /// The log is given up, the shard goes on without it, stops, and starts again.
    fn restarts_without_it(&mut self) {
        let before = log_of(&self.node);
        let lost = give_up(&self.config, &self.node);
        let records = crate::wal::read_clocked_records(&lost, 0).unwrap();
        let is_damaged = self.damage(&lost);
        self.removes_a_log_that_no_other_names(is_damaged);
        let files = files_in(&lost);
        self.crashes_without_it();
        self.writes(8);
        let is_flushed = self.waiting() == 0 && self.random.below(2) == 0;
        if is_flushed {
            self.node.flush_index().unwrap();
        }
        let confirmed = rows_of(&self.node);
        let node = NodeServiceImpl::open(self.config.clone(), None);
        self.node = node.unwrap();
        assert_eq!(files_in(&lost), files);
        let rows = rows_of(&self.node);
        if is_flushed {
            assert_eq!(rows, confirmed);
        }
        let claimed = claims(&self.node, &before.log_id);
        for record in &records {
            let is_claimed = claimed.is_some_and(|end| record.clock <= end);
            assert!(
                !is_claimed || has(&rows, record),
                "{record:?} of {claimed:?}"
            );
        }
        let log = log_of(&self.node);
        let loss = log.after_loss.clone().unwrap();
        let shown = records.iter().take_while(|record| has(&rows, record));
        let shown = shown.last().map_or(0, |record| record.clock);
        if before.preexisting_documents > 0 {
            assert_eq!(claimed, None);
        } else if !is_damaged {
            assert_eq!(loss.shown_through, shown);
            assert_eq!(loss.is_whole, shown == records.len() as u64);
        }
        if loss.is_whole {
            // As the lost log has it: nothing shows a wrong letter in a name.
            let lost = crate::wal::read_manifest(&lost).unwrap();
            assert_eq!(log.first_log_id, lost.first_log_id);
        } else {
            assert_ne!(log.first_log_id, before.log_id);
        }
        self.seen[match claimed {
            Some(_) if loss.is_whole => 0,
            Some(_) => 1,
            None => 2,
        }] += 1;
    }

    /// The log is lost while the shard runs. A stop can come at any step.
    fn goes_on_in_the_next(&mut self) {
        while self.waiting() > 0 {
            self.write();
        }
        // An empty file has nothing to lose.
        let vector = crate::harness::unit_vectors(1, DIM, 0);
        append_row(&self.node, "row 0 common".into(), Some(vector)).unwrap();
        let (rows, before) = (rows_of(&self.node), log_of(&self.node));
        let end = high_watermark(&self.node);
        loses_records(&self.config, &self.node);
        let steps = self.random.below(4);
        if steps == 3 {
            look_after(&self.node.sealer);
            assert_eq!(rows_of(&self.node), rows);
        } else {
            assert!(self.node.sealer.begin_next_log().unwrap());
            for _ in 0..steps {
                self.node.seal_tail().unwrap();
            }
            self.node = NodeServiceImpl::open(self.config.clone(), None).unwrap();
        }
        let now = rows_of(&self.node);
        assert!(now.len() <= rows.len());
        if claims(&self.node, &before.log_id).is_some_and(|it| it >= end) {
            assert_eq!(now, rows, "after {steps}");
        }
        // A delete that no flush has confirmed can be undone, but no other row appears.
        for (now, before) in now.iter().zip(&rows) {
            assert_eq!((&now.0, &now.1), (&before.0, &before.1));
        }
    }

    fn run(mut self) -> [usize; 3] {
        for _ in 0..3 {
            self.writes(14);
            match self.random.below(3) {
                0 if !rows_of(&self.node).is_empty() => self.goes_on_in_the_next(),
                _ => self.restarts_without_it(),
            }
        }
        self.writes(10);
        while self.waiting() > 0 {
            self.write();
        }
        self.node.flush_index().unwrap();
        let rows = rows_of(&self.node);
        self.node = reopen(&self.config, self.node);
        assert_eq!(rows_of(&self.node), rows);
        drop(self.node);
        remove_shard(&self.config);
        self.seen
    }
}

#[test]
fn no_log_claims_what_the_shard_does_not_have() {
    let seeds = |name, default: u64| {
        std::env::var(name).map_or(default, |it| it.parse().expect("a number"))
    };
    let from = seeds("FROM", 1);
    let mut seen = [0; 3];
    for seed in from..from + seeds("SEEDS", 25) {
        eprintln!("seed {seed}");
        let trial = Trial::new(seed).run();
        (0..3).for_each(|i| seen[i] += trial[i]);
    }
    eprintln!("whole, partial and no claims: {seen:?}");
    assert!(seen.iter().all(|it| *it > 0), "{seen:?}");
}
