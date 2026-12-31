//! How many rows of each write call a log says that it has.

use super::recover::marker;
use super::*;
use crate::pb::WriteCall;
use crate::wal::faults::{self, Step};

/// Call `number` of writer 1, whose others still wait if they are `still_open`.
fn call(number: u64, still_open: &[u64]) -> WriteCall {
    WriteCall {
        writer: vec![1; 16],
        number,
        still_open: still_open.to_vec(),
        ..WriteCall::default()
    }
}

/// Call `number`, which repeats `first`.
fn again(number: u64, first: &WriteCall) -> WriteCall {
    WriteCall {
        first_try: first.number,
        open_at_first_try: first.still_open.clone(),
        ..call(number, &[])
    }
}

fn rows(documents: u64, vectors: u64) -> Known {
    Known::Stored(CallRows {
        documents,
        vectors,
        are_apart: false,
    })
}

/// The same, with documents of others between them or behind them.
fn apart(documents: u64, vectors: u64) -> Known {
    Known::Stored(CallRows {
        documents,
        vectors,
        are_apart: true,
    })
}

struct Log {
    dir: PathBuf,
    writer: WalWriter,
    next: u64,
}

impl Log {
    fn new(tag: &str) -> Self {
        let dir = tempdir(tag);
        let writer = WalWriter::create(&dir, manifest(4)).unwrap();
        let next = 0;
        Self { dir, writer, next }
    }

    /// Store `count` rows of the call `name`, or of one without a name, as the node does.
    fn store(&mut self, name: Option<&WriteCall>, count: u64) {
        let stored = match name.map(|name| self.known(name)) {
            None => CallRows::default(),
            Some(Known::Stored(stored)) => stored,
            Some(refused) => panic!("{refused:?}"),
        };
        self.writer.next_rows_are_of(name, stored);
        for _ in 0..count {
            self.writer.append(doc_op(self.next)).unwrap();
            self.writer.append(add_op(self.next)).unwrap();
            self.next += 1;
        }
    }

    fn known(&self, name: &WriteCall) -> Known {
        self.writer.write_calls().known(name)
    }

    fn seal(&mut self) {
        self.writer.append(marker(self.next)).unwrap();
        self.writer.flush().unwrap();
    }

    /// Open it as a node does whose catalog seals `sealed` rows.
    fn reopened(mut self, sealed: u64) -> Self {
        self.writer = open_or_create(&self.dir, sealed, manifest(4)).unwrap();
        self.next = sealed;
        self
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn a_call_that_is_repeated_goes_on_behind_its_rows() {
    let mut log = Log::new("calls_again");
    let first = call(5, &[]);
    log.store(Some(&first), 3);
    assert_eq!(log.known(&again(6, &first)), rows(3, 3));
    log.store(Some(&again(6, &first)), 2);
    // The third try has all of both behind it. The second one, held up on its way, is over.
    assert_eq!(log.known(&again(9, &first)), rows(5, 5));
    assert_eq!(log.known(&again(6, &first)), Known::Over);
    assert_eq!(log.known(&first), Known::Over);
}

#[test]
fn rows_of_other_calls_do_not_count() {
    let mut log = Log::new("calls_others");
    let first = call(5, &[]);
    log.store(Some(&first), 3);
    log.store(None, 4);
    let other = WriteCall {
        writer: vec![2; 16],
        ..call(5, &[])
    };
    log.store(Some(&other), 1);
    assert_eq!(log.known(&again(6, &first)), apart(3, 3));
    log.store(Some(&call(7, &[5, 6])), 2);
    assert_eq!(log.known(&again(6, &first)), apart(3, 3));
    // The writer has given call 5 up, so nobody asks for it, and it is forgotten.
    log.store(Some(&call(8, &[])), 1);
    assert_eq!(log.writer.write_calls(), log.writer.write_calls());
    assert_eq!(log.known(&again(9, &first)), Known::Unknown);
}

/// Vectors for documents that somebody deleted, which the shard makes itself between two calls
/// or as a call begins.
#[test]
fn rows_that_the_shard_makes_do_not_count() {
    let mut log = Log::new("calls_stand_ins");
    let first = call(5, &[]);
    log.store(Some(&first), 3);
    let nobodys = log.writer.next_rows_are_of_nobody();
    assert_eq!(nobodys, None);
    log.writer.append(add_op(3)).unwrap();
    assert_eq!(log.known(&again(6, &first)), rows(3, 3));
    let second = call(7, &[5, 6]);
    log.writer
        .next_rows_are_of(Some(&second), CallRows::default());
    let seconds = log.writer.next_rows_are_of_nobody();
    log.writer.append(add_op(4)).unwrap();
    log.writer.next_rows_are_of_the_call(seconds);
    log.writer.append(add_op(5)).unwrap();
    assert_eq!(log.known(&again(8, &first)), rows(3, 3));
    assert_eq!(log.known(&again(8, &second)), rows(0, 1));
}

/// The shard could not apply the first row of a call, or the log could not take it. The rows
/// that come next are of the call all the same, and one that was taken back does not count.
#[test]
fn rows_that_are_taken_back_do_not_count() {
    let mut log = Log::new("calls_taken_back");
    log.store(Some(&call(4, &[])), 2);
    let first = call(5, &[]);
    log.writer
        .next_rows_are_of(Some(&first), CallRows::default());
    let staged = log.writer.stage([doc_op(2), add_op(2)]).unwrap();
    log.writer.withdraw(staged);
    assert_eq!(log.known(&again(6, &first)), rows(0, 0));
    faults::fail(log.writer.dir(), Step::Write, 1, 1);
    assert!(log.writer.stage([doc_op(2), add_op(2)]).is_err());
    assert!(!faults::clear(log.writer.dir()), "it has failed");
    assert_eq!(log.known(&again(6, &first)), rows(0, 0));
    for (row, is_applied) in [(2, true), (3, false), (3, true)] {
        let staged = log.writer.stage([doc_op(row), add_op(row)]).unwrap();
        match is_applied {
            true => log.writer.commit(staged),
            false => log.writer.withdraw(staged),
        }
    }
    log.next = 4;
    assert_eq!(log.known(&again(6, &first)), rows(2, 2));
    log.seal();
    let log = log.reopened(4);
    assert_eq!(log.known(&again(6, &first)), rows(2, 2));
}

/// The first try has stored nothing here. The log can say so if it goes back to before that try.
#[test]
fn a_call_that_never_came_is_told_from_one_that_the_log_does_not_know() {
    let mut log = Log::new("calls_absent");
    let lost = call(5, &[4]);
    assert_eq!(log.known(&again(6, &lost)), Known::Unknown);
    log.store(Some(&call(4, &[])), 1);
    // Call 4 was not over when 5 went out, so 5 can have been here before it.
    assert_eq!(log.known(&again(6, &lost)), Known::Unknown);
    let mut log = Log::new("calls_absent_after");
    log.store(Some(&call(3, &[])), 1);
    assert_eq!(log.known(&again(6, &lost)), rows(0, 0));
    // Rows from another copy can be those of the first try.
    log.writer.next_rows_are_replayed();
    log.writer.append(doc_op(9)).unwrap();
    assert_eq!(log.known(&again(6, &lost)), Known::Unknown);
}

#[test]
fn a_crash_takes_the_rows_and_their_count() {
    let mut log = Log::new("calls_crash");
    let (before, cut) = (call(1, &[]), call(2, &[1]));
    let gone = call(3, &[1, 2]);
    log.store(Some(&before), 2);
    log.store(Some(&cut), 3);
    log.seal();
    log.store(None, 0);
    log.store(Some(&again(4, &cut)), 2);
    log.store(Some(&gone), 1);
    log.writer.flush().unwrap();
    let mut log = log.reopened(5);
    assert_eq!(log.known(&again(7, &before)), apart(2, 2));
    assert_eq!(log.known(&again(7, &cut)), rows(3, 3));
    assert_eq!(log.known(&again(7, &gone)), Known::Unknown);
    log.store(Some(&call(8, &[1, 2, 3, 4])), 1);
    assert_eq!(log.known(&again(9, &cut)), apart(3, 3));
}

#[test]
fn an_orderly_stop_keeps_the_count_of_the_rows_that_it_keeps() {
    let mut log = Log::new("calls_stop");
    let first = call(1, &[]);
    log.store(Some(&first), 2);
    log.seal();
    log.store(Some(&again(2, &first)), 3);
    log.writer.keep_for_the_next_start(log.next).unwrap();
    let mut log = log.reopened(2);
    assert_eq!(log.known(&again(3, &first)), rows(5, 5));
    // The shard applies them again, which counts no row twice.
    for row in 2..5 {
        log.writer.append(doc_op(row)).unwrap();
    }
    assert!(log.writer.rows_are_back());
    assert_eq!(log.known(&again(3, &first)), rows(5, 5));
}

#[test]
fn a_rewritten_log_knows_the_calls_and_goes_on_with_the_last() {
    let mut log = Log::new("calls_rewritten");
    let (oldest, lost, last) = (call(2, &[]), call(4, &[]), call(6, &[4, 5]));
    log.store(Some(&oldest), 1);
    log.store(Some(&lost), 3);
    log.store(Some(&again(5, &lost)), 1);
    log.store(Some(&last), 2);
    let mut new = Log::new("calls_rewritten_new");
    for row in 0..3 {
        new.writer.append(doc_op(row)).unwrap();
    }
    new.writer.go_on_with(log.writer.write_calls()).unwrap();
    // The last document of the log is still one of the last call.
    assert_eq!(new.known(&again(9, &last)), rows(2, 2));
    new.writer.append(doc_op(3)).unwrap();
    for log in [new.writer.write_calls().clone(), {
        new.writer.append(marker(4)).unwrap();
        new.writer.flush().unwrap();
        new = new.reopened(4);
        new.writer.write_calls().clone()
    }] {
        assert_eq!(log.known(&again(9, &lost)), apart(4, 4));
        assert_eq!(log.known(&again(9, &last)), rows(3, 2));
        let absent = call(3, &[]);
        assert_eq!(log.known(&again(9, &absent)), rows(0, 0));
    }
    // Nobody's rows were the last ones.
    log.store(None, 1);
    let mut new = Log::new("calls_rewritten_none");
    new.writer.go_on_with(log.writer.write_calls()).unwrap();
    new.writer.append(doc_op(0)).unwrap();
    assert_eq!(new.known(&again(9, &last)), apart(2, 2));
}

#[test]
fn the_writer_that_wrote_longest_ago_is_forgotten_first() {
    let mut log = Log::new("calls_many");
    let of = |writer: u64| WriteCall {
        writer: u128::from(writer).to_be_bytes().to_vec(),
        ..call(1, &[])
    };
    for writer in 0..1_024 {
        log.store(Some(&of(writer)), 1);
    }
    let next = |writer| WriteCall {
        number: 2,
        ..of(writer)
    };
    log.store(Some(&next(0)), 1);
    log.store(Some(&of(1_024)), 1);
    let repeated = |writer| WriteCall {
        first_try: 1,
        number: 3,
        ..of(writer)
    };
    assert_eq!(log.known(&repeated(1)), Known::Unknown);
    assert_eq!(log.known(&repeated(2)), apart(1, 1));
}
