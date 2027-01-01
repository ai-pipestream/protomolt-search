//! Up to where a copy says to have every record of a round that was cut off.

use super::progress::{CountedPlace, Filled, RoundProgress};
use super::ReplicaCursor;
use crate::pb::wal::wal_record::Op;
use crate::pb::wal::{
    FlushMarker, LoggedAddDocuments, LoggedAddVectors, LoggedBinding, LoggedDeleteDocument,
    LoggedReplacement, LoggedWriteCall, WalRecord,
};
use crate::pb::{AddDocumentsRequest, AddVectorsRequest, HealthResponse, LogEnd};

fn filled(documents: u64, vectors: u64, deletes: u64) -> Filled {
    Filled {
        documents,
        vectors,
        deletes,
    }
}

/// A round from record 10 of the log "a", where the copy held 5 rows and one delete.
fn round() -> RoundProgress {
    let from = ReplicaCursor {
        primary: "http://a".into(),
        replica: "http://c".into(),
        wal_generation: 3,
        clock: 10,
        log_id: "a".into(),
        log_earlier: Vec::new(),
    };
    RoundProgress::new(from, filled(5, 5, 1))
}

/// The round reads `ops`, from record 11 on.
fn reads(round: &RoundProgress, ops: Vec<Op>) {
    for (clock, op) in (11..).zip(ops) {
        round.reads(&WalRecord {
            clock,
            op: Some(op),
            ..Default::default()
        });
    }
}

/// Documents for `rows` rows, from `first_id` on.
fn documents(first_id: u64, rows: usize) -> Op {
    Op::AddDocuments(LoggedAddDocuments {
        first_id,
        documents: vec![AddDocumentsRequest::default(); rows],
        ..Default::default()
    })
}

fn vectors(rows: usize) -> Op {
    Op::AddVectors(LoggedAddVectors {
        batch: Some(AddVectorsRequest {
            vectors: vec![0.5; 4 * rows],
            dim: 4,
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn delete() -> Op {
    Op::DeleteDocument(LoggedDeleteDocument { doc_id: 2 })
}

fn clock(round: &RoundProgress, held: Filled) -> Option<u64> {
    round.reached(held).map(|it| it.clock)
}

/// The documents of several records come before their vectors, and each delete by itself.
/// The place stays before the first record of which something is missing.
#[test]
fn the_place_is_before_the_first_record_that_lacks_something() {
    let round = round();
    let replacement = Op::Replacement(LoggedReplacement {
        old_doc_id: 1,
        new_doc_id: 7,
    });
    reads(
        &round,
        vec![
            documents(5, 2),
            vectors(2),
            documents(7, 1),
            vectors(1),
            delete(),
            replacement,
        ],
    );
    for (held, at) in [
        (filled(5, 5, 1), None),
        (filled(6, 5, 1), None),
        (filled(7, 5, 1), Some(11)),
        (filled(8, 5, 1), Some(11)),
        (filled(8, 6, 1), Some(11)),
        (filled(8, 7, 1), Some(13)),
        (filled(8, 8, 1), Some(14)),
        (filled(8, 8, 2), Some(15)),
        (filled(8, 8, 3), Some(16)),
        (filled(7, 7, 3), Some(12)),
    ] {
        assert_eq!(clock(&round, held), at, "{held:?}");
    }
    let end = CountedPlace {
        clock: 16,
        filled: filled(8, 8, 3),
    };
    assert_eq!(round.reached(filled(8, 8, 3)), Some(end));
}

/// Rows with a vector alone come before a document. Its slot is behind theirs, and a copy
/// that has it has not the document after it.
#[test]
fn a_document_behind_vectors_alone_counts_by_its_row() {
    let round = round();
    let source = HealthResponse {
        wal_log_id: "a".into(),
        slot_offset: 100,
        ..Default::default()
    };
    round.follows(&source, filled(5, 5, 1));
    reads(
        &round,
        vec![
            vectors(2),
            documents(107, 1),
            vectors(1),
            documents(108, 1),
            vectors(1),
        ],
    );
    for (held, at) in [
        (filled(5, 7, 1), Some(11)),
        (filled(8, 7, 1), Some(12)),
        (filled(8, 8, 1), Some(13)),
        (filled(9, 8, 1), Some(14)),
        (filled(9, 9, 1), Some(15)),
    ] {
        assert_eq!(clock(&round, held), at, "{held:?}");
    }
}

/// A flush, the note of a write call and a delete of a row that is not there add nothing
/// to what the copy holds. None of them brings the place past a record that is missing.
#[test]
fn a_record_that_adds_nothing_moves_the_place_past_nothing_missing() {
    let flush = || Op::Flush(FlushMarker::default());
    let call = || Op::WriteCall(LoggedWriteCall::default());
    let round = round();
    reads(
        &round,
        vec![
            flush(),
            documents(5, 1),
            call(),
            vectors(1),
            flush(),
            delete(),
            documents(6, 1),
            flush(),
        ],
    );
    assert_eq!(clock(&round, filled(5, 5, 1)), None);
    assert_eq!(clock(&round, filled(6, 5, 1)), Some(13));
    assert_eq!(clock(&round, filled(6, 6, 1)), Some(15));
    // The delete changed nothing in the copy, so nobody knows that it came.
    assert_eq!(clock(&round, filled(7, 6, 1)), Some(15));
    round.has_all();
    assert_eq!(clock(&round, filled(7, 6, 1)), None);
}

/// Nothing counts a binding, so the copy has it once it has confirmed it, and with a row
/// after it: a restart can take both away.
#[test]
fn a_binding_counts_once_the_copy_has_confirmed_it() {
    let unconfirmed = round();
    let binding = || Op::Bind(LoggedBinding::default());
    reads(&unconfirmed, vec![binding(), documents(5, 1)]);
    assert_eq!(clock(&unconfirmed, filled(6, 5, 1)), None);

    let round = round();
    reads(&round, vec![binding()]);
    assert_eq!(clock(&round, filled(6, 6, 1)), None);
    round.has_all();
    assert_eq!(clock(&round, filled(6, 6, 1)), None);
    round.reads(&WalRecord {
        clock: 12,
        op: Some(documents(5, 1)),
        ..Default::default()
    });
    assert_eq!(clock(&round, filled(5, 5, 1)), None);
    assert_eq!(clock(&round, filled(6, 5, 1)), Some(12));
}

/// What the copy has confirmed is not kept apart any more, and is stated only as long as
/// the copy holds it.
#[test]
fn a_confirmed_place_goes_with_the_rows() {
    let round = round();
    reads(&round, vec![documents(5, 1), vectors(1), documents(6, 1)]);
    round.has_the_earlier();
    assert_eq!(clock(&round, filled(6, 6, 1)), Some(12));
    assert_eq!(clock(&round, filled(7, 6, 1)), Some(13));
    assert_eq!(clock(&round, filled(6, 5, 1)), None);
}

/// The primary started again and its log goes on under another name: a place past the end
/// of the old one is named by the new one. Where the copy held more than the log had at that
/// end, it can have records that the restart cut off, and the counts tell nothing further.
#[test]
fn a_place_past_the_end_of_the_log_has_its_new_name() {
    let source = |log_id: &str, ends: &[(&str, u64)]| HealthResponse {
        wal_log_id: log_id.into(),
        wal_earlier_logs: (ends.iter())
            .map(|(log_id, end_clock)| LogEnd {
                log_id: log_id.to_string(),
                end_clock: *end_clock,
            })
            .collect(),
        ..Default::default()
    };
    let before = filled(5, 5, 1);
    for (source, before, at) in [
        (source("a", &[]), before, Some((14, "a"))),
        (source("b", &[("a", 12)]), before, Some((14, "b"))),
        (source("b", &[("a", 12)]), filled(6, 6, 1), Some((14, "b"))),
        (source("b", &[("a", 12)]), filled(7, 6, 1), Some((12, "a"))),
        (source("b", &[("a", 12)]), filled(6, 6, 2), Some((12, "a"))),
        (source("b", &[("a", 14)]), filled(7, 7, 1), Some((14, "a"))),
        (source("b", &[("a", 10)]), before, Some((14, "b"))),
        (source("b", &[("z", 12)]), before, None),
    ] {
        let round = round();
        round.follows(&source, before);
        reads(
            &round,
            vec![documents(5, 1), vectors(1), documents(6, 1), vectors(1)],
        );
        let clock = clock(&round, filled(7, 7, 2));
        let named = clock.map(|clock| (clock, round.log_at(clock).log_id));
        let at = at.map(|(clock, log_id)| (clock, log_id.to_string()));
        assert_eq!(named, at, "{before:?} {source:?}");
    }
}
