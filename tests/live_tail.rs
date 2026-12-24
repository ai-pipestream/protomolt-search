//! The live tail of a reshard brings each child every row of its range once:
//! rows that have only a vector or only a document, rounds that are repeated
//! or cut short, and writes that arrive during the cutover.

#[allow(dead_code)]
mod common;
#[path = "common/scratch.rs"]
mod scratch;
#[path = "live_tail/support.rs"]
mod support;

use pipestream_search::config::load_shard_map;
use pipestream_search::replication::{atomic_live_cutover, catch_up_children_once};
use support::Row::{self, Document, Full, Vector};
use support::{add_document, add_vector, flush, serve_coordinator, test_root, Reshard, Source};
use tonic::Code;

/// Rows arrive in several rounds, one row at a time, so that one child gets
/// nothing in each of them. Some rounds bring nothing at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_of_vectors_alone_is_resharded_in_rounds_and_cut_over() {
    let root = test_root("vectors");
    let mut source = Source::start(&root).await;
    source.write(&[Vector; 6]).await;
    let mut reshard = Reshard::start(&source, &root, 2).await;
    for round in 0..4 {
        reshard.round("a round without new rows").await;
        source.write(&[Vector]).await;
        let when = format!("round {round}");
        reshard.round(&when).await;
        reshard.assert_holds(&source, &when).await;
    }
    source.write(&[Vector, Vector]).await;
    let (coordinator, map) = serve_coordinator(&source.addr, &root).await;
    let state = root.join("live.toml");
    reshard.state = atomic_live_cutover(&coordinator, &reshard.state, &state, &map)
        .await
        .unwrap();
    reshard.assert_holds(&source, "after the cutover").await;
    let published = load_shard_map(&map).unwrap();
    assert_eq!((published.generation, published.shards.len()), (2, 2));
}

/// The slot that a flush gives a row without a document is not one more
/// document that the child already has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_document_after_a_row_without_one_reaches_the_child() {
    let root = test_root("after-vector");
    let mut source = Source::start(&root).await;
    source.write(&[Full]).await;
    let mut reshard = Reshard::start(&source, &root, 1).await;
    source.write(&[Vector]).await;
    reshard.round("the row without a document").await;
    source.write(&[Full]).await;
    reshard.round("the row after it").await;
    reshard.assert_holds(&source, "the row after it").await;
}

/// A segment of vectors alone names no analysis for the documents that a
/// child gets later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documents_that_name_their_analysis_come_after_vectors_alone() {
    let root = test_root("named-analysis");
    let mut source = Source::start_naming_the_analysis(&root).await;
    source.write(&[Vector, Vector]).await;
    let mut reshard = Reshard::start(&source, &root, 2).await;
    let rounds: [&[Row]; 4] = [
        &[Vector; 3],
        &[Full; 4],
        &[Vector; 2],
        &[Full, Vector, Full],
    ];
    for (number, rows) in rounds.into_iter().enumerate() {
        source.write(rows).await;
        let when = format!("round {number}");
        reshard.round(&when).await;
        reshard.assert_holds(&source, &when).await;
    }
}

/// Every segment a source can write, in rounds of one segment and in one
/// round of many. A shard that sealed a documents-only segment takes no more
/// vectors, so these come last. Each round is repeated from its older
/// records.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_part_of_a_row_lands_on_the_slot_of_its_row() {
    let rounds: [&[&[Row]]; 6] = [
        &[&[Vector]],
        &[&[Full]],
        &[&[Vector, Full]],
        &[
            &[Vector, Vector],
            &[Full, Vector, Full],
            &[Vector],
            &[Full],
            &[Vector],
        ],
        &[&[Full, Full], &[Vector], &[Document], &[Document, Document]],
        &[&[Document]],
    ];
    for children in [1, 2] {
        let root = test_root(&format!("slots-{children}"));
        let mut source = Source::start(&root).await;
        source.write(&[Full, Full]).await;
        let mut reshard = Reshard::start(&source, &root, children).await;
        let mut records = vec![reshard.state.clone()];
        for (number, segments) in rounds.iter().enumerate() {
            for segment in *segments {
                source.write(segment).await;
            }
            let when = format!("{children} children, round {number}");
            reshard.round(&when).await;
            reshard.assert_holds(&source, &when).await;
            for (older, record) in records.iter().enumerate() {
                let when = format!("{when} repeated from record {older}");
                let repeated = catch_up_children_once(record).await;
                assert_eq!(repeated.as_ref(), Ok(&reshard.state), "{when}");
                reshard.assert_holds(&source, &when).await;
            }
            records.push(reshard.state.clone());
        }
    }
}

/// The source seals rows with a document around rows without one as one
/// segment. The rows of one child then end with a row without a document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segment_whose_rows_part_unevenly_reaches_both_children() {
    let root = test_root("uneven");
    let mut source = Source::start(&root).await;
    source.write(&[Full, Full]).await;
    let mut reshard = Reshard::start(&source, &root, 2).await;
    let mut rows = [Full, Vector].repeat(4);
    rows.push(Full);
    source.write(&rows).await;
    let without_document = reshard.children.iter().filter(|child| {
        let last = child.rows_of(&source).last().copied();
        last.is_some_and(|(_, parts)| parts == Vector)
    });
    assert_eq!(without_document.count(), 1);
    reshard.round("the uneven segment").await;
    reshard.assert_holds(&source, "the uneven segment").await;
}

/// A flush makes a segment, and a shard of many small segments answers
/// slowly. How often the source sealed the rows of a round does not show on
/// the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_makes_one_segment_of_like_rows() {
    let root = test_root("segments");
    let mut source = Source::start(&root).await;
    source.write(&[Full]).await;
    let mut reshard = Reshard::start(&source, &root, 1).await;
    for _ in 0..12 {
        source.write(&[Full]).await;
    }
    reshard.round("twelve segments of one row").await;
    assert_eq!(reshard.children[0].segments(), [1, 12]);
    for _ in 0..4 {
        source.write(&[Vector]).await;
        source.write(&[Full]).await;
    }
    reshard.round("rows without a document between").await;
    assert_eq!(reshard.children[0].segments(), [1, 12, 8]);
    for _ in 0..3 {
        source.write(&[Document]).await;
    }
    reshard.round("documents alone").await;
    assert_eq!(reshard.children[0].segments(), [1, 12, 8, 3]);
    reshard.assert_holds(&source, "three rounds").await;
}

/// A long run of rows without a document is not held back whole until the
/// next row that has one. The flush for it stays where it was when the round
/// is repeated: later, it would find the last row without its vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_run_of_rows_without_a_document_is_sent_in_between() {
    let root = test_root("long-run");
    let mut source = Source::start(&root).await;
    source.write(&[Full]).await;
    let mut reshard = Reshard::start(&source, &root, 1).await;
    source.write(&[Full]).await;
    source.write(&[Vector; 1030]).await;
    source.write(&[Full]).await;
    let faults = reshard.children[0].faults.clone();
    faults.refuse_after("AddVectors", 1031, Code::Unavailable);
    reshard.refused_round("the last vector is refused").await;
    faults.heal();
    reshard.round("a long run").await;
    assert_eq!(reshard.children[0].segments(), [1, 1, 1031]);
}

/// A round ends after each number of the calls it makes to the child, and
/// the next one starts from the same record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_cut_short_anywhere_is_finished_by_the_next() {
    let segments: [&[Row]; 6] = [
        &[Vector],
        &[Full],
        &[Vector, Vector],
        &[Full],
        &[Vector],
        &[Document, Document],
    ];
    let calls = [("AddDocuments", 4), ("AddVectors", 6), ("Flush", 3)];
    let cuts = calls.map(|(rpc, calls)| (0..=calls).map(move |answered| (rpc, calls, answered)));
    for (rpc, calls, answered) in cuts.into_iter().flatten() {
        let when = format!("{rpc} refused after {answered} calls");
        let root = test_root(&format!("cut-{rpc}-{answered}"));
        let mut source = Source::start(&root).await;
        source.write(&[Full]).await;
        let mut reshard = Reshard::start(&source, &root, 1).await;
        for segment in segments {
            source.write(segment).await;
        }
        let faults = reshard.children[0].faults.clone();
        faults.refuse_after(rpc, answered, Code::Unavailable);
        if answered < calls {
            let refusal = reshard.refused_round(&when).await;
            assert!(refusal.contains("refused by the test"), "{when}: {refusal}");
            faults.heal();
        }
        reshard.round(&when).await;
        reshard.assert_holds(&source, &when).await;
    }
}

/// The slot counts of the child agree with the source: only the number of
/// documents shows that one is missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_lost_a_document_is_refused() {
    let root = test_root("lost");
    let mut source = Source::start(&root).await;
    source.write(&[Full]).await;
    let mut reshard = Reshard::start(&source, &root, 1).await;
    source.write(&[Full]).await;
    add_vector(&mut reshard.children[0].client, 1).await;
    flush(&mut reshard.children[0].client).await;
    let refusal = reshard.refused_round("the row lacks its document").await;
    assert!(
        refusal.contains("hold 1 documents, and the source 2"),
        "{refusal}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_gained_a_document_or_a_row_is_refused() {
    let root = test_root("gained");
    let mut source = Source::start(&root).await;
    source.write(&[Full]).await;
    let mut reshard = Reshard::start(&source, &root, 1).await;
    source.write(&[Vector]).await;
    add_document(&mut reshard.children[0].client, 1).await;
    let refusal = reshard.refused_round("the row got a document").await;
    assert!(
        refusal.contains("hold 2 documents, and the source 1"),
        "{refusal}"
    );

    let root = test_root("gained-row");
    let mut source = Source::start(&root).await;
    source.write(&[Full]).await;
    let mut reshard = Reshard::start(&source, &root, 1).await;
    add_vector(&mut reshard.children[0].client, 1).await;
    let refusal = reshard.refused_round("the child has a row more").await;
    assert!(refusal.contains("it holds 2/1"), "{refusal}");
}

/// A record of a release that counted the documents it sent, and not the
/// empty slots, starts the next round at the same row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_that_counts_documents_only_is_taken_up() {
    let root = test_root("older-record");
    let mut source = Source::start(&root).await;
    source.write(&[Full]).await;
    let mut reshard = Reshard::start(&source, &root, 1).await;
    source.write(&[Vector, Vector]).await;
    reshard.round("the rows without a document").await;
    assert_eq!(reshard.state.children[0].applied_documents, 2);
    reshard.state.children[0].applied_documents = 0;
    source.write(&[Full]).await;
    reshard.round("a document after them").await;
    reshard.assert_holds(&source, "a document after them").await;
}

/// A row goes to the source itself while the children take what the last
/// round read. A cutover that went through would publish children without
/// it. The next cutover brings it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cutover_that_would_leave_a_row_behind_is_refused() {
    let root = test_root("late-row");
    let mut source = Source::start(&root).await;
    source.write(&[Full]).await;
    let mut reshard = Reshard::start(&source, &root, 1).await;
    source.write(&[Full]).await;
    let (coordinator, map) = serve_coordinator(&source.addr, &root).await;
    let state = root.join("live.toml");
    let faults = reshard.children[0].faults.clone();
    faults.hold("Flush");
    let late_row = async {
        faults.wait_for_calls("Flush", 1).await;
        source.write(&[Full]).await;
        faults.heal();
    };
    let cutover = atomic_live_cutover(&coordinator, &reshard.state, &state, &map);
    let (cutover, ()) = tokio::join!(cutover, late_row);
    let refusal = cutover.map(|_| ()).expect_err("the children lack a row");
    assert!(
        refusal.contains("was written to during the cutover"),
        "{refusal}"
    );
    assert_eq!(load_shard_map(&map).unwrap().generation, 1);

    reshard.state = atomic_live_cutover(&coordinator, &reshard.state, &state, &map)
        .await
        .unwrap();
    reshard
        .assert_holds(&source, "after the second cutover")
        .await;
    assert_eq!(load_shard_map(&map).unwrap().generation, 2);
}
