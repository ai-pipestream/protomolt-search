//! Per-query cost of a checked SPLADE section, and one mapped section
//! shared across threads and kept until reopen.

use std::io::ErrorKind;

use pipestream_search::postings::{Bm25Index, Bm25Reader};
use pipestream_search::turbo_bridge::splade::{
    SpladeFieldIndex, SpladeSectionReader, SPLADE_BLOCK_SIZE,
};

use super::saved_splade_store_from;
use super::scratch::scratch_path;

/// Docs per term in [`many_term_section`]: three blocks of
/// [`SPLADE_BLOCK_SIZE`], the last one partial.
const MANY_TERM_DOCS: u32 = 2 * SPLADE_BLOCK_SIZE as u32 + 44;
const MANY_TERMS: usize = 8;

/// `MANY_TERMS` terms `t0`..`t7`, each with a posting on every one of
/// `MANY_TERM_DOCS` docs, so each term holds three blocks.
fn many_term_section() -> Vec<u8> {
    let scale_bits = 1.0_f32.to_bits();
    let mut idx = SpladeFieldIndex::default();
    for doc in 0..MANY_TERM_DOCS {
        let impacts: Vec<(String, u16)> = (0..MANY_TERMS)
            .map(|t| {
                (
                    format!("t{t}"),
                    1 + ((doc as u16 * 7 + t as u16 * 13) % 200),
                )
            })
            .collect();
        idx.insert_doc(doc, scale_bits, &impacts).unwrap();
    }
    let mut out = Vec::new();
    idx.write(&mut out).unwrap();
    out
}

/// Walk a section's layout and return, per term, its name and the byte
/// offset of its first posting. The layout: a 16-byte section header,
/// then per term a u16 length, the term, a u32 df, a u32 block count,
/// 12 bytes per block and 10 bytes per posting.
fn first_postings(section: &[u8]) -> Vec<(String, usize)> {
    let u16_at = |at: usize| usize::from(u16::from_le_bytes([section[at], section[at + 1]]));
    let u32_at = |at: usize| u32::from_le_bytes(section[at..at + 4].try_into().unwrap()) as usize;
    let terms = u32_at(12);
    let mut at = 16;
    let mut out = Vec::with_capacity(terms);
    for _ in 0..terms {
        let len = u16_at(at);
        let term = String::from_utf8(section[at + 2..at + 2 + len].to_vec()).unwrap();
        at += 2 + len;
        let df = u32_at(at);
        let blocks = u32_at(at + 4);
        let first = at + 8 + 12 * blocks;
        out.push((term, first));
        at = first + 10 * df;
    }
    assert_eq!(
        at,
        section.len(),
        "the layout walk ends at the section's end"
    );
    out
}

#[test]
fn a_query_costs_only_its_own_terms_blocks_and_the_same_on_repeat() {
    let clean = many_term_section();
    let layout = first_postings(&clean);
    assert_eq!(layout.len(), MANY_TERMS);
    let blocks_per_term = u64::from(MANY_TERM_DOCS.div_ceil(SPLADE_BLOCK_SIZE as u32));
    assert_eq!(blocks_per_term, 3);

    // Break the first posting of every term the query does not name: a
    // zero impact is out of bounds, so the check at open fails the
    // section. A query that walked any of those terms' postings would
    // fail the same way.
    let mut broken = clean.clone();
    for (term, first) in &layout {
        if term != "t2" && term != "t5" {
            broken[first + 4..first + 6].copy_from_slice(&0_u16.to_le_bytes());
        }
    }
    assert_eq!(
        SpladeSectionReader::open(&broken).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    for query in [
        vec![("t2".to_string(), 1.0_f32)],
        vec![("t2".to_string(), 1.0_f32), ("t5".to_string(), 0.5)],
    ] {
        let expected = SpladeSectionReader::open(&clean)
            .unwrap()
            .score_top_k_with_floor(&query, 0.0, 0.0, 10, |_| true);
        assert_eq!(
            expected.2.total_blocks,
            blocks_per_term * query.len() as u64,
            "total_blocks covers the query's terms and no other"
        );
        let first =
            SpladeSectionReader::score_validated_with_floor(&broken, &query, 0.0, 0.0, 10, |_| {
                true
            })
            .unwrap();
        assert_eq!(first, expected);
        for _ in 0..3 {
            let again = SpladeSectionReader::score_validated_with_floor(
                &broken,
                &query,
                0.0,
                0.0,
                10,
                |_| true,
            )
            .unwrap();
            assert_eq!(again.2, first.2, "a repeated query reports the same cost");
            assert_eq!(again.0, first.0);
        }
    }
}

#[test]
fn readers_share_one_mapped_section_across_threads_and_keep_it_until_reopen() {
    let path = scratch_path("splade_shared_section.bm25");
    saved_splade_store_from(&path, 10);
    let reader = Bm25Reader::open(&path).unwrap();
    let query = [("a".to_string(), 1.0_f32)];
    let score = |reader: &Bm25Reader| {
        reader
            .field(0)
            .score_splade(&query, 0.0, 3, &|_| true)
            .unwrap()
    };
    let old = score(&reader);
    assert_eq!(old.0, vec![(3, 13.0), (2, 12.0), (1, 11.0)]);

    // A new generation is installed the way the store installs one: it
    // is written beside the live file and renamed over it. Threads keep
    // scoring the reader opened before the install while it happens.
    let next = scratch_path("splade_shared_section.next.bm25");
    saved_splade_store_from(&next, 40);
    let installed = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    let mut rounds = 0;
                    while !installed.load(std::sync::atomic::Ordering::Acquire) || rounds < 50 {
                        assert_eq!(score(&reader), old);
                        rounds += 1;
                    }
                })
            })
            .collect();
        std::fs::rename(&*next, &*path).unwrap();
        installed.store(true, std::sync::atomic::Ordering::Release);
        for worker in workers {
            worker.join().unwrap();
        }
    });
    assert_eq!(score(&reader), old, "the old reader keeps its bytes");

    let reopened = Bm25Reader::open(&path).unwrap();
    assert_eq!(
        score(&reopened).0,
        vec![(3, 43.0), (2, 42.0), (1, 41.0)],
        "a reopen reads the new generation"
    );
}
