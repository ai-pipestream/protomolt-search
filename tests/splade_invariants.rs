use std::collections::BTreeMap;
use std::io::ErrorKind;

use pipestream_search::postings::{
    AnalyzedDoc, AnalyzedField, Bm25Index, Bm25Reader, Bm25Store, SpillBuilder,
};
use pipestream_search::turbo_bridge::splade::{
    quantize_splade_impacts, SpladeFieldIndex, SpladeSectionReader, SPLADE_BLOCK_SIZE,
    SPLADE_SECTION_MAGIC,
};

#[path = "common/scratch.rs"]
mod scratch;
use scratch::scratch_path;

#[path = "splade_invariants/cost.rs"]
mod cost;

fn direct_field(scale_bits: u32, postings: BTreeMap<String, Vec<(u32, u16)>>) -> SpladeFieldIndex {
    let mut field = SpladeFieldIndex::default();
    field.scale_bits = scale_bits;
    field.postings = postings;
    field
}

fn encode_raw_single_term_section(
    base_scale: f32,
    term: &[u8],
    blocks: &[(u32, u16, u16, f32)],
    postings: &[(u32, u16, f32)],
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(SPLADE_SECTION_MAGIC);
    out.extend_from_slice(&base_scale.to_bits().to_le_bytes());
    out.extend_from_slice(&1_u32.to_le_bytes());
    out.extend_from_slice(&(term.len() as u16).to_le_bytes());
    out.extend_from_slice(term);
    out.extend_from_slice(&(postings.len() as u32).to_le_bytes());
    out.extend_from_slice(&(blocks.len() as u32).to_le_bytes());
    for &(max_doc, max_q, blen, max_scale) in blocks {
        out.extend_from_slice(&max_doc.to_le_bytes());
        out.extend_from_slice(&max_q.to_le_bytes());
        out.extend_from_slice(&blen.to_le_bytes());
        out.extend_from_slice(&max_scale.to_bits().to_le_bytes());
    }
    for &(doc_id, q, scale) in postings {
        out.extend_from_slice(&doc_id.to_le_bytes());
        out.extend_from_slice(&q.to_le_bytes());
        out.extend_from_slice(&scale.to_bits().to_le_bytes());
    }
    out
}

#[test]
fn wand_loop_reproducer_rejected_in_raw_section_and_field_index() {
    let mut raw_postings: Vec<(u32, u16, f32)> = (10..137).map(|d| (d, 1, 1.0)).collect();
    raw_postings.push((2, 1, 1.0));
    raw_postings.push((300, 1000, 1.0));
    assert_eq!(raw_postings.len(), SPLADE_BLOCK_SIZE + 1);
    let raw = encode_raw_single_term_section(
        1.0,
        b"t",
        &[(2, 1, 128, 1.0), (300, 1000, 1, 1.0)],
        &raw_postings,
    );
    assert_eq!(
        SpladeSectionReader::open(&raw).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        SpladeFieldIndex::decode(&raw).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    let scale_bits = 1.0_f32.to_bits();
    let mut idx = SpladeFieldIndex::default();
    for doc in 10..137_u32 {
        idx.insert_doc(doc, scale_bits, &[("t".into(), 1)]).unwrap();
    }
    let err = idx
        .insert_doc(2, scale_bits, &[("t".into(), 1)])
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert_eq!(idx.postings["t"].len(), 127);

    assert_eq!(
        idx.insert_doc(2, scale_bits, &[("disjoint_term".into(), 1)])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );

    idx.insert_doc(300, scale_bits, &[("t".into(), 1000)])
        .unwrap();
    let (hits, _, _) = idx
        .score_top_k_with_floor(&[("t".into(), 1.0)], 0.0, 5.0, 1, |_| true)
        .unwrap();
    assert_eq!(hits, vec![(300, 1000.0)]);

    let mut bypassed = direct_field(
        scale_bits,
        BTreeMap::from([(
            "t".to_string(),
            raw_postings.iter().map(|&(d, q, _)| (d, q)).collect(),
        )]),
    );
    let mut out = Vec::new();
    assert_eq!(
        bypassed.write(&mut out).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(out.is_empty());
    // An index that cannot encode its own postings is an error, never
    // an empty answer that reads as "nothing matched".
    assert_eq!(
        bypassed
            .score_top_k_with_floor(&[("t".into(), 1.0)], 0.0, 5.0, 1, |_| true)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    bypassed.postings.get_mut("t").unwrap()[127] = (137, 1);
    let (fixed_hits, _, _) = bypassed
        .score_top_k_with_floor(&[("t".into(), 1.0)], 0.0, 5.0, 1, |_| true)
        .unwrap();
    assert_eq!(fixed_hits, vec![(300, 1000.0)]);
}

#[test]
fn open_rejects_duplicate_and_cross_block_out_of_order_doc_ids() {
    let dup =
        encode_raw_single_term_section(1.0, b"dup", &[(5, 2, 2, 1.0)], &[(5, 1, 1.0), (5, 2, 1.0)]);
    assert_eq!(
        SpladeSectionReader::open(&dup).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    for bad_second_start in [127_u32, 64_u32] {
        let mut postings: Vec<(u32, u16, f32)> = (0..128).map(|d| (d, 3, 1.0)).collect();
        postings.push((bad_second_start, 3, 1.0));
        postings.push((200, 3, 1.0));
        let raw = encode_raw_single_term_section(
            1.0,
            b"cross",
            &[(127, 3, 128, 1.0), (200, 3, 2, 1.0)],
            &postings,
        );
        assert_eq!(
            SpladeSectionReader::open(&raw).unwrap_err().kind(),
            ErrorKind::InvalidData,
            "cross-block non-monotonic start {bad_second_start} must be rejected"
        );
    }
}

#[test]
fn exhaustion_sentinel_doc_id_rejected_everywhere_while_max_minus_one_roundtrips() {
    let scale_bits = 0.5_f32.to_bits();
    let mut valid = SpladeFieldIndex::default();
    valid
        .insert_doc(u32::MAX - 1, scale_bits, &[("edge".into(), 12)])
        .unwrap();
    assert_eq!(
        valid
            .insert_doc(u32::MAX, scale_bits, &[("edge".into(), 12)])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        valid.insert_doc(u32::MAX, 0, &[]).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    let mut bytes = Vec::new();
    valid.write(&mut bytes).unwrap();
    let reader = SpladeSectionReader::open(&bytes).unwrap();
    assert_eq!(SpladeFieldIndex::decode(&bytes).unwrap(), valid);
    let (hits, _) = reader.score_top_k(&[("edge".into(), 2.0)], 0.0, 1, |_| true);
    assert_eq!(hits, vec![(u32::MAX - 1, 12.0)]);

    let direct_sentinel = direct_field(
        scale_bits,
        BTreeMap::from([("edge".into(), vec![(u32::MAX, 4)])]),
    );
    assert_eq!(
        direct_sentinel.write(&mut Vec::new()).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    let raw_sentinel = encode_raw_single_term_section(
        0.5,
        b"edge",
        &[(u32::MAX, 4, 1, 0.5)],
        &[(u32::MAX, 4, 0.5)],
    );
    assert_eq!(
        SpladeSectionReader::open(&raw_sentinel).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn open_rejects_block_max_doc_mismatching_final_posting() {
    let postings: Vec<(u32, u16, f32)> = (10..140).map(|d| (d, 4, 1.0)).collect();
    let valid = encode_raw_single_term_section(
        1.0,
        b"blk",
        &[(137, 4, 128, 1.0), (139, 4, 2, 1.0)],
        &postings,
    );
    assert!(SpladeSectionReader::open(&valid).is_ok());

    for bad_blocks in [
        [(136, 4, 128, 1.0), (139, 4, 2, 1.0)],
        [(138, 4, 128, 1.0), (139, 4, 2, 1.0)],
        [(137, 4, 128, 1.0), (138, 4, 2, 1.0)],
        [(137, 4, 128, 1.0), (140, 4, 2, 1.0)],
        [(137, 4, 128, 1.0), (u32::MAX, 4, 2, 1.0)],
    ] {
        let bad = encode_raw_single_term_section(1.0, b"blk", &bad_blocks, &postings);
        assert_eq!(
            SpladeSectionReader::open(&bad).unwrap_err().kind(),
            ErrorKind::InvalidData,
            "mismatched block headers {bad_blocks:?} must fail validation"
        );
    }
}

#[test]
fn open_and_write_reject_invalid_quantized_impact_bounds() {
    for (block_max_q, posting_q) in [(7_u16, 0_u16), (0, 0), (7, 8), (100, 65535)] {
        let raw = encode_raw_single_term_section(
            1.0,
            b"q",
            &[(3, block_max_q, 1, 1.0)],
            &[(3, posting_q, 1.0)],
        );
        assert_eq!(
            SpladeSectionReader::open(&raw).unwrap_err().kind(),
            ErrorKind::InvalidData,
            "block_max_q={block_max_q} posting_q={posting_q} must fail"
        );
    }

    let zero_q = direct_field(
        1.0_f32.to_bits(),
        BTreeMap::from([("q".into(), vec![(0, 0)])]),
    );
    assert_eq!(
        zero_q.write(&mut Vec::new()).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn open_insert_and_write_reject_invalid_posting_and_block_scales() {
    for valid_scale in [0.5_f32, 1.0] {
        let ok =
            encode_raw_single_term_section(1.0, b"s", &[(1, 5, 1, 1.0)], &[(1, 5, valid_scale)]);
        assert!(SpladeSectionReader::open(&ok).is_ok());
    }

    for bad_posting_scale in [
        0.0_f32,
        -0.0,
        -0.25,
        f32::NAN,
        f32::INFINITY,
        f32::NEG_INFINITY,
        1.0001,
    ] {
        let bad = encode_raw_single_term_section(
            1.0,
            b"s",
            &[(1, 5, 1, 1.0)],
            &[(1, 5, bad_posting_scale)],
        );
        assert_eq!(
            SpladeSectionReader::open(&bad).unwrap_err().kind(),
            ErrorKind::InvalidData,
            "bad posting_scale={bad_posting_scale} must fail"
        );
    }

    let mut idx = SpladeFieldIndex::default();
    for bad_scale in [
        0.0_f32,
        -0.0,
        -1.0,
        f32::NAN,
        f32::INFINITY,
        f32::NEG_INFINITY,
    ] {
        assert_eq!(
            idx.insert_doc(0, bad_scale.to_bits(), &[("s".into(), 5)])
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }

    idx.insert_doc(4, 0.25_f32.to_bits(), &[("s".into(), 5)])
        .unwrap();
    idx.insert_doc(4, 0.25_f32.to_bits(), &[("s".into(), 9)])
        .unwrap();
    assert_eq!(idx.postings["s"], vec![(4, 9)]);
    assert_eq!(
        idx.insert_doc(4, 0.5_f32.to_bits(), &[("other".into(), 3)])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );

    let mut corrupt_scales = idx.clone();
    corrupt_scales.scales.insert(4, f32::NAN.to_bits());
    assert_eq!(
        corrupt_scales.write(&mut Vec::new()).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn u16_max_term_length_boundary_enforced_across_quantize_index_spill_and_open() {
    let exact_max = "k".repeat(usize::from(u16::MAX));
    let over_max = "k".repeat(usize::from(u16::MAX) + 1);

    let (scale, quantized, _) = quantize_splade_impacts(&[(exact_max.clone(), 2.0)], 4, 8).unwrap();
    let mut idx = SpladeFieldIndex::default();
    idx.insert_doc(0, scale.to_bits(), &quantized).unwrap();
    let mut bytes = Vec::new();
    idx.write(&mut bytes).unwrap();
    assert_eq!(bytes.len() as u64, idx.encoded_len());
    let reader = SpladeSectionReader::open(&bytes).unwrap();
    assert_eq!(SpladeFieldIndex::decode(&bytes).unwrap(), idx);
    let (hits, _) = reader.score_top_k(&[(exact_max, 1.0)], 0.0, 1, |_| true);
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, 0);

    for (weight, cap) in [(2.0_f32, 4_usize), (0.0, 4), (2.0, 0)] {
        assert_eq!(
            quantize_splade_impacts(&[(over_max.clone(), weight)], cap, 8)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }
    assert_eq!(
        idx.insert_doc(1, 1.0_f32.to_bits(), &[(over_max.clone(), 5)])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    let direct_over = direct_field(
        1.0_f32.to_bits(),
        BTreeMap::from([(over_max.clone(), vec![(0, 5)])]),
    );
    assert_eq!(
        direct_over.write(&mut Vec::new()).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    let empty_term = encode_raw_single_term_section(1.0, b"", &[(0, 1, 1, 1.0)], &[(0, 1, 1.0)]);
    assert_eq!(
        SpladeSectionReader::open(&empty_term).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    let empty_df = encode_raw_single_term_section(1.0, b"a", &[], &[]);
    assert_eq!(
        SpladeSectionReader::open(&empty_df).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    let spill_dir = scratch_path(&format!("splade-term-cap-{}", std::process::id()));
    std::fs::create_dir_all(&spill_dir).unwrap();
    let mut spill = SpillBuilder::create_with_text_fields(&spill_dir, &["body"]).unwrap();
    let doc = AnalyzedDoc {
        fields: vec![AnalyzedField {
            terms: vec![("ok".into(), 1, vec![(0, 2)])],
            length: 1,
            splade: vec![(over_max, 5)],
            splade_scale_bits: 1.0_f32.to_bits(),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(
        spill
            .add_document_with_lineage(0, "ok".into(), doc, None)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    let _ = std::fs::remove_dir_all(&spill_dir);
}

/// Two terms, `a` then `b`, each with postings on docs 0..4.
fn two_term_section() -> Vec<u8> {
    let scale_bits = 1.0_f32.to_bits();
    let mut idx = SpladeFieldIndex::default();
    for doc in 0..4 {
        idx.insert_doc(
            doc,
            scale_bits,
            &[("a".into(), 10 + doc as u16), ("b".into(), 20 + doc as u16)],
        )
        .unwrap();
    }
    let mut out = Vec::new();
    idx.write(&mut out).unwrap();
    out
}

/// Where term `b`'s first posting starts in [`two_term_section`]: the
/// section header, then `a` (length, byte, df, block count, one block,
/// four postings), then `b`'s own header and block.
const B_FIRST_POSTING: usize = 16 + (2 + 1 + 8 + 12 + 4 * 10) + (2 + 1 + 8 + 12);

#[test]
fn a_query_over_a_checked_section_reads_only_its_own_terms() {
    let clean = two_term_section();
    let query = [("a".to_string(), 1.0_f32)];
    let expected = SpladeSectionReader::open(&clean)
        .unwrap()
        .score_top_k_with_floor(&query, 0.0, 0.0, 3, |_| true);

    // A posting of `b` breaks its block bound. The check at open walks
    // every posting and refuses it; a query for `a` must not walk `b`'s
    // postings at all, or every query would cost the whole section.
    // Guard the hardcoded offset: it must land on `b`'s first posting,
    // doc 0 with impact 20, or the test below would prove nothing.
    let doc = u32::from_le_bytes(
        clean[B_FIRST_POSTING..B_FIRST_POSTING + 4]
            .try_into()
            .unwrap(),
    );
    let q = u16::from_le_bytes(
        clean[B_FIRST_POSTING + 4..B_FIRST_POSTING + 6]
            .try_into()
            .unwrap(),
    );
    assert_eq!((doc, q), (0, 20));
    let mut broken_b = clean.clone();
    broken_b[B_FIRST_POSTING + 4..B_FIRST_POSTING + 6].copy_from_slice(&0_u16.to_le_bytes());
    assert_eq!(
        SpladeSectionReader::open(&broken_b).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    let scored =
        SpladeSectionReader::score_validated_with_floor(&broken_b, &query, 0.0, 0.0, 3, |_| true)
            .unwrap();
    assert_eq!(scored, expected);
    assert_eq!(scored.0, vec![(3, 13.0), (2, 12.0), (1, 11.0)]);
}

#[test]
fn a_section_whose_headers_no_longer_read_is_an_error_not_an_empty_answer() {
    let mut cut = two_term_section();
    cut.truncate(cut.len() - 1);
    let err = SpladeSectionReader::score_validated_with_floor(
        &cut,
        &[("a".to_string(), 1.0)],
        0.0,
        0.0,
        3,
        |_| true,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

/// A saved `.bm25` with a SPLADE body field: four docs over terms `a`, `b`.
fn saved_splade_store(path: &std::path::Path) {
    saved_splade_store_from(path, 10);
}

/// [`saved_splade_store`] with term `a`'s impacts starting at `a_base`.
fn saved_splade_store_from(path: &std::path::Path, a_base: u16) {
    let scale_bits = 1.0_f32.to_bits();
    let mut store = Bm25Store::new();
    for doc in 0..4_u16 {
        store.add_document(
            u32::from(doc),
            format!("doc {doc}"),
            AnalyzedDoc {
                fields: vec![AnalyzedField {
                    terms: vec![("doc".into(), 1, Vec::new())],
                    length: 1,
                    splade: vec![("a".into(), a_base + doc), ("b".into(), 20 + doc)],
                    splade_scale_bits: scale_bits,
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
    }
    store.save(path).unwrap();
}

fn splade_section_offset(bytes: &[u8]) -> usize {
    let at: Vec<usize> = bytes
        .windows(SPLADE_SECTION_MAGIC.len())
        .enumerate()
        .filter(|(_, w)| *w == SPLADE_SECTION_MAGIC)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(at.len(), 1, "one SPLADE section in the file");
    at[0]
}

#[test]
fn the_field_view_errors_on_a_splade_section_that_no_longer_parses() {
    use std::io::{Seek, SeekFrom, Write};

    let path = scratch_path("splade_field_view_refusal.bm25");
    saved_splade_store(&path);
    let section = splade_section_offset(&std::fs::read(&*path).unwrap());
    let reader = Bm25Reader::open(&path).unwrap();
    let query = [("a".to_string(), 1.0_f32)];
    let (hits, _) = reader
        .field(0)
        .score_splade(&query, 0.0, 3, &|_| true)
        .unwrap();
    assert_eq!(hits, vec![(3, 13.0), (2, 12.0), (1, 11.0)]);

    // The open-time check passed. Zero the section's term count under
    // the live map, so the bytes the field view reads stop parsing: the
    // query must be an error naming the field, not an empty answer.
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(&*path)
        .unwrap();
    file.seek(SeekFrom::Start((section + 12) as u64)).unwrap();
    file.write_all(&0_u32.to_le_bytes()).unwrap();
    file.sync_all().unwrap();
    let err = reader
        .field(0)
        .score_splade(&query, 0.0, 3, &|_| true)
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(
        err.to_string().contains("field \"body\": SPLADE section"),
        "{err}"
    );
}

#[test]
fn a_corrupt_splade_section_fails_the_file_at_open() {
    let path = scratch_path("splade_open_refusal.bm25");
    saved_splade_store(&path);
    let mut bytes = std::fs::read(&*path).unwrap();
    let section = splade_section_offset(&bytes);
    bytes[section + 12..section + 16].copy_from_slice(&0_u32.to_le_bytes());
    std::fs::write(&*path, &bytes).unwrap();
    assert!(Bm25Reader::open(&path).is_err());
}
