use std::io;

use super::format::{integrity_eager, parse_integrity};
use super::format_tests::test_dir;
use super::v8_tests::sealed;
use super::*;

/// Build a store that exercises every validated structure: one term with
/// `> 4096` postings (2 level-1 groups), secondary terms, gap slots, lineages,
/// and occurrence offsets.
fn malformed_corpus_store() -> Bm25Store {
    let mut store = Bm25Store::new();
    for i in 0..4300u32 {
        let id = i * 2;
        let lineage = (i % 3 == 0).then_some(DocLineage {
            parent_id: u64::from(i),
            group_id: u64::from(i) * 7,
            span_start: i,
            span_end: i + 10,
        });
        let mut terms: DocTerms = vec![
            ("hot".to_string(), 1 + i % 3, vec![(i, i + 2)]),
            (format!("t{}", i % 7), 1, vec![(0, 1)]),
        ];
        if i % 11 == 0 {
            terms.push(("cold".to_string(), 2, vec![(3, 9)]));
        }
        let length = terms.iter().map(|t| t.1).sum();
        store.add_document_with_lineage(
            id,
            format!("d{i}"),
            AnalyzedDoc::body(terms, length),
            lineage,
        );
    }
    store
}

/// Small store (~few KB on disk) for the every-byte truncation sweep:
/// gaps, lineages, one multi-block term, and offsets.
fn small_corpus_store() -> Bm25Store {
    let mut store = Bm25Store::new();
    for i in 0..140u32 {
        let id = i * 2;
        let lineage = (i % 3 == 0).then_some(DocLineage {
            parent_id: u64::from(i),
            group_id: u64::from(i) * 7,
            span_start: i,
            span_end: i + 10,
        });
        let terms: DocTerms = vec![
            ("hot".to_string(), 1 + i % 3, vec![(i, i + 2)]),
            (format!("t{}", i % 3), 1, vec![(0, 1)]),
        ];
        let length = terms.iter().map(|t| t.1).sum();
        store.add_document_with_lineage(
            id,
            format!("d{i}"),
            AnalyzedDoc::body(terms, length),
            lineage,
        );
    }
    store
}

fn payload_of(store: &Bm25Store) -> Vec<u8> {
    let mut payload = Vec::new();
    store.write_v6_to(&mut payload).unwrap();
    payload
}

/// Every image must be refused by the reader and by the loader, never
/// opened and never a panic.
fn assert_every_cut_refuses(tag: &str, cuts: impl Iterator<Item = (usize, Vec<u8>)>) {
    let dir = test_dir(&format!("truncate-{tag}"));
    let trunc = dir.join("trunc.bm25");
    for (len, bytes) in cuts {
        std::fs::write(&trunc, bytes).unwrap();
        assert!(
            Bm25Reader::open(&trunc).is_err(),
            "{tag}: truncation to {len} bytes opened successfully"
        );
        assert!(
            Bm25Store::load(&trunc).is_err(),
            "{tag}: truncation to {len} bytes loaded successfully"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A saved file cut at EVERY byte length must error, never panic.
#[test]
fn truncated_file_errors_never_panics() {
    let dir = test_dir("truncate-saved");
    let saved = dir.join("small.bm25");
    small_corpus_store().save(&saved).unwrap();
    Bm25Reader::open(&saved).unwrap();
    let file = std::fs::read(&saved).unwrap();
    assert_every_cut_refuses(
        "file",
        (0..file.len()).map(|len| (len, file[..len].to_vec())),
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A payload cut at every byte length past its magic, under an envelope
/// sealed to match, must error, never panic. No checksum sees the cut:
/// from 52 bytes up only the structural validator can refuse it, and a
/// shorter payload is refused by the envelope's own floor.
#[test]
fn truncated_payload_under_a_matching_envelope_errors_never_panics() {
    let dir = test_dir("truncate-sealed");
    let payload = payload_of(&small_corpus_store());
    let whole = dir.join("small.bm25");
    std::fs::write(&whole, sealed(&payload)).unwrap();
    Bm25Reader::open(&whole).unwrap();
    Bm25Store::load(&whole).unwrap();
    assert_every_cut_refuses(
        "payload",
        (8..payload.len()).map(|len| (len, sealed(&payload[..len]))),
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// After a test changed payload byte `at` of the saved image `file`:
/// retake the checksum of the section holding that byte, and the
/// table's own, when the open verifies that section. The envelope then
/// agrees with the payload wherever the open looks, and an open that
/// refuses the file refuses its structure.
fn restamp(file: &mut [u8], at: usize) {
    let table = parse_integrity(file).unwrap();
    let table_off = table.payload_len as usize;
    let mut cursor = table_off + 4;
    for e in &table.entries {
        let crc_at = cursor + 2 + e.name.len() + 16;
        cursor = crc_at + 4;
        let section = e.off as usize..(e.off + e.len) as usize;
        if section.contains(&at) && integrity_eager(&e.name) {
            let crc = crate::wal::crc32(&file[section]);
            file[crc_at..cursor].copy_from_slice(&crc.to_le_bytes());
        }
    }
    let table_crc = crate::wal::crc32(&file[table_off..cursor]);
    file[cursor..cursor + 4].copy_from_slice(&table_crc.to_le_bytes());
}

/// The saved image of the corruption corpus and its payload's length.
fn saved_corpus(dir: &std::path::Path) -> (Vec<u8>, usize) {
    let saved = dir.join("corpus.bm25");
    malformed_corpus_store().save(&saved).unwrap();
    let reader = Bm25Reader::open(&saved).unwrap();
    let payload_len = reader.integrity.payload_len as usize;
    (std::fs::read(&saved).unwrap(), payload_len)
}

/// 2000 seeded single-byte flips of `file` inside `flippable`, each
/// passed through `seal` and opened: an open must error or serve, never
/// panic, and at least one flip must be refused.
fn assert_flips_error_or_serve(
    dir: &std::path::Path,
    file: &[u8],
    flippable: std::ops::Range<usize>,
    seal: fn(&mut [u8], usize),
) {
    let mut s = 0xC0FFEEu64;
    let mut next = move || {
        s = s
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (s >> 33) as usize
    };
    let flipped = dir.join("flipped.bm25");
    let mut errors = 0usize;
    for _ in 0..2000 {
        let pos = flippable.start + next() % flippable.len();
        let mut bad = file.to_vec();
        bad[pos] ^= 1 + (next() % 255) as u8;
        seal(&mut bad, pos);
        std::fs::write(&flipped, &bad).unwrap();
        match Bm25Reader::open(&flipped) {
            Ok(reader) => {
                let _ = reader.df("hot");
                reader.for_each_doc_tf("hot", &mut |_, _| {});
                let _ = reader.posting_offsets("hot", 0);
            }
            Err(_) => errors += 1,
        }
    }
    assert!(errors > 0, "no flip was ever rejected");
}

/// Random single-byte damage anywhere in a saved file must error or
/// serve, never panic.
#[test]
fn corrupted_file_errors_never_panics() {
    let dir = test_dir("malformed-saved");
    let (file, _) = saved_corpus(&dir);
    assert_flips_error_or_serve(&dir, &file, 0..file.len(), |_, _| {});
    let _ = std::fs::remove_dir_all(&dir);
}

/// The same damage in the payload, under an envelope restamped to match,
/// must error or serve, never panic: no checksum stands in front of it,
/// so every flip is the structural validator's to judge.
#[test]
fn corrupted_payload_under_a_matching_envelope_errors_never_panics() {
    let dir = test_dir("malformed-sealed");
    let (file, payload_len) = saved_corpus(&dir);

    // A flipped parent id is still a well-formed lineage: the checksum
    // refuses it until the envelope is restamped, and only then.
    let reader = Bm25Reader::open(&dir.join("corpus.bm25")).unwrap();
    let table = &reader.integrity;
    let lineages = table.entries.iter().find(|e| e.name == "lineages");
    let parent_id_at = lineages.expect("a lineages section").off as usize + 1;
    drop(reader);
    let path = dir.join("lineage.bm25");
    let mut bad = file.clone();
    bad[parent_id_at] ^= 0x40;
    std::fs::write(&path, &bad).unwrap();
    let error = Bm25Reader::open(&path).err().expect("refused").to_string();
    assert!(error.contains("lineages CRC mismatch"), "{error}");
    restamp(&mut bad, parent_id_at);
    std::fs::write(&path, &bad).unwrap();
    let reader = Bm25Reader::open(&path).unwrap();
    assert_eq!(reader.lineage(0).unwrap().parent_id, 0x40);
    drop(reader);

    assert_flips_error_or_serve(&dir, &file, 8..payload_len, restamp);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn legacy_magics_and_kind15_derived_fail_closed() {
    let dir = test_dir("legacy_refusal");
    let bad_path = dir.join("bad.bm25");
    for magic in [
        &b"TVBM2501"[..],
        &b"TVBM2502"[..],
        &b"TVBM2503"[..],
        &b"TVBM2504"[..],
        &b"TVBM2505"[..],
        &b"TVBM2500"[..],
        &b"TVBM2599"[..],
        &b"TVBM25"[..],
    ] {
        let mut buf = magic.to_vec();
        buf.resize(128, 0);
        std::fs::write(&bad_path, &buf).unwrap();
        assert_eq!(
            Bm25Reader::open(&bad_path).err().unwrap().kind(),
            io::ErrorKind::InvalidData,
        );
        assert_eq!(
            Bm25Store::load(&bad_path).err().unwrap().kind(),
            io::ErrorKind::InvalidData,
        );
    }

    let mut store = small_corpus_store();
    let decl = crate::derived::Declaration::compile(&crate::pb::DerivedColumns {
        columns: vec![crate::pb::DerivedColumn {
            name: "year".into(),
            expression: "calendar.year(decided)".into(),
            kind: crate::pb::MaterializeKind::I64 as i32,
            disclosure: crate::pb::DerivedDisclosure::Inputs as i32,
        }],
    })
    .unwrap();
    store.set_derived(Some(StoredDerived::of(&decl)));
    let mut raw = payload_of(&store);
    std::fs::write(&bad_path, sealed(&raw)).unwrap();
    Bm25Reader::open(&bad_path).unwrap();
    Bm25Store::load(&bad_path).unwrap();
    let needle = b"derived-columns";
    let pos = raw.windows(needle.len()).position(|w| w == needle).unwrap();
    assert_eq!(raw[pos + needle.len()], 17);
    raw[pos + needle.len()] = 15;
    std::fs::write(&bad_path, sealed(&raw)).unwrap();
    assert_eq!(
        Bm25Reader::open(&bad_path).err().unwrap().kind(),
        io::ErrorKind::InvalidData,
    );
    assert_eq!(
        Bm25Store::load(&bad_path).err().unwrap().kind(),
        io::ErrorKind::InvalidData,
    );
    let _ = std::fs::remove_dir_all(&dir);
}
