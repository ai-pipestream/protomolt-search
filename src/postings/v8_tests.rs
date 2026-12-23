//! v8 integrity envelope: round trips, damage sweeps, and deep verify.

use std::io;

use super::format::{parse_integrity, MAGIC_V6, MAGIC_V7, MAGIC_V8, TRAILER_MAGIC};
use super::store_tests::synthetic_corpus;
use super::*;

/// A small store for the exhaustive v8 damage sweeps: big enough
/// to have every section populated, small enough that flipping
/// every byte stays cheap.
fn v8_store(columns: bool) -> Bm25Store {
    let mut store = if columns {
        Bm25Store::new()
            .with_columns(crate::postings::ColumnKind::Facet, &["court"])
            .with_columns(crate::postings::ColumnKind::Integer, &["cited"])
            .with_columns(crate::postings::ColumnKind::Geo, &["place"])
    } else {
        Bm25Store::new()
    };
    for (id, text, doc, lineage) in synthetic_corpus().into_iter().take(20) {
        store.add_document_with_lineage(id, text, doc, lineage);
        if columns {
            store.set_facet(0, id, if id % 2 == 0 { "ca9" } else { "scotus" });
            store.set_integer(0, id, i64::from(id) * 3);
            store.set_geo(0, id, 40.0 + f64::from(id) * 0.1, -74.0);
        }
    }
    store
}

/// `payload` (a [`Bm25Store::write_v6_to`] image, changed or cut as the
/// test needs) as a v8 file: one integrity entry spans the payload and
/// every checksum is taken from the bytes given. Saving validates the
/// payload first, so only an envelope built by hand carries a doctored
/// one to the open-time validator. The envelope itself refuses a payload
/// under 52 bytes.
pub(super) fn sealed(payload: &[u8]) -> Vec<u8> {
    let base_version: u64 = match &payload[..8] {
        m if m == MAGIC_V6 => 6,
        m if m == MAGIC_V7 => 7,
        other => panic!("not a payload magic: {other:?}"),
    };
    let mut file = payload.to_vec();
    file[..8].copy_from_slice(MAGIC_V8);
    let payload_len = file.len() as u64;
    let name = b"payload";
    let mut table = 1u32.to_le_bytes().to_vec();
    table.extend((name.len() as u16).to_le_bytes());
    table.extend(name);
    table.extend(0u64.to_le_bytes());
    table.extend(payload_len.to_le_bytes());
    table.extend(crate::wal::crc32(&file).to_le_bytes());
    let table_crc = crate::wal::crc32(&table);
    file.extend(table);
    file.extend(table_crc.to_le_bytes());
    file.extend(payload_len.to_le_bytes());
    file.extend(base_version.to_le_bytes());
    file.extend(TRAILER_MAGIC);
    file
}

/// A sealed payload serves like a saved file, and the envelope holds for
/// whatever bytes it is sealed over: a refusal of a doctored payload is
/// then the validator's, never a checksum's.
#[test]
fn sealed_envelope_agrees_with_intact_cut_and_stomped_payloads() {
    let dir = std::env::temp_dir().join(format!("v8-sealed-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("x.bm25");
    for columns in [false, true] {
        let store = v8_store(columns);
        let mut payload = Vec::new();
        store.write_v6_to(&mut payload).unwrap();
        std::fs::write(&path, sealed(&payload)).unwrap();
        let reader = Bm25Reader::open(&path).unwrap();
        assert_eq!(Bm25Index::doc_count(&reader), store.doc_count());
        assert_eq!(
            reader.verify_integrity().unwrap(),
            (1, payload.len() as u64)
        );
        let loaded = Bm25Store::load(&path).unwrap();
        assert_eq!(loaded.doc_count(), store.doc_count());

        let envelope_holds = |payload: &[u8]| {
            let file = sealed(payload);
            let table = parse_integrity(&file).unwrap();
            assert_eq!(table.payload_len, payload.len() as u64);
            assert_eq!(table.base_v7, columns);
            for e in &table.entries {
                let bytes = &file[e.off as usize..(e.off + e.len) as usize];
                assert_eq!(crate::wal::crc32(bytes), e.crc);
            }
        };
        for cut in 52..payload.len() {
            envelope_holds(&payload[..cut]);
        }
        for at in 8..payload.len() {
            let mut stomped = payload.clone();
            stomped[at] ^= 0xff;
            envelope_holds(&stomped);
        }
    }
    std::fs::remove_dir_all(&dir).ok();
}

/// Autocomplete over the dictionary: the heap
/// store's map walk and the reader's binary search return the same
/// `(term, posting df)` table in byte order, the df is the posting
/// list's length, and past the bound both refuse with the count.
#[test]
fn suggest_prefix_reports_posting_df_on_both_stores() {
    let dir = std::env::temp_dir().join(format!("suggest-df-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let docs: [&[&str]; 4] = [
        &["court", "courtesy", "couple"],
        &["court", "courier"],
        &["court", "courtesy", "cove"],
        &["search"],
    ];
    let mut store = Bm25Store::new();
    for (id, terms) in docs.iter().enumerate() {
        let terms: DocTerms = terms
            .iter()
            .map(|t| (t.to_string(), 1, Vec::new()))
            .collect();
        let length = terms.len() as u32;
        store.add_document(id as u32, String::new(), AnalyzedDoc::body(terms, length));
    }
    let path = dir.join("suggest.bm25");
    store.save(&path).unwrap();
    let reader = Bm25Reader::open(&path).unwrap();
    let want = |prefix: &str| -> Vec<(String, u32)> {
        let mut df: std::collections::BTreeMap<String, u32> = Default::default();
        for terms in docs {
            for t in terms.iter().filter(|t| t.starts_with(prefix)) {
                *df.entry(t.to_string()).or_insert(0) += 1;
            }
        }
        df.into_iter().collect()
    };
    for prefix in ["cou", "cour", "court", "c", "s", "z"] {
        let expected = want(prefix);
        let bound = expected.len().max(1);
        assert_eq!(
            store.suggest_prefix(prefix, bound),
            Ok(expected.clone()),
            "{prefix}"
        );
        assert_eq!(
            reader.suggest_prefix(prefix, bound),
            Ok(expected.clone()),
            "{prefix}"
        );
        for (term, df) in &expected {
            assert_eq!(reader.df(term), *df, "{term}: df is the posting df");
        }
        if !expected.is_empty() {
            assert_eq!(store.suggest_prefix(prefix, bound - 1), Err(expected.len()));
            assert_eq!(
                reader.suggest_prefix(prefix, bound - 1),
                Err(expected.len())
            );
        }
    }
    assert_eq!(
        reader.suggest_prefix("cou", 10),
        Ok(vec![
            ("couple".to_string(), 1),
            ("courier".to_string(), 1),
            ("court".to_string(), 3),
            ("courtesy".to_string(), 2),
        ])
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn v8_roundtrip_serves_and_deep_verifies() {
    for columns in [false, true] {
        let dir = std::env::temp_dir().join(format!("v8-rt-{columns}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("x.bm25");
        let store = v8_store(columns);
        store.save(&path).unwrap();
        assert_eq!(&std::fs::read(&path).unwrap()[..8], MAGIC_V8);

        let reader = Bm25Reader::open(&path).unwrap();
        assert_eq!(Bm25Index::doc_count(&reader), store.doc_count());
        let (sections, bytes) = reader.verify_integrity().unwrap();
        let table = &reader.integrity;
        assert_eq!(sections, table.entries.len());
        assert_eq!(
            bytes, table.payload_len,
            "entries must cover the whole payload"
        );
        assert_eq!(table.base_v7, columns);
        // The store loader takes the same file back.
        Bm25Store::load(&path).unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }
}

#[test]
fn v8_bit_flip_anywhere_is_caught_by_open_or_deep_verify() {
    let dir = std::env::temp_dir().join(format!("v8-flip-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("x.bm25");
    v8_store(true).save(&path).unwrap();
    let intact = std::fs::read(&path).unwrap();

    let victim = dir.join("flipped.bm25");
    for i in 0..intact.len() {
        let mut bytes = intact.clone();
        bytes[i] ^= 0x01;
        std::fs::write(&victim, &bytes).unwrap();
        match Bm25Reader::open(&victim) {
            Err(_) => {}
            Ok(reader) => {
                let err = reader.verify_integrity().expect_err(&format!(
                    "flip at byte {i}: open accepted it and deep verify found nothing"
                ));
                assert!(
                    err.to_string().contains("CRC mismatch"),
                    "flip at byte {i}: unexpected deep-verify error: {err}"
                );
            }
        }
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn v8_truncation_anywhere_refuses_open() {
    let dir = std::env::temp_dir().join(format!("v8-cut-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("x.bm25");
    v8_store(false).save(&path).unwrap();
    let intact = std::fs::read(&path).unwrap();

    let victim = dir.join("cut.bm25");
    for len in 0..intact.len() {
        std::fs::write(&victim, &intact[..len]).unwrap();
        assert!(
            Bm25Reader::open(&victim).is_err(),
            "a v8 file cut to {len} of {} bytes must refuse to open, \
             never demote to an integrity-less file",
            intact.len()
        );
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn v8_deep_verify_names_the_rotted_section() {
    let dir = std::env::temp_dir().join(format!("v8-name-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("x.bm25");
    v8_store(false).save(&path).unwrap();

    let reader = Bm25Reader::open(&path).unwrap();
    let e = reader
        .integrity
        .entries
        .iter()
        .find(|e| e.name == "field:body:postings")
        .expect("body postings section exists")
        .clone();
    drop(reader);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[(e.off + e.len / 2) as usize] ^= 0x01;
    std::fs::write(&path, &bytes).unwrap();

    // Postings are not eagerly verified, so open succeeds; the
    // deep verify must fail NAMING the section.
    let reader = Bm25Reader::open(&path).unwrap();
    let err = reader.verify_integrity().unwrap_err();
    assert!(
        err.to_string().contains("field:body:postings"),
        "error must name the rotted section: {err}"
    );
    std::fs::remove_dir_all(&dir).ok();
}

/// A payload without the envelope is not a `.bm25` file: the reader and
/// the loader refuse both payload shapes by their magic and say to
/// rebuild, and the same bytes sealed in the envelope open.
#[test]
fn bare_payloads_are_refused_by_the_reader_and_the_loader() {
    let dir = std::env::temp_dir().join(format!("v8-bare-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("x.bm25");
    let mut opened = Vec::new();
    for (columns, magic) in [(false, MAGIC_V6), (true, MAGIC_V7)] {
        let shape = String::from_utf8_lossy(magic);
        let mut payload = Vec::new();
        v8_store(columns).write_v6_to(&mut payload).unwrap();
        assert_eq!(&payload[..8], magic);
        std::fs::write(&path, &payload).unwrap();
        let refusals = [
            ("reader", Bm25Reader::open(&path).err()),
            ("loader", Bm25Store::load(&path).err()),
        ];
        for (who, refusal) in refusals {
            let Some(err) = refusal else {
                opened.push(format!("the {who} opened a bare {shape} payload"));
                continue;
            };
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{who}: {err}");
            let text = err.to_string();
            assert!(text.contains(&*shape), "{who} names what it found: {text}");
            assert!(text.contains("rebuild"), "{who} says to rebuild: {text}");
        }
        std::fs::write(&path, sealed(&payload)).unwrap();
        Bm25Reader::open(&path).unwrap();
        Bm25Store::load(&path).unwrap();
    }
    std::fs::remove_dir_all(&dir).ok();
    assert!(opened.is_empty(), "{opened:#?}");
}
