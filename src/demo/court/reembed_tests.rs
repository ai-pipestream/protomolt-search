//! Re-embedding chunks from their own text, and the model record.

use super::*;

fn chunk(id: u64, text: &str) -> Chunk {
    Chunk {
        chunk_id: id,
        opinion_id: 70 + id,
        cluster_id: 9,
        span_start: 10,
        span_end: 10 + text.len() as u32,
        ordinal: id as u32,
        src_line: 0,
        text: text.to_string(),
    }
}

/// A model whose vector is the text's length and its count of `a`, and
/// which has none for an empty text or for "none".
fn fake(text: &str) -> Option<Vec<f32>> {
    match text {
        "" | "none" => None,
        "zero" => Some(vec![0.0, 0.0]),
        "nan" => Some(vec![f32::NAN, 1.0]),
        _ => Some(vec![text.len() as f32, text.matches('a').count() as f32]),
    }
}

#[test]
fn each_chunk_is_embedded_from_its_whole_text_in_order() {
    let chunks: Vec<Chunk> = ["a", "banana", "cab", "aaaa", "x"]
        .iter()
        .enumerate()
        .map(|(i, text)| chunk(i as u64, text))
        .collect();
    for threads in [1, 2, 3, 8] {
        let vectors = embed_batch(&fake, "m", 2, &chunks, threads).unwrap();
        let want: Vec<Vec<f32>> = chunks.iter().map(|c| fake(&c.text).unwrap()).collect();
        assert_eq!(vectors, want, "{threads} threads");
    }
    assert!(embed_batch(&fake, "m", 2, &[], 4).unwrap().is_empty());
}

#[test]
fn a_chunk_without_a_vector_fails_by_name_and_model() {
    let error = embed_chunk(&fake, "model2vec/x", 2, &chunk(3, "none")).unwrap_err();
    for part in [
        "chunk 3",
        "opinion 73",
        "ordinal 3",
        "bytes 10..14",
        "model2vec/x",
        "no vector",
    ] {
        assert!(error.contains(part), "{part} missing from {error}");
    }
}

#[test]
fn an_unusable_vector_fails_and_nothing_is_made_up() {
    for (text, why) in [("zero", "zero"), ("nan", "NaN")] {
        let error = embed_chunk(&fake, "m", 2, &chunk(1, text)).unwrap_err();
        assert!(error.contains(why) && error.contains("chunk 1"), "{error}");
    }
    let error = embed_chunk(&fake, "m", 3, &chunk(1, "abc")).unwrap_err();
    assert!(error.contains("not 3"), "{error}");
}

#[test]
fn a_batch_reports_its_first_failing_chunk() {
    let chunks = vec![
        chunk(0, "ok"),
        chunk(1, "fine"),
        chunk(2, "none"),
        chunk(3, "zero"),
    ];
    for threads in [1, 2, 4] {
        let error = embed_batch(&fake, "m", 2, &chunks, threads).unwrap_err();
        assert!(error.contains("chunk 2"), "{threads} threads: {error}");
    }
    assert!(embed_batch(&fake, "m", 2, &chunks, 0).is_err());
}

#[test]
fn every_unusable_chunk_is_listed_in_order() {
    let chunks = vec![
        chunk(0, "ok"),
        chunk(1, "none"),
        chunk(2, "fine"),
        chunk(3, "zero"),
        chunk(4, ""),
        chunk(5, "nan"),
    ];
    for threads in [1, 2, 4, 16] {
        let listed = unusable_chunks(&fake, "m", 2, &chunks, threads).unwrap();
        let ids: Vec<bool> = [1, 3, 4, 5]
            .iter()
            .zip(&listed)
            .map(|(id, error)| error.contains(&format!("chunk {id} ")))
            .collect();
        assert_eq!(
            (listed.len(), ids),
            (4, vec![true; 4]),
            "{threads} threads: {listed:?}"
        );
    }
    let clean = [chunk(0, "ok"), chunk(1, "fine")];
    assert!(unusable_chunks(&fake, "m", 2, &clean, 3)
        .unwrap()
        .is_empty());
    assert!(unusable_chunks(&fake, "m", 2, &clean, 0).is_err());
}

fn record() -> Provenance {
    Provenance {
        model: "model2vec/all-MiniLM-L6-v2@1110a243-pca256".to_string(),
        dims: 256,
        records: 86_633_399,
        safetensors_sha256: "96348cce79960977830cc8717cc0b56ac9417bced1889241914f0c15c5b87bc6"
            .to_string(),
        tokenizer_sha256: "af73a080c821a3281ad2a08fb4da59f955620cf6ab5d16a1d2ea58757cb264dd"
            .to_string(),
        skipped: None,
    }
}

#[test]
fn the_model_record_round_trips_through_its_file() {
    let dir = std::env::temp_dir().join(format!("court-reembed-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let embeddings = dir.join("embeddings.bin");
    assert_eq!(Provenance::read(&embeddings).unwrap(), None);
    record().write(&embeddings).unwrap();
    assert_eq!(
        Provenance::path_for(&embeddings),
        dir.join("embeddings.bin.model")
    );
    assert_eq!(Provenance::read(&embeddings).unwrap(), Some(record()));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_malformed_model_record_is_refused_by_name() {
    let good = record().to_text();
    let cases = [
        (good.replace("model ", "modle "), "unknown key"),
        (good.replace("dims 256\n", ""), "dims is missing"),
        (format!("{good}dims 256\n"), "more than once"),
        (good.replace("dims 256", "dims many"), "dims"),
        (
            good.replace("records 86633399", "records"),
            "not `key value`",
        ),
        (good.replace("96348cce", "96348CCE"), "safetensors_sha256"),
        (good.replace("af73a080", "af73"), "tokenizer_sha256"),
    ];
    for (text, want) in cases {
        let error = Provenance::parse(&text).unwrap_err();
        assert!(error.contains(want), "{want:?} not in {error:?}");
    }
    assert_eq!(Provenance::parse(&good).unwrap(), record());
}
