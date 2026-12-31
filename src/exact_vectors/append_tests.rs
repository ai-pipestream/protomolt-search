use super::*;

/// A store that goes back holds what it held, on the heap, in its file, and behind a
/// sealed part, and goes on from there.
#[test]
fn a_store_that_goes_back_holds_what_it_held() {
    let dir = std::env::temp_dir().join(format!("pm-exact-back-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut whole = ExactVectorStore::empty(Some(2));
    whole.append(&[1.0, 2.0, 3.0, 4.0], 2).unwrap();
    let sealed = whole.write(&dir.join("sealed.f32")).unwrap();
    let spilled = ExactVectorStore::spilling(&dir.join("spilled.f32"), None).unwrap();
    for (name, mut store) in [
        ("heap", ExactVectorStore::empty(Some(2))),
        ("file", spilled),
        ("sealed", sealed),
    ] {
        let base = store.len();
        store.append(&[5.0, 6.0], 2).unwrap();
        let end = store.end();
        store.append(&[7.0, 8.0, 9.0, 10.0], 2).unwrap();
        store.go_back(end);
        assert_eq!(store.len(), base + 1, "{name}");
        store.append(&[11.0, 12.0], 2).unwrap();
        let path = dir.join(format!("{name}-saved.f32"));
        let saved = store.write(&path).unwrap();
        assert_eq!(saved.len(), base + 2, "{name}");
        let bytes = std::fs::read(&path).unwrap();
        let values: Vec<f32> = bytes[bytes.len() - 16..]
            .as_chunks::<4>()
            .0
            .iter()
            .map(|it| f32::from_le_bytes(*it))
            .collect();
        assert_eq!(values, [5.0, 6.0, 11.0, 12.0], "{name}");
        ExactVectorStore::open(&path).unwrap();
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
