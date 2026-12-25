//! F16 tables: exact widening, the same vectors as F32, and refusals.

use super::*;

#[test]
fn f16_widens_exactly() {
    let cases: [(u16, f32); 9] = [
        (0x3c00, 1.0),
        (0xc000, -2.0),
        (0x3555, 0.333_251_95),
        (0x7bff, 65504.0),
        (0x0001, 5.960_464_5e-8),
        (0x03ff, 6.097_555e-5),
        (0x0400, 6.103_515_6e-5),
        (0x7c00, f32::INFINITY),
        (0xfc00, f32::NEG_INFINITY),
    ];
    for (bits, want) in cases {
        assert_eq!(element::f16_to_f32(bits), want, "{bits:#06x}");
    }
    assert_eq!(element::f16_to_f32(0x8000).to_bits(), (-0.0f32).to_bits());
    assert!(element::f16_to_f32(0x7e00).is_nan());
    assert!(element::f16_to_f32(0xfc01).is_nan());
}

/// Every finite F16 value narrows back to its own bits, so no two inputs
/// share an output and none is rounded on the way in.
#[test]
fn every_finite_f16_round_trips() {
    for bits in 0..=u16::MAX {
        let wide = element::f16_to_f32(bits);
        if !wide.is_finite() {
            assert_eq!(bits & 0x7c00, 0x7c00, "{bits:#06x}");
            continue;
        }
        assert_eq!(f16_bits(wide), bits, "{bits:#06x} -> {wide}");
        let summed = element::finite_f16_to_f64(bits);
        assert_eq!(summed.to_bits(), f64::from(wide).to_bits(), "{bits:#06x}");
    }
}

const TEXTS: [&str; 5] = ["left", "right", "LEFT zzz right", "left left right", "zzz"];

/// The same table stored as F16 and as F32 gives bit-identical vectors and
/// the same weights for every text.
#[test]
fn f16_and_f32_tables_embed_alike() {
    let rows: [&[f32]; 3] = [&[9.0, 9.0], &[3.0, -0.5], &[0.25, 4.0]];
    let weights = [1.0, 2.0, 0.5];
    let unk = serde_json::json!([{"id": 0, "content": "[UNK]", "special": true}]);
    let f32_dir = write_model_as(
        "same32",
        &basic_vocab(),
        unk.clone(),
        &rows,
        Some(&weights),
        Stored::F32,
    );
    let f16_dir = write_model_as(
        "same16",
        &basic_vocab(),
        unk,
        &rows,
        Some(&weights),
        Stored::F16,
    );
    let wide = StaticEmbedder::load(&f32_dir).unwrap();
    let half = StaticEmbedder::load(&f16_dir).unwrap();
    assert_eq!((half.rows(), half.dim()), (3, 2));
    assert_eq!(half.weights, wide.weights);
    for text in TEXTS {
        assert_eq!(half.embed(text), wide.embed(text), "{text}");
    }
    assert!(half.embed("left right").is_some());
    std::fs::remove_dir_all(&f32_dir).ok();
    std::fs::remove_dir_all(&f16_dir).ok();
}

#[test]
fn f16_table_with_a_nan_or_infinity_is_refused() {
    for (name, bad) in [("nan16", f32::NAN), ("inf16", f32::INFINITY)] {
        let rows: [&[f32]; 3] = [&[bad, 0.0], &[3.0, 0.0], &[0.0, 4.0]];
        let dir = write_model_as(
            name,
            &basic_vocab(),
            serde_json::json!([]),
            &rows,
            None,
            Stored::F16,
        );
        let error = StaticEmbedder::load(&dir)
            .err()
            .expect("a non-finite F16 value loads");
        assert!(error.to_string().contains("non-finite"), "{error}");
        std::fs::remove_dir_all(&dir).ok();
    }
}

#[test]
fn another_dtype_is_refused_by_name() {
    let dir = write_model(
        "bf16",
        &basic_vocab(),
        serde_json::json!([]),
        &[&[1.0], &[2.0], &[3.0]],
        None,
    );
    let header = br#"{"embeddings":{"dtype":"BF16","shape":[3,1],"data_offsets":[0,6]}}"#;
    let mut st = (header.len() as u64).to_le_bytes().to_vec();
    st.extend_from_slice(header);
    st.extend_from_slice(&[0u8; 6]);
    std::fs::write(dir.join("model.safetensors"), st).unwrap();
    let error = StaticEmbedder::load(&dir)
        .err()
        .expect("a BF16 table loads");
    assert!(error.to_string().contains("BF16"), "{error}");
    std::fs::remove_dir_all(&dir).ok();
}
