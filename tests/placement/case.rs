//! A law.v1.Case message: id, title (the body), embedding, year, court.

use super::*;

pub fn scalar(name: &str, number: i32, typ: Type, label: Label) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.to_string()),
        number: Some(number),
        label: Some(label as i32),
        r#type: Some(typ as i32),
        ..Default::default()
    }
}

pub fn case_set() -> Vec<u8> {
    let case = DescriptorProto {
        name: Some("Case".to_string()),
        field: vec![
            scalar("id", 1, Type::String, Label::Optional),
            scalar("title", 2, Type::String, Label::Optional),
            scalar("embedding", 3, Type::Float, Label::Repeated),
            scalar("year", 4, Type::Int64, Label::Optional),
            scalar("court_code", 5, Type::String, Label::Optional),
        ],
        ..Default::default()
    };
    FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("case.proto".to_string()),
            package: Some("law.v1".to_string()),
            message_type: vec![case],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

pub fn vint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
}

pub fn w_str(out: &mut Vec<u8>, field: u64, value: &str) {
    vint(out, field << 3 | 2);
    vint(out, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

pub fn w_varint(out: &mut Vec<u8>, field: u64, value: u64) {
    vint(out, field << 3);
    vint(out, value);
}

pub fn w_packed_floats(out: &mut Vec<u8>, field: u64, values: &[f32]) {
    vint(out, field << 3 | 2);
    vint(out, (values.len() * 4) as u64);
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
}

/// The corpus: `(year, court, expected leaf)` per document. Document 4
/// has no year, so it is UNKNOWN on both year predicates and takes the
/// root default; document 5 has no court and takes the recent default.
pub fn corpus() -> Vec<(Option<i64>, Option<&'static str>, &'static str)> {
    vec![
        (Some(1990), Some("ca9"), "old"),
        (Some(2021), Some("scotus"), "recent.scotus"),
        (Some(2022), Some("ca9"), "recent.rest"),
        (Some(2010), Some("scotus"), "other"),
        (None, Some("scotus"), "other"),
        (Some(2023), None, "recent.rest"),
        (Some(1995), Some("scotus"), "old"),
        (Some(2020), Some("scotus"), "recent.scotus"),
    ]
}

pub fn vectors() -> Vec<f32> {
    unit_vectors(corpus().len(), DIM, 0x9A7E_0042)
}

pub fn encode(i: usize) -> Vec<u8> {
    let (year, court, _) = corpus()[i];
    let mut out = Vec::new();
    w_str(&mut out, 1, &format!("case-{i}"));
    w_str(&mut out, 2, &format!("opinion {i} about search"));
    let all = vectors();
    w_packed_floats(&mut out, 3, &all[i * DIM..(i + 1) * DIM]);
    if let Some(year) = year {
        w_varint(&mut out, 4, year as u64);
    }
    if let Some(court) = court {
        w_str(&mut out, 5, court);
    }
    out
}

pub fn bind() -> MappedBind {
    let plan = derive_plan(&case_set(), "law.v1.Case").expect("the Case plan derives");
    MappedBind {
        vector_embedding: Some(pipestream_search::pb::VectorEmbedding::dot_product(
            "test-model",
            DIM as u32,
        )),
        collection: String::new(),
        descriptor_set: case_set(),
        message_type: "law.v1.Case".into(),
        field_analysis: plan.text_analysis(&body_spec()),
        expected_fingerprint: plan.fingerprint,
        body_path: "title".into(),
        materialize: None,
        index_definition: None,
    }
}
