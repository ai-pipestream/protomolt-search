use pipestream_search::mapping::{derive_plan, Extractor, MappingError};
use prost::Message;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    OneofDescriptorProto,
};
#[derive(Clone, PartialEq, prost::Message)]
struct OracleDoc {
    #[prost(oneof = "Choice", tags = "4, 5")]
    choice: Option<Choice>,
    #[prost(string, optional, tag = "6")]
    note: Option<String>,
}
#[derive(Clone, PartialEq, prost::Oneof)]
enum Choice {
    #[prost(int64, tag = "4")]
    A(i64),
    #[prost(int64, tag = "5")]
    B(i64),
}
fn field(name: &str, number: i32, ty: Type) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.into()),
        number: Some(number),
        r#type: Some(ty as i32),
        label: Some(Label::Optional as i32),
        ..Default::default()
    }
}
fn schema() -> FileDescriptorSet {
    let mut vector = field("embedding", 3, Type::Float);
    vector.label = Some(Label::Repeated as i32);
    let mut a = field("a", 4, Type::Int64);
    a.oneof_index = Some(0);
    let mut b = field("b", 5, Type::Int64);
    b.oneof_index = Some(0);
    let mut note = field("note", 6, Type::String);
    note.proto3_optional = Some(true);
    note.oneof_index = Some(1);
    FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("audit.proto".into()),
            package: Some("audit".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some("Doc".into()),
                field: vec![
                    field("id", 1, Type::Int64),
                    field("body", 2, Type::String),
                    vector,
                    a,
                    b,
                    note,
                ],
                oneof_decl: vec![
                    OneofDescriptorProto {
                        name: Some("choice".into()),
                        ..Default::default()
                    },
                    OneofDescriptorProto {
                        name: Some("_note".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}
fn base_wire() -> Vec<u8> {
    let mut wire = vec![8, 1, 18, 1, b'x', 26, 4];
    wire.extend_from_slice(&1.0f32.to_le_bytes());
    wire
}

const SEMANTICS_DESCRIPTOR: &[u8] = include_bytes!("fixtures/protobuf-semantics/descriptor.bin");

fn semantics_wire(suffix: &[u8]) -> Vec<u8> {
    let mut bytes = base_wire();
    bytes.extend([122, 0]); // Explicitly present required bytes, not indexed.
    bytes.extend(suffix);
    bytes
}

#[test]
fn closed_enum_oneof_does_not_replace_a_known_member() {
    let extractor = Extractor::new(SEMANTICS_DESCRIPTOR, "semantics.Doc", "body").unwrap();
    let rows = extractor
        .extract(&semantics_wire(&[40, 7, 32, 99, 56, 1, 56, 99]))
        .unwrap();
    assert!(rows[0]
        .request
        .integers
        .iter()
        .any(|v| v.field == "other" && v.value == 7));
    assert!(!rows[0].request.facets.iter().any(|v| v.field == "state"));
    assert!(rows[0]
        .request
        .facets
        .iter()
        .any(|v| v.field == "status" && v.value == "READY"));
}

#[test]
fn wrong_wire_oneof_fields_do_not_replace_the_selected_member() {
    let extractor = Extractor::new(SEMANTICS_DESCRIPTOR, "semantics.Doc", "body").unwrap();
    for wrong_wire in [
        vec![41, 0, 0, 0, 0, 0, 0, 0, 0],
        vec![42, 1, 0],
        vec![43, 8, 1, 44],
        vec![45, 0, 0, 0, 0],
    ] {
        let mut suffix = vec![32, 1];
        suffix.extend(wrong_wire);
        let rows = extractor.extract(&semantics_wire(&suffix)).unwrap();
        assert!(rows[0]
            .request
            .facets
            .iter()
            .any(|value| value.field == "state" && value.value == "READY"));
        assert!(!rows[0]
            .request
            .integers
            .iter()
            .any(|value| value.field == "other"));
    }
}

#[test]
fn wrong_wire_required_field_does_not_satisfy_presence() {
    let extractor = Extractor::new(SEMANTICS_DESCRIPTOR, "semantics.Doc", "body").unwrap();
    for wrong_wire in [
        vec![120, 1],
        vec![121, 0, 0, 0, 0, 0, 0, 0, 0],
        vec![123, 8, 1, 124],
        vec![125, 0, 0, 0, 0],
    ] {
        let mut wire = base_wire();
        wire.extend(wrong_wire);
        let error = extractor
            .extract(&wire)
            .err()
            .expect("wrong wire type cannot satisfy the required field");
        assert!(matches!(error, MappingError::InvalidArgument(_)));
        assert!(
            error
                .message()
                .contains("required protobuf field is absent"),
            "{error}"
        );
        assert!(error.message().contains("required_token"), "{error}");
    }
}

#[test]
fn open_enum_unknown_values_project_as_decimal_facets() {
    let extractor = Extractor::new(SEMANTICS_DESCRIPTOR, "semantics.Doc", "body").unwrap();
    let rows = extractor.extract(&semantics_wire(&[112, 99])).unwrap();
    assert!(rows[0]
        .request
        .facets
        .iter()
        .any(|v| v.field == "open_state" && v.value == "99"));
    let rows = extractor.extract(&semantics_wire(&[112, 1])).unwrap();
    assert!(rows[0]
        .request
        .facets
        .iter()
        .any(|v| v.field == "open_state" && v.value == "OPEN_READY"));
}

#[test]
fn required_fields_are_validated_even_when_not_indexed() {
    let extractor = Extractor::new(SEMANTICS_DESCRIPTOR, "semantics.Doc", "body").unwrap();
    for (wire, path) in [
        (base_wire(), "required_token"),
        (semantics_wire(&[82, 2, 8, 3]), "details[0].right"),
        (
            semantics_wire(&[162, 6, 2, 8, 3]),
            "[semantics.extra].right",
        ),
    ] {
        let error = extractor
            .extract(&wire)
            .err()
            .expect("missing required field");
        assert!(matches!(error, MappingError::InvalidArgument(_)));
        assert!(error.message().contains(path), "{error}");
    }
}

#[test]
fn groups_project_after_merging_and_validate_required_fields() {
    let extractor = Extractor::new(SEMANTICS_DESCRIPTOR, "semantics.Doc", "body").unwrap();
    // Two occurrences of the same singular group merge. Explicit zero remains present.
    let rows = extractor
        .extract(&semantics_wire(&[107, 18, 1, b'x', 108, 107, 8, 0, 108]))
        .unwrap();
    assert!(rows[0]
        .request
        .integers
        .iter()
        .any(|v| v.field == "legacy_count" && v.value == 0));
    assert!(rows[0]
        .request
        .fields
        .iter()
        .any(|v| v.field == "legacy_label" && v.text == "x"));
    assert!(extractor
        .extract(&semantics_wire(&[107, 108]))
        .err()
        .expect("missing required group field")
        .message()
        .contains("legacy.count"));
    assert!(extractor
        .extract(&semantics_wire(&[107, 8, 0, 100]))
        .is_err());
}

#[test]
fn extension_decode_semantics_participate_in_fingerprint() {
    let original = FileDescriptorSet::decode(SEMANTICS_DESCRIPTOR).unwrap();
    let baseline = derive_plan(SEMANTICS_DESCRIPTOR, "semantics.Doc").unwrap();
    for change in 0..4 {
        let mut changed = original.clone();
        let file = changed
            .file
            .iter_mut()
            .find(|f| f.name() == "closed.proto")
            .unwrap();
        match change {
            0 => {
                file.extension.pop();
            }
            1 => {
                file.extension[1].number = Some(103);
            }
            2 => {
                file.extension[1].type_name = Some(".semantics.OpenState".into());
            }
            3 => {
                let mut nested = file
                    .message_type
                    .iter()
                    .find(|m| m.name() == "Detail")
                    .unwrap()
                    .clone();
                nested.name = Some("ExtensionDetail".into());
                nested.field[0].r#type = Some(Type::Sint64 as i32);
                file.message_type.push(nested);
                file.extension[0].type_name = Some(".semantics.ExtensionDetail".into());
            }
            _ => unreachable!(),
        }
        let plan = derive_plan(&changed.encode_to_vec(), "semantics.Doc").unwrap();
        assert_eq!(baseline.fields, plan.fields, "projection remains unchanged");
        assert_ne!(baseline.fingerprint, plan.fingerprint, "change {change}");
    }
    let mut reordered = original.clone();
    reordered
        .file
        .iter_mut()
        .find(|f| f.name() == "closed.proto")
        .unwrap()
        .extension
        .reverse();
    reordered.file.reverse();
    assert_eq!(
        baseline.fingerprint,
        derive_plan(&reordered.encode_to_vec(), "semantics.Doc")
            .unwrap()
            .fingerprint
    );
}

#[test]
fn reachable_messageset_is_refused_before_ingest() {
    let mut schema = FileDescriptorSet::decode(SEMANTICS_DESCRIPTOR).unwrap();
    let file = schema
        .file
        .iter_mut()
        .find(|f| f.name() == "closed.proto")
        .unwrap();
    file.message_type.push(DescriptorProto {
        name: Some("LegacySet".into()),
        options: Some(prost_types::MessageOptions {
            message_set_wire_format: Some(true),
            ..Default::default()
        }),
        extension_range: vec![prost_types::descriptor_proto::ExtensionRange {
            start: Some(100),
            end: Some(536870912),
            ..Default::default()
        }],
        ..Default::default()
    });
    // An unrelated MessageSet does not affect this root.
    derive_plan(&schema.encode_to_vec(), "semantics.Doc").unwrap();
    let file = schema
        .file
        .iter_mut()
        .find(|f| f.name() == "closed.proto")
        .unwrap();
    file.extension[0].type_name = Some(".semantics.LegacySet".into());
    let error = derive_plan(&schema.encode_to_vec(), "semantics.Doc").unwrap_err();
    assert!(error.message().contains("MessageSet"), "{error}");
}

#[test]
fn decode_changes_invalidate_the_plan() {
    let original = schema();
    let fingerprint = derive_plan(&original.encode_to_vec(), "audit.Doc")
        .unwrap()
        .fingerprint;
    for change in 0..4 {
        let mut changed = original.clone();
        let field = &mut changed.file[0].message_type[0].field[3];
        match change {
            0 => field.r#type = Some(Type::Sint64 as i32),
            1 => field.number = Some(14),
            2 => field.oneof_index = None,
            3 => field.r#type = Some(Type::Int32 as i32),
            _ => unreachable!(),
        }
        assert_ne!(
            fingerprint,
            derive_plan(&changed.encode_to_vec(), "audit.Doc")
                .unwrap()
                .fingerprint
        );
    }
}

#[test]
fn oneof_and_optional_presence_match_generated_parser() {
    let extractor = Extractor::new(&schema().encode_to_vec(), "audit.Doc", "body").unwrap();
    for suffix in [
        vec![32, 7, 40, 9, 50, 0],
        vec![40, 9, 32, 0, 50, 0],
        vec![32, 7],
    ] {
        let mut wire = base_wire();
        wire.extend(suffix);
        let oracle = OracleDoc::decode(wire.as_slice()).unwrap();
        let docs = extractor.extract(&wire).unwrap();
        let request = &docs[0].request;
        let choice: Vec<_> = request
            .integers
            .iter()
            .filter_map(|v| match v.field.as_str() {
                "a" => Some(Choice::A(v.value)),
                "b" => Some(Choice::B(v.value)),
                _ => None,
            })
            .collect();
        assert_eq!(choice, oracle.choice.into_iter().collect::<Vec<_>>());
        assert_eq!(
            request
                .fields
                .iter()
                .find(|v| v.field == "note")
                .map(|v| v.text.clone()),
            oracle.note
        );
    }
}

#[test]
fn implicit_default_has_no_invented_presence() {
    let mut schema = schema();
    let root = &mut schema.file[0].message_type[0];
    root.field.push(field("count", 7, Type::Int64));
    let extractor = Extractor::new(&schema.encode_to_vec(), "audit.Doc", "body").unwrap();
    let missing = extractor.extract(&base_wire()).unwrap();
    let mut explicit_zero = base_wire();
    explicit_zero.extend([56, 0]);
    let explicit = extractor.extract(&explicit_zero).unwrap();
    assert_eq!(missing[0].request, explicit[0].request);
    assert_eq!(
        missing[0]
            .request
            .integers
            .iter()
            .find(|v| v.field == "count")
            .unwrap()
            .value,
        0
    );
}

#[derive(Clone, PartialEq, prost::Message)]
struct Detail {
    #[prost(oneof = "DetailChoice", tags = "1, 2, 3")]
    choice: Option<DetailChoice>,
    #[prost(int64, optional, tag = "4")]
    count: Option<i64>,
}
#[derive(Clone, PartialEq, prost::Oneof)]
enum DetailChoice {
    #[prost(int64, tag = "1")]
    X(i64),
    #[prost(int64, tag = "2")]
    Y(i64),
    #[prost(bytes, tag = "3")]
    Opaque(Vec<u8>),
}
#[derive(Clone, PartialEq, prost::Message)]
struct NestedOracle {
    #[prost(message, optional, tag = "7")]
    detail: Option<Detail>,
}
fn nested_schema() -> FileDescriptorSet {
    let mut schema = schema();
    let mut detail = field("detail", 7, Type::Message);
    detail.type_name = Some(".audit.Detail".into());
    schema.file[0].message_type[0].field.push(detail);
    let mut fields = vec![
        field("x", 1, Type::Int64),
        field("y", 2, Type::Int64),
        field("opaque", 3, Type::Bytes),
    ];
    for field in &mut fields {
        field.oneof_index = Some(0);
    }
    let mut count = field("count", 4, Type::Int64);
    count.proto3_optional = Some(true);
    count.oneof_index = Some(1);
    fields.push(count);
    schema.file[0].message_type.push(DescriptorProto {
        name: Some("Detail".into()),
        field: fields,
        oneof_decl: vec![
            OneofDescriptorProto {
                name: Some("choice".into()),
                ..Default::default()
            },
            OneofDescriptorProto {
                name: Some("_count".into()),
                ..Default::default()
            },
        ],
        ..Default::default()
    });
    schema
}
#[test]
fn merged_messages_and_unindexed_oneof_members_match_generated_parser() {
    let extractor = Extractor::new(&nested_schema().encode_to_vec(), "audit.Doc", "body").unwrap();
    for parts in [
        vec![vec![8, 7], vec![16, 9]],
        vec![vec![8, 7], vec![26, 0]],
        vec![vec![8, 7], vec![32, 5], vec![8, 0]],
    ] {
        let mut wire = base_wire();
        for part in parts {
            wire.extend([58, part.len() as u8]);
            wire.extend(part);
        }
        let oracle = NestedOracle::decode(wire.as_slice())
            .unwrap()
            .detail
            .unwrap();
        let rows = extractor.extract(&wire).unwrap();
        let values = &rows[0].request.integers;
        for (name, expected) in [
            (
                "detail_x",
                match oracle.choice {
                    Some(DetailChoice::X(v)) => Some(v),
                    _ => None,
                },
            ),
            (
                "detail_y",
                match oracle.choice {
                    Some(DetailChoice::Y(v)) => Some(v),
                    _ => None,
                },
            ),
            ("detail_count", oracle.count),
        ] {
            assert_eq!(
                values.iter().find(|v| v.field == name).map(|v| v.value),
                expected,
                "{name}"
            );
        }
    }
}

#[test]
fn scalar_width_is_decoded_before_projection() {
    let mut schema = schema();
    schema.file[0].message_type[0]
        .field
        .push(field("count", 7, Type::Int32));
    let extractor = Extractor::new(&schema.encode_to_vec(), "audit.Doc", "body").unwrap();
    // A valid non-canonical int32 encoding whose lower 32 bits are -1.
    let mut wire = base_wire();
    wire.extend([56, 255, 255, 255, 255, 15]);
    #[derive(Clone, PartialEq, prost::Message)]
    struct Oracle {
        #[prost(int32, tag = "7")]
        count: i32,
    }
    let oracle = Oracle::decode(wire.as_slice()).unwrap();
    let rows = extractor.extract(&wire).unwrap();
    assert_eq!(
        rows[0]
            .request
            .integers
            .iter()
            .find(|v| v.field == "count")
            .unwrap()
            .value,
        i64::from(oracle.count)
    );
}

#[test]
fn malformed_unindexed_values_are_still_rejected() {
    let mut schema = schema();
    let mut names = field("names", 7, Type::String);
    names.label = Some(Label::Repeated as i32);
    schema.file[0].message_type[0].field.push(names);
    let extractor = Extractor::new(&schema.encode_to_vec(), "audit.Doc", "body").unwrap();
    let mut wire = base_wire();
    wire.extend([58, 1, 255]);
    assert_eq!(
        tonic::Status::from(extractor.extract(&wire).err().unwrap()).code(),
        tonic::Code::InvalidArgument
    );
}

#[test]
fn invalid_descriptor_cannot_receive_a_plan() {
    let mut schema = schema();
    schema.file[0].message_type[0].field[3].number = Some(1);
    assert_eq!(
        tonic::Status::from(derive_plan(&schema.encode_to_vec(), "audit.Doc").unwrap_err()).code(),
        tonic::Code::InvalidArgument
    );
}

#[test]
fn source_comments_and_file_order_do_not_change_semantic_identity() {
    let original = schema();
    let plan = derive_plan(&original.encode_to_vec(), "audit.Doc").unwrap();
    let mut changed = original.clone();
    changed.file[0].source_code_info = Some(prost_types::SourceCodeInfo {
        location: vec![prost_types::source_code_info::Location {
            leading_comments: Some("A comment".into()),
            ..Default::default()
        }],
    });
    changed.file.insert(
        0,
        FileDescriptorProto {
            name: Some("unrelated.proto".into()),
            ..Default::default()
        },
    );
    let changed = derive_plan(&changed.encode_to_vec(), "audit.Doc").unwrap();
    assert_eq!(plan.fingerprint, changed.fingerprint);
    assert_ne!(plan.descriptor_sha256, changed.descriptor_sha256);
}

#[test]
fn enum_aliases_use_the_first_declared_name_and_affect_identity() {
    let mut schema = schema();
    let mut state = field("state", 7, Type::Enum);
    state.type_name = Some(".audit.State".into());
    schema.file[0].message_type[0].field.push(state);
    schema.file[0]
        .enum_type
        .push(prost_types::EnumDescriptorProto {
            name: Some("State".into()),
            value: [("UNSPECIFIED", 0), ("READY", 1), ("AVAILABLE", 1)]
                .into_iter()
                .map(|(name, number)| prost_types::EnumValueDescriptorProto {
                    name: Some(name.into()),
                    number: Some(number),
                    ..Default::default()
                })
                .collect(),
            options: Some(prost_types::EnumOptions {
                allow_alias: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        });
    let original = Extractor::new(&schema.encode_to_vec(), "audit.Doc", "body").unwrap();
    let mut wire = base_wire();
    wire.extend([56, 1]);
    let rows = original.extract(&wire).unwrap();
    assert_eq!(
        rows[0]
            .request
            .facets
            .iter()
            .find(|v| v.field == "state")
            .unwrap()
            .value,
        "READY"
    );
    schema.file[0].enum_type[0].value.swap(1, 2);
    let changed = Extractor::new(&schema.encode_to_vec(), "audit.Doc", "body").unwrap();
    assert_ne!(original.plan().fingerprint, changed.plan().fingerprint);
    let rows = changed.extract(&wire).unwrap();
    assert_eq!(
        rows[0]
            .request
            .facets
            .iter()
            .find(|v| v.field == "state")
            .unwrap()
            .value,
        "AVAILABLE"
    );
}

#[test]
fn inferred_vector_columns_cannot_alias_scalar_columns_after_name_flattening() {
    let mut input = schema();
    let mut metadata = field("metadata", 3, Type::Message);
    metadata.type_name = Some(".audit.Metadata".into());
    input.file[0].message_type[0].field[2] = metadata;
    let mut embedding = field("embedding", 1, Type::Float);
    embedding.label = Some(Label::Repeated as i32);
    input.file[0].message_type.push(DescriptorProto {
        name: Some("Metadata".into()),
        field: vec![embedding],
        ..Default::default()
    });
    let valid = derive_plan(&input.encode_to_vec(), "audit.Doc").unwrap();
    assert_eq!(
        valid.vector_binding.as_ref().unwrap().field,
        "metadata_embedding"
    );
    input.file[0].message_type[0]
        .field
        .push(field("metadata_embedding", 7, Type::Int64));
    let error = derive_plan(&input.encode_to_vec(), "audit.Doc").unwrap_err();
    assert!(matches!(error, MappingError::InvalidArgument(_)));
    assert!(error.message().contains("both land column"));
}

#[test]
fn vector_binding_names_the_derived_plane_and_refuses_forged_or_noncanonical_claims() {
    use pipestream_search::{
        mapped_vector,
        pb::{ColumnFamily, MappedKind},
    };
    let plan = derive_plan(&schema().encode_to_vec(), "audit.Doc").unwrap();
    let binding = plan.vector_binding.as_ref().unwrap();
    assert_eq!(binding.format_version, 2);
    assert_eq!(binding.field, "embedding");
    assert_eq!(binding.source_path, "embedding");
    assert_eq!(binding.declared_dimensions, 0);
    assert_eq!(binding.plan_fingerprint, plan.fingerprint);
    // The derived form is not a durable binding until a bind states its embedding.
    let embedding = pipestream_search::pb::VectorEmbedding::dot_product("audit-model", 4);
    let bound = mapped_vector::bind(binding, Some(&embedding)).unwrap();
    let wire = bound.encode_to_vec();
    assert_eq!(
        mapped_vector::decode(&wire, &plan.fingerprint).unwrap(),
        Some(bound)
    );
    assert!(mapped_vector::decode(&binding.encode_to_vec(), &plan.fingerprint).is_err());
    assert!(mapped_vector::decode(&[], &plan.fingerprint)
        .unwrap()
        .is_none());
    assert!(mapped_vector::decode(&wire, &"0".repeat(64)).is_err());
    for suffix in [vec![8, 1], vec![80, 1], vec![18, 1, b'x']] {
        let mut malformed = wire.clone();
        malformed.extend(suffix);
        assert!(mapped_vector::decode(&malformed, &plan.fingerprint).is_err());
    }
    for case in 0..7 {
        let mut forged = binding.clone();
        match case {
            0 => forged.format_version = 0,
            1 => forged.format_version = 1,
            2 => forged.field.clear(),
            3 => forged.source_path.clear(),
            4 => forged.field = "body".into(),
            5 => forged.field = "parent_id".into(),
            _ => forged.field = "group_id".into(),
        }
        assert!(mapped_vector::validate(&forged, &plan.fingerprint).is_err());
    }
    for case in 0..5 {
        let mut forged = plan.clone();
        let vector = forged
            .fields
            .iter_mut()
            .find(|field| field.path == plan.vector_path)
            .unwrap();
        match case {
            0 => vector.family = ColumnFamily::F64 as i32,
            1 => vector.kind = MappedKind::Float as i32,
            2 => vector.vector_dims = 42,
            3 => vector.name = "body".into(),
            _ => forged.vector_path = "unrelated".into(),
        }
        assert!(mapped_vector::from_plan(&forged).is_err());
    }
}

#[test]
fn hinted_vector_names_remain_distinct_from_scalar_text_and_lineage_grants() {
    let descriptor = include_bytes!("fixtures/vector-binding/descriptor.bin");
    let plan = derive_plan(descriptor, "vector_binding.Named").unwrap();
    let binding = plan.vector_binding.as_ref().unwrap();
    assert_eq!(binding.field, "semantic");
    assert_eq!(binding.source_path, "signal");
    assert_eq!(binding.declared_dimensions, 16);
    assert_eq!(binding.plan_fingerprint, plan.fingerprint);
    for name in [
        "Collision",
        "ReservedBody",
        "ReservedParent",
        "ReservedGroup",
    ] {
        let error = derive_plan(descriptor, &format!("vector_binding.{name}")).unwrap_err();
        assert!(matches!(error, MappingError::InvalidArgument(_)));
        assert!(
            error.message().contains("both land column") || error.message().contains("built-in"),
            "{name}: {error}"
        );
    }
}
