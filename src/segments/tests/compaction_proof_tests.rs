//! What a compaction publish may claim about parent colocation.

use super::*;

fn claiming_proof(source: SegmentSource<'_>) -> SegmentSource<'_> {
    SegmentSource {
        parents_colocated: true,
        ..source
    }
}

fn proof_of(set: &OpenedSegmentSet, id: &str) -> bool {
    let segments = &set.manifest().segments;
    let held = segments.iter().find(|segment| segment.segment_id == id);
    held.expect("the set holds the segment").parents_colocated
}

#[test]
fn a_compaction_output_cannot_claim_a_proof_its_inputs_did_not_hold() {
    let values = [
        1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
    ];
    let proven = fixture("colocated-in-proven", &values, &["a", "b"]);
    let unproven = fixture("colocated-in-unproven", &values, &["c", "d"]);
    let output_a = fixture("colocated-out-a", &values, &["a", "b"]);
    let output_b = fixture("colocated-out-b", &values, &["c", "d"]);
    let catalog = SegmentCatalog::open(proven.root.join("catalog")).unwrap();
    let in_a = claiming_proof(source(&proven, "in-a", 0));
    catalog.append(in_a).unwrap();
    catalog.append(source(&unproven, "in-b", 2)).unwrap();
    // The rebuilt rows may all prove colocation on their own, but one
    // shard's rows cannot tell why an input lost the proof.
    let out_b = claiming_proof(source_generation(&output_b, "out-b", 102, 2));
    let after = catalog
        .replace_many_for_compaction(&["in-b".into()], vec![out_b], None)
        .unwrap();
    assert!(
        proof_of(&after, "in-a"),
        "an untouched segment keeps its own"
    );
    assert!(
        !proof_of(&after, "out-b"),
        "an unproven input cannot compact into proof"
    );
    let out_a = claiming_proof(source_generation(&output_a, "out-a", 100, 3));
    let after = catalog
        .replace_for_compaction(&["in-a".into()], out_a)
        .unwrap();
    assert!(proof_of(&after, "out-a"), "a proven input keeps its proof");
    assert!(!after.parents_colocated());
}

#[test]
fn a_compaction_output_needs_every_input_proof_and_its_own_claim() {
    let values = [
        1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
    ];
    let rows =
        |name: &str, terms: &[&str]| fixture(&format!("colocated-every-{name}"), &values, terms);
    let inputs = [
        rows("in-a", &["a", "b"]),
        rows("in-b", &["c", "d"]),
        rows("in-c", &["e", "f"]),
    ];
    let outputs = [
        rows("out-a", &["a", "b"]),
        rows("out-b", &["c", "d"]),
        rows("out-c", &["e", "f"]),
    ];
    let catalog = SegmentCatalog::open(inputs[0].root.join("catalog")).unwrap();
    catalog
        .append(claiming_proof(source(&inputs[0], "in-a", 0)))
        .unwrap();
    catalog
        .append(claiming_proof(source(&inputs[1], "in-b", 2)))
        .unwrap();
    catalog.append(source(&inputs[2], "in-c", 4)).unwrap();
    // The rebuild replayed a row that proves nothing: its inputs' proof
    // does not stand in for the rows'.
    let out_a = source_generation(&outputs[0], "out-a", 100, 2);
    let after = catalog
        .replace_for_compaction(&["in-a".into()], out_a)
        .unwrap();
    assert!(
        !proof_of(&after, "out-a"),
        "an output keeps its own verdict"
    );
    assert!(proof_of(&after, "in-b"));
    // One proven input does not cover the unproven one it compacts with.
    let merged = vec![
        claiming_proof(source_generation(&outputs[1], "out-b", 102, 3)),
        claiming_proof(source_generation(&outputs[2], "out-c", 104, 3)),
    ];
    let after = catalog
        .replace_many_for_compaction(&["in-b".into(), "in-c".into()], merged, None)
        .unwrap();
    assert!(
        !proof_of(&after, "out-b"),
        "every input must hold the proof"
    );
    assert!(
        !proof_of(&after, "out-c"),
        "every input must hold the proof"
    );
}
