use std::io::Cursor;

use super::*;

const LIST: &str = "32711218 one control character\n\n41617846 no words: \"⅜ ⅜ ⅜\"\n";

fn record(skipped: Option<Skipped>) -> Provenance {
    Provenance {
        model: "m".to_string(),
        dims: 2,
        records: 3,
        safetensors_sha256: "0".repeat(64),
        tokenizer_sha256: "1".repeat(64),
        skipped,
    }
}

fn line(id: u64) -> String {
    format!("{{\"chunk_id\": {id}, \"text\": \"t{id}\"}}")
}

#[test]
fn a_skip_list_names_each_chunk_with_its_reason() {
    let list = SkipList::parse(LIST).unwrap();
    assert_eq!(list.len(), 2);
    assert!(list.contains(41617846) && !list.contains(1));
    let entries: Vec<(u64, &str)> = list.entries().collect();
    assert_eq!(
        entries,
        [
            (32711218, "one control character"),
            (41617846, "no words: \"⅜ ⅜ ⅜\"")
        ]
    );
    let skipped = list.skipped();
    assert_eq!(skipped.count, 2);
    assert_eq!(
        skipped.sha256,
        turbo_sha256::sha256(LIST.as_bytes()).to_hex()
    );
}

#[test]
fn a_malformed_skip_list_is_refused_by_line() {
    let cases = [
        ("", "names no chunk"),
        ("12\n", "line 1: \"12\" is not `<chunk_id> <reason>`"),
        ("12 ok\nx bad\n", "line 2: chunk id \"x\""),
        ("12 ok\n12 again\n", "line 2: chunk 12 is listed twice"),
        ("-3 negative\n", "chunk id \"-3\""),
    ];
    for (text, want) in cases {
        let error = SkipList::parse(text).unwrap_err();
        assert!(error.contains(want), "{want:?} not in {error:?}");
    }
}

#[test]
fn a_walk_counts_the_listed_chunks_and_refuses_one_the_source_lacks() {
    let list = SkipList::parse("2 gone\n5 gone\n").unwrap();
    let mut tally = list.tally();
    let kept: Vec<u64> = (0..7).filter(|id| !tally.leave_out(*id)).collect();
    assert_eq!(kept, [0, 1, 3, 4, 6]);
    assert_eq!(tally.finish().unwrap(), 2);

    let mut short = list.tally();
    (0..4).for_each(|id| {
        short.leave_out(id);
    });
    let error = short.finish().unwrap_err();
    assert!(
        error.contains("1 chunk(s) on the skip list are not in the source, first chunk 5"),
        "{error}"
    );
}

#[test]
fn kept_lines_leave_out_the_listed_chunks_only() {
    let file: String = (0..5).map(|id| line(id) + "\n").collect();
    let list = SkipList::parse("1 gone\n3 gone\n").unwrap();
    let kept: Vec<String> = kept_lines(Cursor::new(file.clone()), Some(&list))
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(kept, [line(0), line(2), line(4)]);
    let all = kept_lines(Cursor::new(file), None).count();
    assert_eq!(all, 5);
    let bad: Vec<Result<String, String>> =
        kept_lines(Cursor::new("not json\n".to_string()), Some(&list)).collect();
    assert!(bad[0].as_ref().unwrap_err().starts_with("chunk line:"));
}

#[test]
fn the_skip_list_given_must_be_the_one_the_record_names() {
    let list = SkipList::parse(LIST).unwrap();
    let other = SkipList::parse("32711218 one control character\n").unwrap();
    let with = record(Some(list.skipped()));
    let without = record(None);
    assert!(check_skips(None, None).is_ok());
    assert!(check_skips(Some(&without), None).is_ok());
    assert!(check_skips(Some(&with), Some(&list)).is_ok());
    let cases = [
        (
            check_skips(Some(&with), None),
            "pass that list as --skip-list",
        ),
        (
            check_skips(Some(&without), Some(&list)),
            "leave out no chunk",
        ),
        (
            check_skips(None, Some(&list)),
            "needs the embeddings file's model record",
        ),
        (
            check_skips(Some(&with), Some(&other)),
            "but the list given names 1",
        ),
    ];
    for (result, want) in cases {
        let error = result.unwrap_err();
        assert!(error.contains(want), "{want:?} not in {error:?}");
    }
}

#[test]
fn the_model_record_keeps_the_skip_list_or_refuses_half_of_it() {
    let with = record(Some(SkipList::parse(LIST).unwrap().skipped()));
    let text = with.to_text();
    assert!(text.contains("skipped 2\nskip_list_sha256 "));
    assert_eq!(Provenance::parse(&text).unwrap(), with);
    let half: String = text
        .lines()
        .filter(|l| !l.starts_with("skip_list_sha256"))
        .map(|l| format!("{l}\n"))
        .collect();
    let error = Provenance::parse(&half).unwrap_err();
    assert!(error.contains("go together"), "{error}");
    let bad = text.replace("skipped 2", "skipped two");
    assert!(Provenance::parse(&bad).unwrap_err().contains("skipped"));
}
