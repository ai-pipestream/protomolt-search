//! Sweep of the merge-base rule over this tree: at a sample of the
//! documented items of every source file, each layout of an item inserted
//! between the doc block and its item must be reported, for the right owner
//! and nothing else.

use std::path::PathBuf;

use crate::moved_doc::find_moved_docs;
use crate::rustdoc::{outline, DocLine};
use crate::scan::{collect_rs_files, read_utf8, relative_path, ROOTS};

/// What gets inserted under a doc block: with or without a doc of its own,
/// a `const` or a `fn`, the owner on the next line or after a blank one.
const LAYOUTS: [(&str, &str); 8] = [
    ("bare const, owner next", "const SPLICED: usize = 1;\n"),
    ("bare const, blank line", "const SPLICED: usize = 1;\n\n"),
    ("bare fn, owner next", "fn spliced() {}\n"),
    ("bare fn, blank line", "fn spliced() {}\n\n"),
    (
        "documented const, owner next",
        "/// The spliced one.\nconst SPLICED: usize = 1;\n",
    ),
    (
        "documented const, blank line",
        "/// The spliced one.\nconst SPLICED: usize = 1;\n\n",
    ),
    (
        "documented fn, owner next",
        "/// Does the spliced thing.\nfn spliced() {}\n",
    ),
    (
        "documented fn, blank line",
        "/// Does the spliced thing.\nfn spliced() {}\n\n",
    ),
];

/// One documented item in this many takes part, chosen by a hash of its
/// file and name. `1` sweeps every item and takes about forty times as long.
const ONE_SITE_IN: u64 = 40;

fn chosen(rel: &str, name: &str) -> bool {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in rel.bytes().chain([b':']).chain(name.bytes()) {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    (hash >> 16).is_multiple_of(ONE_SITE_IN)
}

/// `src` with `inserted` put after line `after`.
fn insert_after(src: &str, after: usize, inserted: &str) -> String {
    let lines: Vec<&str> = src.split_inclusive('\n').collect();
    let mut out = lines[..after].concat();
    out.push_str(inserted);
    out.push_str(&lines[after..].concat());
    out
}

#[test]
fn an_item_inserted_under_a_doc_block_of_this_tree_is_reported() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    for dir in ROOTS {
        collect_rs_files(&root.join(dir), &mut files);
    }
    files.sort();
    let mut sites = 0;
    let mut missed = Vec::new();
    for path in &files {
        let rel = relative_path(&root, path);
        let src = read_utf8(path);
        for item in &outline(&src).items {
            let lettered = |line: &DocLine<'_>| line.text.contains(char::is_alphabetic);
            let Some(last) = item.doc.last().filter(|_| item.doc.iter().any(lettered)) else {
                continue;
            };
            if !chosen(&rel, item.name) {
                continue;
            }
            sites += 1;
            for (layout, inserted) in LAYOUTS {
                let spliced = insert_after(&src, last.line, inserted);
                let at = item.line + inserted.matches('\n').count();
                let wanted = format!("{rel}:{at}: `{}` had", item.name);
                let found = find_moved_docs(&rel, &src, &spliced);
                if found.len() != 1 || !found[0].starts_with(&wanted) {
                    missed.push(format!("{rel}:{} ({layout}): {found:?}", item.line));
                }
            }
        }
    }
    assert!(sites >= 60, "only {sites} documented items were swept");
    assert!(
        missed.is_empty(),
        "{} of {} inserted items not reported:\n  {}",
        missed.len(),
        sites * LAYOUTS.len(),
        missed.join("\n  ")
    );
}
