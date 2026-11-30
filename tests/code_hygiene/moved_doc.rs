//! Merge-base rule of the spliced-rustdoc detector.
//!
//! [`find_moved_docs`] compares a file with its version at the merge base.
//! It reports an item when all of these hold:
//!
//! - the item had a `///` block at the base and still exists, under the same
//!   keyword, name and enclosing scope headers;
//! - the item now has no doc, or only lines of that block and not all of it;
//! - the whole block still stands above the item, as consecutive `///` lines
//!   of the item's scope, and that scope holds the block as often as at the
//!   base.
//!
//! The text stayed in place and the item stayed below it, but they are no
//! longer together: something was put between them.
//! No words are matched and no layout is read, so a blank line, a doc on the
//! inserted item or an inserted `impl`, `use` or statement makes no
//! difference.
//!
//! It does not see:
//!
//! - a file that is new on the branch, or a splice older than the merge base
//!   (the rules of `splice.rs` read those);
//! - an item whose name, keyword or enclosing scope header changed along with
//!   the splice, or whose block had a line reworded;
//! - an owner that received new doc text of its own, or a block now below
//!   its former owner or in another scope, which is how a deliberate
//!   hand-over of a block to another item reads;
//! - a documented item inserted into the middle of a block, which separates
//!   the block's lines;
//! - a block that moved to another file, or was left behind by an item that
//!   was deleted;
//! - docs on fields and variants, `/** */` blocks and `#[doc]` attributes.

use std::collections::BTreeMap;

use crate::rustdoc::{outline, DocLine, Item, Outline};

/// What names an item across two revisions: scope path, keyword and name.
type Id<'a> = (&'a str, &'a str, &'a str);

pub(crate) fn find_moved_docs(rel: &str, base: &str, head: &str) -> Vec<String> {
    let base = outline(base);
    let head = outline(head);
    let mut head_items = by_id(&head.items);
    let mut out = Vec::new();
    for (id, owners) in by_id(&base.items) {
        let Some(free) = head_items.get_mut(&id) else {
            continue;
        };
        let mut lost = Vec::new();
        for owner in owners {
            let block = texts(&owner.doc);
            if !block.iter().any(|line| line.contains(char::is_alphabetic)) {
                continue;
            }
            match free.iter().position(|now| holds(&now.doc, &block)) {
                Some(kept) => drop(free.remove(kept)),
                None => lost.push(block),
            }
        }
        for block in lost {
            let Some(bare) = free.iter().position(|now| is_remnant(&now.doc, &block)) else {
                continue;
            };
            let owner = free.remove(bare);
            let stands = runs(&head, id.0, &block);
            let taken = stands
                .iter()
                .map(|&line| (line, holder(&head, line)))
                .find(|(line, holder)| *line < owner.line && holder.is_none_or(|h| id_of(h) != id));
            if let (Some(taken), true) = (taken, stands.len() >= runs(&base, id.0, &block).len()) {
                out.push((owner.line, describe(rel, owner, &block, taken)));
            }
        }
    }
    out.sort();
    out.into_iter().map(|(_, finding)| finding).collect()
}

fn id_of<'a>(item: &'a Item<'_>) -> Id<'a> {
    (&item.path, item.keyword, item.name)
}

fn by_id<'a, 'src>(items: &'a [Item<'src>]) -> BTreeMap<Id<'a>, Vec<&'a Item<'src>>> {
    let mut out: BTreeMap<Id<'a>, Vec<&'a Item<'src>>> = BTreeMap::new();
    for item in items {
        out.entry(id_of(item)).or_default().push(item);
    }
    out
}

/// A doc line as the rule compares it: trailing whitespace does not count.
fn text<'a>(line: &DocLine<'a>) -> &'a str {
    line.text.trim_end()
}

fn texts<'a>(doc: &[DocLine<'a>]) -> Vec<&'a str> {
    doc.iter().map(text).collect()
}

fn holds(doc: &[DocLine<'_>], block: &[&str]) -> bool {
    texts(doc).windows(block.len()).any(|run| run == block)
}

/// Whether `doc` is what an item keeps of `block` when the block is cut away
/// from it: nothing, or lines of the block only. The caller has already
/// paired off every item that still holds the whole block.
fn is_remnant(doc: &[DocLine<'_>], block: &[&str]) -> bool {
    texts(doc).iter().all(|line| block.contains(line))
}

/// The first line of every place where `block` stands as consecutive `///`
/// lines of the scopes at `path`.
fn runs(file: &Outline<'_>, path: &str, block: &[&str]) -> Vec<usize> {
    let scope: Vec<&DocLine<'_>> = file
        .docs
        .iter()
        .filter(|(at, _)| &**at == path)
        .map(|(_, line)| line)
        .collect();
    scope
        .windows(block.len())
        .filter(|run| run.iter().map(|line| text(line)).eq(block.iter().copied()))
        .map(|run| run[0].line)
        .collect()
}

/// The item whose doc includes the `///` line at `line`.
fn holder<'a, 'src>(file: &'a Outline<'src>, line: usize) -> Option<&'a Item<'src>> {
    let has_line = |item: &&Item<'_>| item.doc.iter().any(|doc| doc.line == line);
    file.items.iter().find(has_line)
}

fn describe(
    rel: &str,
    owner: &Item<'_>,
    block: &[&str],
    (line, holder): (usize, Option<&Item<'_>>),
) -> String {
    let name = owner.name;
    let kept = if owner.doc.is_empty() {
        "no doc"
    } else {
        "only part of it"
    };
    let place = match holder {
        Some(item) => format!("on `{}`", item.name),
        None => "above no named item".to_string(),
    };
    let opening = block.iter().find(|line| line.contains(char::is_alphabetic));
    format!(
        "{rel}:{}: `{name}` had the rustdoc block {:?} at the merge base and has {kept} now, \
         while the block stands at line {line}, {place}; put it back on `{name}`, or if it was \
         handed over on purpose, write `{name}` a doc of its own",
        owner.line,
        opening.copied().unwrap_or_default()
    )
}
