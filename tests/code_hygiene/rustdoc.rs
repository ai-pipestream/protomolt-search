//! Named-item and `///` block extraction for the spliced-rustdoc detector.
//!
//! Walks the full token stream, comments included, and pairs every named item
//! (`fn`, `struct`, `enum`, `union`, `trait`, `type`, `const`, `static`, `mod`,
//! `macro_rules!`) with the `///` lines attached to it, the brace scope that
//! declares it, and the lines that bound it. Fields, variants, `impl` blocks
//! and statements are not items: a doc block above one is dropped. Only `///`
//! lines count as docs; `/** */` blocks and `#[doc]` attributes do not.
//!
//! An [`Outline`] also keeps every `///` line of the file in order, attached
//! or not. Items and lines carry the headers of the scopes around them, so
//! two revisions of a file can be compared item by item.

use std::rc::Rc;

use crate::analyzer::build_matching_close;
use crate::lexer::{lex, Delim, Token, TokenKind};

pub(crate) struct DocLine<'a> {
    pub(crate) line: usize,
    /// The text after `///`, less one leading space.
    pub(crate) text: &'a str,
}

pub(crate) struct Item<'a> {
    pub(crate) name: &'a str,
    /// The item keyword: `fn`, `struct`, `macro_rules` and so on.
    pub(crate) keyword: &'a str,
    /// The identifiers in the header of every enclosing scope (`impl Shard`,
    /// `cfg test mod tests`), outermost first, attributes included. Literals
    /// and punctuation are left out, so headers that differ only there share
    /// a path. Line numbers and token positions play no part, so the same
    /// item has the same path in two revisions.
    pub(crate) path: Rc<str>,
    /// Line of the item keyword.
    pub(crate) line: usize,
    /// Token index just past the brace that opens the declaring scope; `0` at file level.
    pub(crate) scope: usize,
    pub(crate) doc: Vec<DocLine<'a>>,
    /// First blank line between the doc block and the item keyword, if any.
    pub(crate) gap_line: Option<usize>,
    /// Line of the first doc line, attribute or qualifier of the item.
    head_line: usize,
    /// Line of the `;` or closing brace that ends the item.
    end_line: usize,
}

impl Item<'_> {
    /// Whether this item starts on the line right after `previous` ends.
    pub(crate) fn abuts(&self, previous: &Item<'_>) -> bool {
        self.head_line == previous.end_line + 1
    }
}

/// The doc lines, attributes and qualifiers collected ahead of an item keyword.
#[derive(Default)]
struct Pending<'a> {
    doc: Vec<DocLine<'a>>,
    head_line: Option<usize>,
    last_line: usize,
    gap_line: Option<usize>,
}

impl<'a> Pending<'a> {
    /// Extend the run to a token spanning `first..=last`.
    fn extend(&mut self, first: usize, last: usize) {
        if self.head_line.is_none() {
            self.head_line = Some(first);
        } else if !self.doc.is_empty() && first > self.last_line + 1 && self.gap_line.is_none() {
            self.gap_line = Some(self.last_line + 1);
        }
        self.last_line = self.last_line.max(last);
    }

    fn comment(&mut self, text: &'a str, line: usize) {
        let last = line + text.matches('\n').count();
        if let Some(doc) = outer_doc_text(text) {
            self.extend(line, last);
            self.doc.push(DocLine { line, text: doc });
        } else if self.head_line.is_some() {
            self.extend(line, last);
        }
    }
}

fn outer_doc_text(comment: &str) -> Option<&str> {
    let rest = comment.strip_prefix("///")?;
    if rest.starts_with('/') {
        return None;
    }
    Some(rest.strip_prefix(' ').unwrap_or(rest))
}

/// The named items of a file and all its `///` lines.
pub(crate) struct Outline<'a> {
    pub(crate) items: Vec<Item<'a>>,
    /// Every `///` line in file order, whatever it is attached to, with the
    /// path of the scope it stands in.
    pub(crate) docs: Vec<(Rc<str>, DocLine<'a>)>,
}

struct Walk<'a> {
    tokens: Vec<Token<'a>>,
    closes: Vec<Option<usize>>,
    scopes: Vec<usize>,
    /// The path of each open scope, parallel to `scopes`.
    paths: Vec<Rc<str>>,
    /// Token index where the statement being walked starts.
    statement: usize,
    /// Parentheses and brackets open since then: a `;` inside them, as in
    /// `[u8; 4]`, does not end the statement.
    nesting: usize,
    pending: Pending<'a>,
    /// Whether an item may start at the current token.
    item_position: bool,
    items: Vec<Item<'a>>,
}

pub(crate) fn items(src: &str) -> Vec<Item<'_>> {
    outline(src).items
}

pub(crate) fn outline(src: &str) -> Outline<'_> {
    let tokens = lex(src);
    let closes = build_matching_close(&tokens);
    let mut docs = Vec::new();
    let mut walk = Walk {
        tokens,
        closes,
        scopes: vec![0],
        paths: vec![Rc::from("")],
        statement: 0,
        nesting: 0,
        pending: Pending::default(),
        item_position: true,
        items: Vec::new(),
    };
    let mut i = 0;
    while i < walk.tokens.len() {
        let tok = walk.tokens[i];
        if let TokenKind::Comment(text) = tok.kind {
            walk.pending.comment(text, tok.line);
            if let Some(text) = outer_doc_text(text) {
                let line = tok.line;
                docs.push((walk.path(), DocLine { line, text }));
            }
            i += 1;
        } else {
            i = walk.step(i);
        }
    }
    Outline {
        items: walk.items,
        docs,
    }
}

impl<'a> Walk<'a> {
    /// Consume the code token at `i` and return the index to resume at.
    fn step(&mut self, i: usize) -> usize {
        let tok = self.tokens[i];
        if self.item_position {
            if let Some(after) = self.prefix_end(i) {
                let last = self.tokens[after - 1].line;
                self.pending.extend(tok.line, last);
                return after;
            }
            if let (TokenKind::Ident(keyword), Some((name, name_idx))) =
                (tok.kind, self.item_name(i))
            {
                self.pending.extend(tok.line, tok.line);
                self.push_item(keyword, tok.line, name, name_idx);
                self.item_position = false;
                return name_idx + 1;
            }
        }
        self.pending = Pending::default();
        match tok.kind {
            TokenKind::Open(Delim::Brace) => {
                self.paths.push(self.scope_path(i));
                self.scopes.push(i + 1);
                self.item_position = true;
            }
            TokenKind::Close(Delim::Brace) => {
                if self.scopes.len() > 1 {
                    self.scopes.pop();
                    self.paths.pop();
                }
                self.item_position = true;
            }
            TokenKind::Punct(b';') => self.item_position = true,
            _ => self.item_position = false,
        }
        match tok.kind {
            TokenKind::Open(Delim::Paren | Delim::Bracket) => self.nesting += 1,
            TokenKind::Close(Delim::Paren | Delim::Bracket) => {
                self.nesting = self.nesting.saturating_sub(1);
            }
            TokenKind::Punct(b';') if self.nesting > 0 => {}
            _ if self.item_position => {
                self.statement = i + 1;
                self.nesting = 0;
            }
            _ => {}
        }
        i + 1
    }

    /// The path of the scope whose brace opens at `open`: the enclosing path
    /// plus the identifiers of the statement that the brace ends.
    fn scope_path(&self, open: usize) -> Rc<str> {
        let mut path = format!("{}/", self.path());
        for tok in &self.tokens[self.statement..open] {
            if let TokenKind::Ident(word) = tok.kind {
                path.push(' ');
                path.push_str(word);
            }
        }
        path.into()
    }

    /// The path of the innermost open scope.
    fn path(&self) -> Rc<str> {
        Rc::clone(self.paths.last().expect("the file scope stays open"))
    }

    fn kind(&self, i: usize) -> Option<TokenKind<'a>> {
        self.tokens.get(i).map(|t| t.kind)
    }

    /// The index past an attribute, visibility or qualifier starting at `i`.
    fn prefix_end(&self, i: usize) -> Option<usize> {
        match self.kind(i)? {
            TokenKind::Punct(b'#') => {
                let open = if self.kind(i + 1) == Some(TokenKind::Punct(b'!')) {
                    i + 2
                } else {
                    i + 1
                };
                if self.kind(open) != Some(TokenKind::Open(Delim::Bracket)) {
                    return None;
                }
                self.closes[open].map(|close| close + 1)
            }
            TokenKind::Ident("pub") => {
                if self.kind(i + 1) != Some(TokenKind::Open(Delim::Paren)) {
                    return Some(i + 1);
                }
                Some(self.closes[i + 1].map_or(i + 1, |close| close + 1))
            }
            TokenKind::Ident("extern") if self.kind(i + 1) == Some(TokenKind::Literal) => {
                Some(i + 2)
            }
            TokenKind::Ident("const") if self.item_name(i).is_some() => None,
            TokenKind::Ident("async" | "unsafe" | "default" | "extern" | "const") => Some(i + 1),
            _ => None,
        }
    }

    /// The name an item keyword at `i` declares, with the name's token index.
    fn item_name(&self, i: usize) -> Option<(&'a str, usize)> {
        let TokenKind::Ident(keyword) = self.kind(i)? else {
            return None;
        };
        let name_idx = match keyword {
            "fn" | "struct" | "enum" | "union" | "trait" | "type" | "mod" => i + 1,
            "static" if self.kind(i + 1) == Some(TokenKind::Ident("mut")) => i + 2,
            "static" => i + 1,
            "const" if self.kind(i + 2) == Some(TokenKind::Punct(b':')) => i + 1,
            "macro_rules" if self.kind(i + 1) == Some(TokenKind::Punct(b'!')) => i + 2,
            _ => return None,
        };
        match self.kind(name_idx)? {
            TokenKind::Ident(name) => Some((name, name_idx)),
            _ => None,
        }
    }

    fn push_item(&mut self, keyword: &'a str, line: usize, name: &'a str, name_idx: usize) {
        let value_item = matches!(keyword, "const" | "static" | "type");
        let end_line = self.tokens[self.item_end(name_idx + 1, value_item)].line;
        let pending = std::mem::take(&mut self.pending);
        self.items.push(Item {
            name,
            keyword,
            path: self.path(),
            line,
            scope: *self.scopes.last().unwrap_or(&0),
            doc: pending.doc,
            gap_line: pending.gap_line,
            head_line: pending.head_line.unwrap_or(line),
            end_line,
        });
    }

    /// The token ending the item whose signature continues at `from`: its `;`,
    /// the brace closing its body, or failing both the close of the scope
    /// around it. A value item (`const`, `static`, `type`) ends only at its
    /// `;`, past any braces in its initializer.
    fn item_end(&self, from: usize, value_item: bool) -> usize {
        let mut k = from;
        while k < self.tokens.len() {
            match self.tokens[k].kind {
                TokenKind::Punct(b';') => return k,
                TokenKind::Close(_) => return k,
                TokenKind::Open(delim) => {
                    let Some(close) = self.closes[k] else {
                        return k;
                    };
                    if delim == Delim::Brace && !value_item {
                        return close;
                    }
                    k = close + 1;
                }
                _ => k += 1,
            }
        }
        self.tokens.len() - 1
    }
}
