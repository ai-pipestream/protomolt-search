//! The recursive-descent parser, CEL precedence: `||` < `&&` < relation <
//! unary < member. This file is the shared machinery and the predicate
//! grammar.

use super::CelError;

use super::ast::{Ast, RelOp};
use super::lex::Tok;
use super::refuse;

/// Deepest nesting the parser follows. A parenthesis, `!`, unary minus,
/// list, argument list, map key or ternary else-branch opens a level;
/// the parser recurses once per level, and this count is what stops it.
/// The rules that loop instead of recursing (chained arithmetic and
/// comparisons, a method call on a result) stack one node per operator
/// on what precedes it, and stop once the tree under the next node is
/// already that many nodes high.
///
/// Neither count is the height of the parsed tree. Each level can hold
/// a node per precedence rule, seven in the value grammar, so a tree
/// can stand several times this tall. The passes over it stay within
/// the stack because their frames are small or they stop at their own
/// caps, which the tests measure at this ceiling.
///
/// It is twice [`crate::filter::MAX_DEPTH`], the levels a compiled tree
/// may hold: room for a bracket and a negation at each.
pub const MAX_NESTING: usize = 64;

pub(super) struct Parser {
    toks: Vec<Tok>,
    pub(super) pos: usize,
    /// Value mode (`compile_value`): arithmetic is grammar, not a
    /// refusal, and parenthesized subterms re-enter the VALUE grammar.
    value_mode: bool,
    /// Levels open around the token being read.
    depth: usize,
}

fn too_deep() -> CelError {
    refuse(format!(
        "the expression nests deeper than {MAX_NESTING} levels"
    ))
}

impl Parser {
    pub(super) fn new(toks: Vec<Tok>, value_mode: bool) -> Self {
        Self {
            toks,
            pos: 0,
            value_mode,
            depth: 0,
        }
    }

    /// Runs `parse` one level down. Every rule that can reach itself
    /// again does so through here, which is what stops the recursion.
    pub(super) fn nested(
        &mut self,
        parse: fn(&mut Self) -> Result<Ast, CelError>,
    ) -> Result<Ast, CelError> {
        if self.depth == MAX_NESTING {
            return Err(too_deep());
        }
        self.depth += 1;
        let parsed = parse(self);
        self.depth -= 1;
        parsed
    }

    /// Refuses to stack a node on an `operand` that already nests as
    /// deep as the ceiling. The rules that loop take what they have
    /// parsed so far as their left operand without recursing, so
    /// nothing else limits how tall a run of operators grows.
    pub(super) fn room_above(&self, operand: &Ast) -> Result<(), CelError> {
        if operand.nesting() >= MAX_NESTING {
            return Err(too_deep());
        }
        Ok(())
    }

    pub(super) fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.pos).cloned();
        if t.is_some() {
            self.pos += 1;
        }
        t
    }

    pub(super) fn eat(&mut self, t: &Tok) -> bool {
        if self.peek() == Some(t) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    pub(super) fn expect(&mut self, t: Tok, what: &str) -> Result<(), CelError> {
        if self.eat(&t) {
            Ok(())
        } else {
            Err(refuse(format!(
                "expected {what}, found {}",
                self.describe_here()
            )))
        }
    }

    pub(super) fn expect_end(&self) -> Result<(), CelError> {
        if self.pos == self.toks.len() {
            Ok(())
        } else {
            Err(refuse(format!(
                "trailing input after the expression: {}",
                self.describe_here()
            )))
        }
    }

    fn describe_here(&self) -> String {
        match self.peek() {
            None => "end of input".to_string(),
            Some(t) => format!("{t:?}"),
        }
    }

    /// Subexpression entry for parentheses and call arguments: the
    /// grammar re-entered matches the front-end that is parsing.
    fn expr_any(&mut self) -> Result<Ast, CelError> {
        if self.value_mode {
            self.value_expr()
        } else {
            self.expr()
        }
    }

    /// Top level: an `or`, then the refusals for what CEL would allow
    /// next but predicates cannot hold.
    pub(super) fn expr(&mut self) -> Result<Ast, CelError> {
        let e = self.or()?;
        if self.peek() == Some(&Tok::Question) {
            return Err(refuse(
                "the ternary (`_ ? _ : _`) does not compile to an index predicate; \
                 write the two branches as `(cond && a) || (!cond && b)`",
            ));
        }
        Ok(e)
    }

    fn or(&mut self) -> Result<Ast, CelError> {
        let first = self.and()?;
        if self.peek() != Some(&Tok::OrOr) {
            return Ok(first);
        }
        let mut children = vec![first];
        while self.eat(&Tok::OrOr) {
            children.push(self.and()?);
        }
        Ok(Ast::Or(children))
    }

    fn and(&mut self) -> Result<Ast, CelError> {
        let first = self.relation()?;
        if self.peek() != Some(&Tok::AndAnd) {
            return Ok(first);
        }
        let mut children = vec![first];
        while self.eat(&Tok::AndAnd) {
            children.push(self.relation()?);
        }
        Ok(Ast::And(children))
    }

    /// One (non-associative) relation, or a bare unary. Arithmetic
    /// operators are recognized here purely to refuse them by name.
    fn relation(&mut self) -> Result<Ast, CelError> {
        let lhs = self.unary()?;
        self.refuse_arithmetic()?;
        let op = match self.peek() {
            Some(Tok::EqEq) => RelOp::Eq,
            Some(Tok::NotEq) => RelOp::Ne,
            Some(Tok::Lt) => RelOp::Lt,
            Some(Tok::Le) => RelOp::Le,
            Some(Tok::Gt) => RelOp::Gt,
            Some(Tok::Ge) => RelOp::Ge,
            Some(Tok::In) => RelOp::In,
            _ => return Ok(lhs),
        };
        self.pos += 1;
        let rhs = self.unary()?;
        self.refuse_arithmetic()?;
        Ok(Ast::Rel(Box::new(lhs), op, Box::new(rhs)))
    }

    fn refuse_arithmetic(&self) -> Result<(), CelError> {
        let sym = match self.peek() {
            Some(Tok::Plus) => "+",
            Some(Tok::Minus) => "-",
            Some(Tok::Star) => "*",
            Some(Tok::Slash) => "/",
            Some(Tok::Percent) => "%",
            _ => return Ok(()),
        };
        Err(refuse(format!(
            "arithmetic (`{sym}`) does not compile to an index predicate; precompute \
             the value and compare the column against the constant"
        )))
    }

    fn unary(&mut self) -> Result<Ast, CelError> {
        if self.eat(&Tok::Bang) {
            return Ok(Ast::Not(Box::new(self.nested(Self::unary)?)));
        }
        if self.eat(&Tok::Minus) {
            // Unary minus folds into a numeric literal and nothing
            // else — negating a column is arithmetic.
            return match self.nested(Self::unary)? {
                Ast::Int(v) => Ok(Ast::Int(-v)),
                Ast::Uint(_) => Err(refuse("unary minus is not defined for uint literals")),
                Ast::Float(v) => Ok(Ast::Float(-v)),
                _ => Err(refuse(
                    "unary minus on a non-literal; negating a column is arithmetic, \
                     which does not compile",
                )),
            };
        }
        self.member()
    }

    /// Member access: dotted selection folds into the column name
    /// (dots are just characters in this engine's flat column
    /// namespace); bracket indexing is map access and needs a string
    /// literal key.
    pub(super) fn member(&mut self) -> Result<Ast, CelError> {
        let mut e = self.primary()?;
        loop {
            if self.eat(&Tok::Dot) {
                let field = match self.next() {
                    Some(Tok::Ident(name)) => name,
                    _ => return Err(refuse("expected an identifier after `.`")),
                };
                // CEL method-call syntax (`col.matches(...)`): parse it
                // so the refusal can name the METHOD, not the syntax.
                if self.eat(&Tok::LParen) {
                    self.room_above(&e)?;
                    let mut args = vec![e];
                    self.arguments(&mut args)?;
                    e = Ast::Call(field, args);
                    continue;
                }
                match e {
                    Ast::Ident(base) => e = Ast::Ident(format!("{base}.{field}")),
                    _ => {
                        return Err(refuse(
                            "field selection on a non-column; map values are strings \
                             or numbers, not structures",
                        ));
                    }
                }
            } else if self.eat(&Tok::LBracket) {
                let key = self.nested(Self::expr_any)?;
                self.expect(Tok::RBracket, "`]`")?;
                match (&e, key) {
                    (Ast::Ident(col), Ast::Str(k)) => e = Ast::MapAccess(col.clone(), k),
                    (Ast::Ident(col), _) => {
                        return Err(refuse(format!(
                            "map access on {col:?} needs a string literal key; computed \
                             keys do not compile"
                        )));
                    }
                    _ => {
                        return Err(refuse(
                            "indexing a non-column; only `column[\"key\"]` compiles",
                        ));
                    }
                }
            } else {
                return Ok(e);
            }
        }
    }

    /// The arguments of a call whose `(` is consumed, through its `)`.
    fn arguments(&mut self, args: &mut Vec<Ast>) -> Result<(), CelError> {
        if self.peek() != Some(&Tok::RParen) {
            loop {
                args.push(self.nested(Self::expr_any)?);
                if !self.eat(&Tok::Comma) {
                    break;
                }
            }
        }
        self.expect(Tok::RParen, "`)`")
    }

    fn primary(&mut self) -> Result<Ast, CelError> {
        match self.next() {
            Some(Tok::LParen) => {
                let e = self.nested(Self::expr_any)?;
                self.expect(Tok::RParen, "`)`")?;
                Ok(e)
            }
            Some(Tok::LBracket) => {
                let mut items = Vec::new();
                if self.peek() != Some(&Tok::RBracket) {
                    loop {
                        items.push(self.nested(Self::unary)?);
                        if !self.eat(&Tok::Comma) {
                            break;
                        }
                    }
                }
                self.expect(Tok::RBracket, "`]`")?;
                Ok(Ast::List(items))
            }
            Some(Tok::Ident(name)) => {
                if self.eat(&Tok::LParen) {
                    let mut args = Vec::new();
                    self.arguments(&mut args)?;
                    Ok(Ast::Call(name, args))
                } else {
                    Ok(Ast::Ident(name))
                }
            }
            Some(Tok::Int(v)) => Ok(Ast::Int(v)),
            Some(Tok::Uint(v)) => Ok(Ast::Uint(v)),
            Some(Tok::Float(v)) => Ok(Ast::Float(v)),
            Some(Tok::Str(v)) => Ok(Ast::Str(v)),
            Some(other) => Err(refuse(format!(
                "unexpected token {other:?} where a value was expected"
            ))),
            None => Err(refuse("unexpected end of input")),
        }
    }
}
