//! The parsed shape both compilers work from, and its operators.

/// The parsed shape this compiler works from. Deliberately smaller
/// than CEL's: everything CEL can say that this cannot hold was
/// refused by name during parsing.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Ast {
    Or(Vec<Ast>),
    And(Vec<Ast>),
    Not(Box<Ast>),
    Rel(Box<Ast>, RelOp, Box<Ast>),
    /// A bare or dotted identifier chain (`court`, `meta.court`).
    Ident(String),
    /// `column["key"]` map access.
    MapAccess(String, String),
    /// A function call on bare identifiers/literals.
    Call(String, Vec<Ast>),
    Int(i128),
    Uint(u64),
    Float(f64),
    Str(String),
    List(Vec<Ast>),
    /// Value mode only: binary arithmetic.
    Arith(Box<Ast>, VOp, Box<Ast>),
    /// Value mode only: unary minus on a non-literal.
    Neg(Box<Ast>),
    /// Value mode only: the conditional `cond ? then : else`.
    Ternary(Box<Ast>, Box<Ast>, Box<Ast>),
}

impl Ast {
    /// Levels of nodes above this tree's deepest leaf: none for a leaf,
    /// one for each node on the way up to this one.
    pub(super) fn nesting(&self) -> usize {
        let below = match self {
            Ast::Ident(_)
            | Ast::MapAccess(..)
            | Ast::Int(_)
            | Ast::Uint(_)
            | Ast::Float(_)
            | Ast::Str(_) => return 0,
            Ast::Or(children)
            | Ast::And(children)
            | Ast::List(children)
            | Ast::Call(_, children) => children.iter().map(Ast::nesting).max().unwrap_or(0),
            Ast::Not(inner) | Ast::Neg(inner) => inner.nesting(),
            Ast::Rel(l, _, r) | Ast::Arith(l, _, r) => l.nesting().max(r.nesting()),
            Ast::Ternary(cond, then, otherwise) => {
                cond.nesting().max(then.nesting()).max(otherwise.nesting())
            }
        };
        below + 1
    }
}

/// Arithmetic operators, value mode only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum VOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

impl VOp {
    pub(super) fn name(self) -> &'static str {
        match self {
            VOp::Add => "+",
            VOp::Sub => "-",
            VOp::Mul => "*",
            VOp::Div => "/",
            VOp::Mod => "%",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
}

impl RelOp {
    /// The op with its sides swapped (`5 < year` is `year > 5`).
    pub(super) fn mirrored(self) -> RelOp {
        match self {
            RelOp::Lt => RelOp::Gt,
            RelOp::Le => RelOp::Ge,
            RelOp::Gt => RelOp::Lt,
            RelOp::Ge => RelOp::Le,
            other => other,
        }
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            RelOp::Eq => "==",
            RelOp::Ne => "!=",
            RelOp::Lt => "<",
            RelOp::Le => "<=",
            RelOp::Gt => ">",
            RelOp::Ge => ">=",
            RelOp::In => "in",
        }
    }
}
