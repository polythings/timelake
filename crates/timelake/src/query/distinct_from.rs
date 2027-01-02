//! `IS DISTINCT FROM` beside `AND` and `OR` ([#810](https://github.com/polythings/timelake/issues/810)).
//!
//! sqlparser 0.62, which DataFusion 55 parses with, takes all that follows `IS [NOT] DISTINCT FROM` for its right side:
//! `a IS DISTINCT FROM b OR c` is read as `a IS DISTINCT FROM (b OR c)`. With boolean columns that gave other rows, without an
//! error. In PostgreSQL and DuckDB it is `(a IS DISTINCT FROM b) OR c`.
//!
//! Brackets in the text are an expression of their own in the parsed statement. So an `OR` directly on the right of an operator
//! that binds tighter can only come from this, and [`regroup`] puts it above that operator. In `x AND a IS DISTINCT FROM b OR c`
//! it goes above the `AND` too.
//!
//! sqlparser 0.63 reads them right. The test `the_parser_needs_this` fails with it. Then this file can go.

use std::convert::Infallible;
use std::mem;
use std::ops::ControlFlow;

use datafusion::sql::parser::{CopyToSource, CopyToStatement, Statement};
use datafusion::sql::sqlparser::ast::{BinaryOperator, Expr, UnaryOperator, Value, VisitMut, VisitorMut};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan};

/// Whether `tokens` have a `DISTINCT FROM`, so that what is parsed from them needs [`regroup`].
pub(super) fn is_in(tokens: &[TokenWithSpan]) -> bool {
    let mut words = tokens.iter().filter(|t| !matches!(t.token, Token::Whitespace(_))).map(|t| match &t.token {
        Token::Word(word) => word.keyword,
        _ => Keyword::NoKeyword,
    });
    let mut last = Keyword::NoKeyword;
    words.any(|word| mem::replace(&mut last, word) == Keyword::DISTINCT && word == Keyword::FROM)
}

/// Gives each `IS [NOT] DISTINCT FROM` in `parsed` the right side that it has in SQL.
pub(super) fn regroup(parsed: &mut impl VisitMut) {
    let _ = parsed.visit(&mut Regroup);
}

/// Like [`regroup`], for a statement.
pub(super) fn regroup_statement(statement: &mut Statement) {
    match statement {
        Statement::Statement(statement) => regroup(statement),
        Statement::CopyTo(CopyToStatement { source: CopyToSource::Query(query), .. }) => regroup(query),
        Statement::Explain(explain) => regroup_statement(&mut explain.statement),
        _ => {}
    }
}

struct Regroup;

impl VisitorMut for Regroup {
    type Break = Infallible;

    /// The operands of `e` are right by then.
    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Infallible> {
        let Some((binds, right)) = last_operand(e) else { return ControlFlow::Continue(()) };
        // `right` is `(b AND c) OR d`, say, and starts with `b`. The first operator after it that `binds` ends before is the
        // `AND`. So `e` only has `b`, and the rest is above it.
        let starts = std::iter::successors(Some(&*right), |e| first_operand(e));
        let Some(operators) = starts.enumerate().filter(|(_, e)| ends_before(e, binds)).map(|(i, _)| i + 1).last()
        else {
            return ControlFlow::Continue(());
        };
        let mut above = mem::replace(right, nothing());
        let mut first = &mut above;
        for _ in 0..operators {
            first = first_operand_mut(first).expect("it has as many");
        }
        mem::swap(right, first);
        mem::swap(e, first);
        *e = above;
        ControlFlow::Continue(())
    }
}

fn nothing() -> Expr {
    Expr::Value(Value::Null.with_empty_span())
}

/// How tightly operators bind, loosest first. Those that bind tighter than `IS` are one here.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Binds {
    Or,
    And,
    Not,
    Is,
    Tighter,
}

fn binds(operator: &BinaryOperator) -> Binds {
    match operator {
        BinaryOperator::Or => Binds::Or,
        BinaryOperator::And => Binds::And,
        _ => Binds::Tighter,
    }
}

/// The operand that `e` ends with, if it can have taken too much.
fn last_operand(e: &mut Expr) -> Option<(Binds, &mut Expr)> {
    match e {
        Expr::BinaryOp { op, right, .. } => Some((binds(op), right)),
        Expr::UnaryOp { op: UnaryOperator::Not, expr } => Some((Binds::Not, expr)),
        Expr::IsDistinctFrom(_, right) | Expr::IsNotDistinctFrom(_, right) => Some((Binds::Is, right)),
        _ => None,
    }
}

/// Whether an operand of an operator that binds as `outer` says ends before the operator of `e`, which then is above it.
/// `IS` after `IS` starts from the left: `a IS DISTINCT FROM b IS NULL` is `(a IS DISTINCT FROM b) IS NULL`.
fn ends_before(e: &Expr, outer: Binds) -> bool {
    match e {
        // Equal ones start from the left, too.
        Expr::BinaryOp { op, .. } => binds(op) < outer || (binds(op) == outer && outer < Binds::Not),
        Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsNotTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotUnknown(_)
        | Expr::IsDistinctFrom(..)
        | Expr::IsNotDistinctFrom(..) => outer == Binds::Is,
        _ => false,
    }
}

/// The operand that `e` starts with, if an operator comes after it.
fn first_operand(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::BinaryOp { left: first, .. }
        | Expr::IsNull(first)
        | Expr::IsNotNull(first)
        | Expr::IsTrue(first)
        | Expr::IsNotTrue(first)
        | Expr::IsFalse(first)
        | Expr::IsNotFalse(first)
        | Expr::IsUnknown(first)
        | Expr::IsNotUnknown(first)
        | Expr::IsDistinctFrom(first, _)
        | Expr::IsNotDistinctFrom(first, _) => Some(first),
        _ => None,
    }
}

fn first_operand_mut(e: &mut Expr) -> Option<&mut Expr> {
    match e {
        Expr::BinaryOp { left: first, .. }
        | Expr::IsNull(first)
        | Expr::IsNotNull(first)
        | Expr::IsTrue(first)
        | Expr::IsNotTrue(first)
        | Expr::IsFalse(first)
        | Expr::IsNotFalse(first)
        | Expr::IsUnknown(first)
        | Expr::IsNotUnknown(first)
        | Expr::IsDistinctFrom(first, _)
        | Expr::IsNotDistinctFrom(first, _) => Some(first),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::parser::Parser;
    use datafusion::sql::sqlparser::tokenizer::Tokenizer;

    use super::*;

    fn parsed(sql: &str) -> (Expr, Vec<TokenWithSpan>) {
        let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize_with_location().unwrap();
        (Parser::new(&GenericDialect {}).with_tokens_with_locations(tokens.clone()).parse_expr().unwrap(), tokens)
    }

    fn regrouped(sql: &str) -> Expr {
        let (mut e, tokens) = parsed(sql);
        assert!(is_in(&tokens) || !sql.contains("DISTINCT FROM"));
        regroup(&mut e);
        e
    }

    /// What `sql` says, without its brackets.
    fn bracketed(sql: &str) -> Expr {
        struct Unnest;
        impl VisitorMut for Unnest {
            type Break = Infallible;

            fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Infallible> {
                if let Expr::Nested(inner) = e {
                    *e = mem::replace(inner, nothing());
                }
                ControlFlow::Continue(())
            }
        }
        let (mut e, _) = parsed(sql);
        let _ = e.visit(&mut Unnest);
        e
    }

    #[test]
    fn the_parser_needs_this() {
        let sql = "a IS DISTINCT FROM b OR c";
        assert_ne!(parsed(sql).0, regrouped(sql), "sqlparser reads this right itself");
    }

    #[test]
    fn the_right_side_ends_before_and_and_or() {
        for (sql, right) in [
            ("a IS DISTINCT FROM b OR c", "(a IS DISTINCT FROM b) OR c"),
            ("a IS NOT DISTINCT FROM b AND c OR d", "((a IS NOT DISTINCT FROM b) AND c) OR d"),
            ("x AND a IS DISTINCT FROM b OR c", "(x AND (a IS DISTINCT FROM b)) OR c"),
            ("NOT a IS DISTINCT FROM b AND c", "(NOT (a IS DISTINCT FROM b)) AND c"),
            (
                "a IS DISTINCT FROM b OR c IS DISTINCT FROM d AND e",
                "(a IS DISTINCT FROM b) OR ((c IS DISTINCT FROM d) AND e)",
            ),
            ("a IS DISTINCT FROM b IS NULL OR c", "((a IS DISTINCT FROM b) IS NULL) OR c"),
            ("a IS DISTINCT FROM b + 1 = c OR d", "(a IS DISTINCT FROM ((b + 1) = c)) OR d"),
            ("CASE WHEN a IS DISTINCT FROM b OR c THEN d END", "CASE WHEN (a IS DISTINCT FROM b) OR c THEN d END"),
        ] {
            assert_eq!(regrouped(sql), bracketed(right), "{sql}");
        }
    }

    #[test]
    fn brackets_stay() {
        for sql in
            ["a IS DISTINCT FROM (b OR c)", "x AND (a IS DISTINCT FROM b OR c)", "NOT (a IS DISTINCT FROM b) OR c"]
        {
            let brackets = sql.matches('(').count();
            assert_eq!(regrouped(sql).to_string().matches('(').count(), brackets, "{sql}");
        }
        assert_eq!(regrouped("a IS DISTINCT FROM (b OR c)"), parsed("a IS DISTINCT FROM (b OR c)").0);
    }

    /// The operators between two operands, with how tightly they bind.
    const BETWEEN: [(&str, u8); 5] =
        [("OR", 1), ("AND", 2), ("IS DISTINCT FROM", 4), ("IS NOT DISTINCT FROM", 4), ("=", 5)];

    /// Reads operands with an optional `NOT` before and `IS NULL` after them, and puts brackets around each operator.
    fn with_brackets(words: &mut std::iter::Peekable<std::vec::IntoIter<&str>>, above: u8) -> String {
        let mut left = match words.next().unwrap() {
            "NOT" => format!("(NOT {})", with_brackets(words, 3)),
            operand => operand.to_owned(),
        };
        while let Some(&word) = words.peek() {
            let binds = BETWEEN.iter().find(|(name, _)| *name == word).map_or(4, |(_, binds)| *binds);
            if binds <= above {
                break;
            }
            words.next();
            left = if word == "IS NULL" {
                format!("({left} IS NULL)")
            } else {
                format!("({left} {word} {})", with_brackets(words, binds))
            };
        }
        left
    }

    /// Every chain of four operands.
    #[test]
    fn all_short_chains_are_right() {
        let mut different = 0;
        for operators in 0..BETWEEN.len().pow(3) {
            for around in 0..1 << 8 {
                let mut words = vec![];
                for (i, operand) in ["a", "b", "c", "d"].into_iter().enumerate() {
                    if i > 0 {
                        words.push(
                            BETWEEN[operators / BETWEEN.len().pow(u32::try_from(i).unwrap() - 1) % BETWEEN.len()].0,
                        );
                    }
                    words.extend((around >> (2 * i) & 1 == 1).then_some("NOT"));
                    words.push(operand);
                    words.extend((around >> (2 * i + 1) & 1 == 1).then_some("IS NULL"));
                }
                let sql = words.join(" ");
                let right = with_brackets(&mut words.into_iter().peekable(), 0);
                assert_eq!(regrouped(&sql), bracketed(&right), "{sql} is {right}");
                different += usize::from(parsed(&sql).0 != bracketed(&right));
            }
        }
        assert!(different > 10_000, "the parser has only {different} wrong itself");
    }
}
