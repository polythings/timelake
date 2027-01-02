//! SQL text split into statements: DataFusion's, and Timelake's own about rollups
//! (`CREATE`, `DROP` and `REFRESH MATERIALIZED ROLLUP`, spec 27).

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::common::TableReference;
use datafusion::logical_expr::AggregateUDF;
use datafusion::sql::parser::{DFParserBuilder, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{Distinct, Expr, GroupByExpr, Select, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::Dialect;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};

use super::asof;
use super::depth::{self, MaxDepth};
use super::distinct_from;
use crate::error::{Error, Result};

/// One SQL statement, as [`Session::parse`](super::Session::parse) splits a script.
#[derive(Clone, Debug)]
pub enum Statement {
    /// A statement DataFusion plans: queries, `SET`, `SHOW`, `EXPLAIN` and the rest.
    Sql(Arc<DfStatement>),
    /// A statement about a rollup.
    Rollup(RollupStatement),
}

/// `WITH` options: key and value.
pub(crate) type Options = Vec<(String, String)>;

/// `CREATE`, `DROP` or `REFRESH MATERIALIZED ROLLUP`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RollupStatement {
    /// `CREATE MATERIALIZED ROLLUP [IF NOT EXISTS] <name> AS <query> [WITH (<key> = <value>, …)] [WITH [NO] DATA]`
    Create {
        /// The rollup table's name.
        name: TableReference,
        /// The `SELECT … GROUP BY …` that defines it.
        query: String,
        /// The `WITH` options: settings of the rollup table.
        options: Options,
        /// Do nothing if a table of that name exists, unless it is this rollup and its creation isn't finished.
        if_not_exists: bool,
        /// Compute it now. With `false`, only define it: maintenance computes it, within its limits.
        with_data: bool,
    },
    /// `DROP MATERIALIZED ROLLUP [IF EXISTS] <name>`
    Drop {
        /// The rollup table's name.
        name: TableReference,
        /// Do nothing if it doesn't exist.
        if_exists: bool,
    },
    /// `REFRESH MATERIALIZED ROLLUP <name>`: bring it up to date now.
    Refresh {
        /// The rollup table's name.
        name: TableReference,
    },
}

/// Whether `statement` groups or aggregates rows, given the aggregate functions there are. Only such a query can be
/// answered from a rollup. `true` when in doubt.
pub(super) fn aggregates(statement: &DfStatement, functions: &HashMap<String, Arc<AggregateUDF>>) -> bool {
    match statement {
        DfStatement::Statement(s) => s.visit(&mut FindAggregate(functions)).is_break(),
        DfStatement::Explain(e) => aggregates(&e.statement, functions),
        _ => true,
    }
}

/// Stops at the first aggregate.
struct FindAggregate<'a>(&'a HashMap<String, Arc<AggregateUDF>>);

impl Visitor for FindAggregate<'_> {
    type Break = ();

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        let grouped = !matches!(&select.group_by, GroupByExpr::Expressions(by, _) if by.is_empty());
        let distinct = matches!(select.distinct, Some(Distinct::Distinct | Distinct::On(_)));
        if grouped || distinct { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        let Expr::Function(f) = e else { return ControlFlow::Continue(()) };
        let name = f.name.0.last().and_then(|part| part.as_ident()).map(|i| i.value.to_ascii_lowercase());
        let aggregate = name.is_none_or(|n| self.0.contains_key(&n));
        if aggregate { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    }
}

/// The one item of `items`, if there is exactly one.
pub(super) fn only<T>(items: impl IntoIterator<Item = T>) -> Option<T> {
    let mut items = items.into_iter();
    let first = items.next()?;
    items.next().is_none().then_some(first)
}

pub(super) fn tokens(sql: &str, dialect: &dyn Dialect) -> Result<Vec<TokenWithSpan>> {
    Tokenizer::new(dialect, sql).tokenize_with_location().map_err(|e| Error::invalid(e.to_string()))
}

/// Splits `sql` into statements at semicolons outside literals and comments. An error if one is deeper than `max_depth`.
pub(super) fn parse(
    sql: &str,
    dialect: &dyn Dialect,
    recursion_limit: usize,
    max_depth: MaxDepth,
) -> Result<Vec<Statement>> {
    let tokens = tokens(sql, dialect)?;
    let offsets = LineOffsets::new(sql);
    let mut out = vec![];
    for piece in tokens.split(|t| t.token == Token::SemiColon) {
        let words: Vec<&TokenWithSpan> = piece.iter().filter(|t| !matches!(t.token, Token::Whitespace(_))).collect();
        let (Some(first), Some(last)) = (words.first(), words.last()) else { continue };
        if is_rollup_statement(&words) {
            out.push(Statement::Rollup(rollup_statement(sql, &offsets, &words)?));
            continue;
        }
        let text = &sql[offsets.at(first.span.start)..offsets.at(last.span.end)];
        let tokens = self::tokens(text, dialect)?;
        let tokens = asof::with_match_conditions(tokens).map_err(Error::invalid)?;
        let has_distinct_from = distinct_from::is_in(&tokens);
        let statement = depth::parsing(max_depth.check_tokens(&tokens)?, || {
            let mut parser =
                DFParserBuilder::new(tokens).with_dialect(dialect).with_recursion_limit(recursion_limit).build()?;
            let Some(mut statement) = only(parser.parse_statements()?) else {
                return Err(Error::invalid(format!("can't parse {text:?} as one statement")));
            };
            if has_distinct_from {
                distinct_from::regroup_statement(&mut statement);
            }
            depth::balance(&mut statement);
            max_depth.check_statement(&statement)?;
            asof::rewrite_statement(&mut statement).map_err(Error::invalid)?;
            Ok(Statement::Sql(Arc::new(statement)))
        });
        out.push(statement?);
    }
    Ok(out)
}

/// Byte offsets of the tokenizer's line and column locations.
struct LineOffsets<'a> {
    sql: &'a str,
    starts: Vec<usize>,
}

impl<'a> LineOffsets<'a> {
    fn new(sql: &'a str) -> Self {
        let starts = std::iter::once(0).chain(sql.match_indices('\n').map(|(i, _)| i + 1)).collect();
        Self { sql, starts }
    }

    /// The byte offset of a location (line and column count from 1; columns in characters).
    fn at(&self, l: Location) -> usize {
        let line = usize::try_from(l.line).unwrap_or(usize::MAX).saturating_sub(1);
        let Some(&start) = self.starts.get(line) else { return self.sql.len() };
        let column = usize::try_from(l.column).unwrap_or(usize::MAX).saturating_sub(1);
        self.sql[start..].char_indices().nth(column).map_or(self.sql.len(), |(i, _)| start + i)
    }
}

/// Whether `t` is `word` in any case, and without quotes.
pub(super) fn is_word(t: &TokenWithSpan, word: &str) -> bool {
    matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word))
}

fn is_rollup_statement(words: &[&TokenWithSpan]) -> bool {
    words.len() >= 3
        && ["CREATE", "DROP", "REFRESH"].iter().any(|w| is_word(words[0], w))
        && is_word(words[1], "MATERIALIZED")
        && is_word(words[2], "ROLLUP")
}

/// A cursor over a statement's tokens, without whitespace.
struct Words<'a, 'b> {
    words: &'b [&'a TokenWithSpan],
    at: usize,
}

impl<'a> Words<'a, '_> {
    fn peek(&self) -> Option<&'a TokenWithSpan> {
        self.words.get(self.at).copied()
    }

    fn next(&mut self) -> Option<&'a TokenWithSpan> {
        let t = self.peek();
        self.at += 1;
        t
    }

    /// Consumes `words` if they come next.
    fn keywords(&mut self, words: &[&str]) -> bool {
        let matched = words.iter().enumerate().all(|(i, w)| self.words.get(self.at + i).is_some_and(|t| is_word(t, w)));
        if matched {
            self.at += words.len();
        }
        matched
    }

    /// A table name: `table`, `namespace.table` or `catalog.namespace.table`, each part a plain or
    /// quoted identifier.
    fn table_name(&mut self) -> Result<TableReference> {
        let mut parts = vec![];
        loop {
            match self.next().map(|t| &t.token) {
                Some(Token::Word(w)) => parts.push(w.value.clone()),
                other => return Err(Error::invalid(format!("expected a table name, found {other:?}"))),
            }
            if self.peek().map(|t| &t.token) != Some(&Token::Period) {
                break;
            }
            self.at += 1;
        }
        Ok(match parts.as_slice() {
            [table] => TableReference::bare(table.as_str()),
            [namespace, table] => TableReference::partial(namespace.as_str(), table.as_str()),
            [catalog, namespace, table] => TableReference::full(catalog.as_str(), namespace.as_str(), table.as_str()),
            _ => return Err(Error::invalid(format!("{} isn't a table name", parts.join(".")))),
        })
    }

    fn end(&self, statement: &str) -> Result<()> {
        match self.peek() {
            None => Ok(()),
            Some(t) => Err(Error::invalid(format!("unexpected {} after {statement}", t.token))),
        }
    }
}

fn rollup_statement(sql: &str, offsets: &LineOffsets<'_>, words: &[&TokenWithSpan]) -> Result<RollupStatement> {
    let mut w = Words { words, at: 3 };
    if is_word(words[0], "DROP") {
        let if_exists = w.keywords(&["IF", "EXISTS"]);
        let name = w.table_name()?;
        w.end("DROP MATERIALIZED ROLLUP <name>")?;
        return Ok(RollupStatement::Drop { name, if_exists });
    }
    if is_word(words[0], "REFRESH") {
        let name = w.table_name()?;
        w.end("REFRESH MATERIALIZED ROLLUP <name>")?;
        return Ok(RollupStatement::Refresh { name });
    }
    let if_not_exists = w.keywords(&["IF", "NOT", "EXISTS"]);
    let name = w.table_name()?;
    if !w.keywords(&["AS"]) {
        return Err(Error::invalid("expected AS <query> after CREATE MATERIALIZED ROLLUP <name>"));
    }
    let query_words = &words[w.at..];
    let (query_words, with_data) = without_data(query_words);
    let (query_words, options) = match with_options(query_words)? {
        Some((at, options)) => (&query_words[..at], options),
        None => (query_words, vec![]),
    };
    let (Some(first), Some(last)) = (query_words.first(), query_words.last()) else {
        return Err(Error::invalid("CREATE MATERIALIZED ROLLUP needs a query after AS"));
    };
    let query = sql[offsets.at(first.span.start)..offsets.at(last.span.end)].to_string();
    Ok(RollupStatement::Create { name, query, options, if_not_exists, with_data })
}

/// `words` without a `WITH DATA` or `WITH NO DATA` at the end, and whether it is to have data, as it does without either.
fn without_data<'a, 'b>(words: &'a [&'b TokenWithSpan]) -> (&'a [&'b TokenWithSpan], bool) {
    let ends = |with: &[&str]| {
        let rest = words.len().checked_sub(with.len())?;
        words[rest..].iter().zip(with).all(|(word, with)| is_word(word, with)).then(|| &words[..rest])
    };
    match (ends(&["WITH", "NO", "DATA"]), ends(&["WITH", "DATA"])) {
        (Some(rest), _) => (rest, false),
        (None, rest) => (rest.unwrap_or(words), true),
    }
}

/// A trailing `WITH (key = value, …)`: where it starts, and the options.
fn with_options(words: &[&TokenWithSpan]) -> Result<Option<(usize, Options)>> {
    if words.last().map(|t| &t.token) != Some(&Token::RParen) {
        return Ok(None);
    }
    let mut depth = 0;
    let mut open = None;
    for (i, t) in words.iter().enumerate().rev() {
        match t.token {
            Token::RParen => depth += 1,
            Token::LParen => {
                depth -= 1;
                if depth == 0 {
                    open = Some(i);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(open) = open.filter(|&i| i > 0 && is_word(words[i - 1], "WITH")) else { return Ok(None) };
    let mut options = vec![];
    let inner = &words[open + 1..words.len() - 1];
    for option in inner.split(|t| t.token == Token::Comma) {
        let [key, eq, value] = option else {
            return Err(Error::invalid("WITH options are key = value, separated by commas"));
        };
        let key = match &key.token {
            Token::Word(w) => w.value.clone(),
            Token::SingleQuotedString(s) => s.clone(),
            other => return Err(Error::invalid(format!("expected an option name, found {other}"))),
        };
        if eq.token != Token::Eq {
            return Err(Error::invalid(format!("expected = after {key}")));
        }
        let value = match &value.token {
            Token::SingleQuotedString(s) => s.clone(),
            Token::Number(n, _) => n.clone(),
            Token::Word(w) => w.value.clone(),
            other => return Err(Error::invalid(format!("expected a value for {key}, found {other}"))),
        };
        options.push((key, value));
    }
    Ok(Some((open - 1, options)))
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::GenericDialect;

    use super::*;

    fn parse(sql: &str) -> Vec<Statement> {
        super::parse(sql, &GenericDialect {}, 50, MaxDepth(50)).unwrap()
    }

    #[test]
    fn scripts_split_outside_literals_and_comments() {
        let statements = parse("SELECT 'a;b'; -- c;d\nSELECT 2;;\n  SELECT 'é' ;");
        assert_eq!(statements.len(), 3);
        assert!(statements.iter().all(|s| matches!(s, Statement::Sql(_))));
    }

    #[test]
    fn rollup_statements() {
        let sql = "select 1;\ncreate materialized rollup if not exists iot.r_1m as\n  SELECT device, time_bucket(INTERVAL '1 \
                   minute', time) AS b, avg(value) FROM iot.r GROUP BY 1, 2\nWITH (retention = '2y', \"refresh_interval\" \
                   = '5m', min_snapshots = 3);\nDROP MATERIALIZED ROLLUP IF EXISTS r_1m; refresh materialized rollup \
                   \"iot\".\"r_1m\"";
        let statements = parse(sql);
        let rollups: Vec<&RollupStatement> = statements
            .iter()
            .filter_map(|s| match s {
                Statement::Rollup(r) => Some(r),
                Statement::Sql(_) => None,
            })
            .collect();
        assert_eq!(
            rollups,
            [
                &RollupStatement::Create {
                    name: TableReference::partial("iot", "r_1m"),
                    query: "SELECT device, time_bucket(INTERVAL '1 minute', time) AS b, avg(value) FROM iot.r GROUP BY 1, 2"
                        .into(),
                    options: vec![
                        ("retention".into(), "2y".into()),
                        ("refresh_interval".into(), "5m".into()),
                        ("min_snapshots".into(), "3".into()),
                    ],
                    if_not_exists: true,
                    with_data: true,
                },
                &RollupStatement::Drop { name: TableReference::bare("r_1m"), if_exists: true },
                &RollupStatement::Refresh { name: TableReference::partial("iot", "r_1m") },
            ]
        );
        // Names are parsed once: a quoted part keeps its dots.
        let refresh = parse("REFRESH MATERIALIZED ROLLUP timelake.\"i.ot\".r_1m");
        let expected = RollupStatement::Refresh { name: TableReference::full("timelake", "i.ot", "r_1m") };
        assert!(matches!(&refresh[0], Statement::Rollup(r) if *r == expected));
        // A query ending in a parenthesis isn't taken for options.
        let create =
            parse("CREATE MATERIALIZED ROLLUP r AS SELECT max(v) FROM t GROUP BY date_bin(INTERVAL '1 h', ts)");
        assert!(matches!(&create[0], Statement::Rollup(RollupStatement::Create { options, .. }) if options.is_empty()));
        for (end, expected) in [
            ("", (0, true)),
            (" WITH DATA", (0, true)),
            (" with no data", (0, false)),
            (" WITH (retention = '1d') WITH NO DATA", (1, false)),
        ] {
            let create = parse(&format!("CREATE MATERIALIZED ROLLUP r AS SELECT max(v) FROM t GROUP BY f(ts){end}"));
            let Statement::Rollup(RollupStatement::Create { query, options, with_data, .. }) = &create[0] else {
                panic!("{create:?}");
            };
            assert_eq!((options.len(), *with_data), expected, "{end}");
            assert_eq!(query, "SELECT max(v) FROM t GROUP BY f(ts)");
        }
        for bad in
            ["CREATE MATERIALIZED ROLLUP r", "DROP MATERIALIZED ROLLUP r extra", "CREATE MATERIALIZED ROLLUP r AS"]
        {
            assert!(super::parse(bad, &GenericDialect {}, 50, MaxDepth(50)).is_err(), "{bad}");
        }
    }
}
