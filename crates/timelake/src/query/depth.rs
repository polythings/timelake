//! A limit on how deep a query is, in its text and in its plan (spec 21).
//!
//! The parser limits what it reads by recursion, such as subqueries in subqueries. It reads a chain of operators in a
//! loop, though, and what comes out of `a + b + c + …` is a tree as deep as the chain is long. The plan is as deep as
//! there are joins, or views and common table expressions that read each other. Whatever clones, prints, or drops such a
//! tree takes stack for each level, and when a thread has none left, the whole process ends.
//!
//! So a statement is parsed and planned on a stack that is large enough for its length ([`parsing`], [`planning`]), and
//! refused if its plan has more levels than `max-query-depth`. DataFusion's rules that go down a plan by
//! themselves get a stack for that too ([`optimizer_rules`]), and so does the physical plan ([`physical_planning`]).
//! Running a plan takes the stack of whoever does it, some of it for each level. The limit is chosen for that.
//!
//! What looks for the levels here takes no stack for them: the visitors of the parser and of DataFusion go on with a new
//! stack when one is used up (DataFusion's feature `recursive_protection`, which is on by default).

use std::collections::HashMap;
use std::convert::Infallible;
use std::ops::{Add, ControlFlow};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};
use datafusion::optimizer::{Analyzer, AnalyzerRule, Optimizer, OptimizerConfig, OptimizerRule};
use datafusion::sql::parser::{CopyToSource, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, Ident, ObjectNamePart, Query, Select, SetExpr, TableFactor,
};
use datafusion::sql::sqlparser::ast::{Visit, VisitMut, Visitor, VisitorMut};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan};

use super::settings::session;
use super::statement::is_word;
use crate::error::{Error, Result};
use crate::property;

/// The default of `max-query-depth`: half of what runs with 2 MB of stack, since a query comes to a thread that has used
/// some of it. In a debug build, DataFusion takes 4 to 7 times as much for each level.
const DEFAULT_MAX_QUERY_DEPTH: u64 = if cfg!(debug_assertions) { 100 } else { 500 };
/// The stack that a statement of a few tokens or steps may need.
const STACK: usize = 256 << 10;
/// The stack that the parser and what it makes of a statement need for each operator or keyword.
const STACK_PER_OPERATOR: usize = 4 << 10;
/// The stack that planning needs for each step of a statement or a plan. In a debug build, `UNION` takes about half of this.
const STACK_PER_STEP: usize = 64 << 10;
/// A chain of more `OR`s than this is balanced. Shorter ones stay as they are.
const LONG_CHAIN: usize = 32;

/// What a level of the setting `max-query-depth` consists of. One operator in an expression is a level.
const PARTS: usize = 4;
/// The parts of a join, a `GROUP BY`, or a filter: running one in another takes about the stack of four operators.
const PLAN_NODE: usize = 4 * PARTS;
/// The parts of what the optimizer makes one step of, however many there are, such as `UNION`s of `UNION`s.
const FLATTENED: usize = 1;

/// Runs `work` with a stack of at least `bytes`: this thread's, if that much is left of it, or a new one.
fn with_stack<T>(bytes: usize, work: impl FnOnce() -> T) -> T {
    stacker::maybe_grow(bytes, bytes, work)
}

/// How many of `tokens` can make a tree deeper. Not the names, values, and commas, of which a statement can have millions
/// side by side.
pub(super) fn operators(tokens: &[TokenWithSpan]) -> usize {
    use Token::{Comma, LParen, Number, Period, RParen, SingleQuotedString, Whitespace, Word};
    let deepens = |t: &&TokenWithSpan| match &t.token {
        Word(word) => word.keyword != Keyword::NoKeyword,
        other => {
            !matches!(other, Whitespace(_) | Number(..) | SingleQuotedString(_) | Comma | Period | LParen | RParen)
        }
    };
    tokens.iter().filter(deepens).count()
}

/// Runs `work`, which parses a statement with so many [`operators`], with as much stack as it can need.
pub(super) fn parsing<T>(operators: usize, work: impl FnOnce() -> T) -> T {
    with_stack(operators.saturating_mul(STACK_PER_OPERATOR).saturating_add(STACK), work)
}

/// Runs `work`, which plans something with so many `steps` in each other, with as much stack as it can need.
pub(super) fn with_steps<T>(steps: usize, work: impl FnOnce() -> T) -> T {
    with_stack(steps.saturating_mul(STACK_PER_STEP).saturating_add(STACK), work)
}

/// Like [`with_steps`], for a future.
pub(super) async fn planning<T>(steps: usize, work: impl Future<Output = T>) -> T {
    // Boxed, or the future of every query has its size.
    let mut work = Box::pin(work);
    std::future::poll_fn(|context| with_steps(steps, || work.as_mut().poll(context))).await
}

/// Like [`planning`], for the physical plan of `plan`.
pub(super) async fn physical_planning<T>(plan: &LogicalPlan, work: impl Future<Output = DfResult<T>>) -> DfResult<T> {
    planning(plan_depth(plan)?.steps, work).await
}

/// Runs `work`, which goes down `plan` by recursion, with as much stack as it can need.
pub fn with_stack_for<T>(plan: &LogicalPlan, work: impl FnOnce() -> T) -> Result<T> {
    Ok(with_steps(plan_depth(plan)?.steps, work))
}

/// DataFusion's rules, with the stack that they need for the plan at hand.
pub(super) fn optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let with_stack = |rule: Arc<dyn OptimizerRule + Send + Sync>| -> Arc<dyn OptimizerRule + Send + Sync> {
        // DataFusion goes down the plan for the others, and sees to the stack.
        if rule.apply_order().is_none() { Arc::new(WithStack(rule)) } else { rule }
    };
    Optimizer::new().rules.into_iter().map(with_stack).collect()
}

/// A rule that goes down a plan by itself, one call for each node.
#[derive(Debug)]
struct WithStack(Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for WithStack {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
        let steps = plan_depth(&plan)?.steps;
        with_steps(steps, || self.0.rewrite(plan, config))
    }
}

/// The rules that make a plan ready for the optimizer: first [`CheckDepth`], then DataFusion's, which can make it deeper.
pub(super) fn analyzer_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    let check: Arc<dyn AnalyzerRule + Send + Sync> = Arc::new(CheckDepth);
    std::iter::once(check).chain(Analyzer::new().rules).collect()
}

/// Refuses plans that weren't made from SQL, too, before anything is done with them.
#[derive(Debug)]
struct CheckDepth;

impl AnalyzerRule for CheckDepth {
    fn name(&self) -> &'static str {
        "max_query_depth"
    }

    fn analyze(&self, plan: LogicalPlan, options: &ConfigOptions) -> DfResult<LogicalPlan> {
        MaxDepth::of(options).check_plan(&plan)?;
        Ok(plan)
    }
}

/// How deep a query may be, in levels: the setting `max-query-depth`.
#[derive(Clone, Copy, Debug)]
pub(super) struct MaxDepth(pub usize);

impl MaxDepth {
    /// What the settings of a session say. Without a limit for 0.
    pub(super) fn of(options: &ConfigOptions) -> Self {
        let levels = session::<u64>(options, property::MAX_QUERY_DEPTH).unwrap_or(DEFAULT_MAX_QUERY_DEPTH);
        Self(usize::try_from(levels).ok().filter(|&levels| levels > 0).unwrap_or(usize::MAX))
    }

    /// An error if `what` has more levels.
    fn check(self, levels: usize, what: &str) -> Result<()> {
        if levels <= self.0 {
            return Ok(());
        }
        Err(Error::LimitExceeded(format!(
            "{what} is at least {levels} levels deep, more than timelake.max_query_depth, {}. Each operator of a chain \
             such as a + b + c is a level. A join, a GROUP BY, or a filter on the result of another one is four",
            self.0
        )))
    }

    /// An error if the parser would go deeper into `tokens` without counting it.
    pub(super) fn check_tokens(self, tokens: &[TokenWithSpan]) -> Result<()> {
        self.check(nesting(tokens), "the query")
    }

    /// The steps of `statement`, or an error if its plan would have too many levels, as far as the text shows it. So what is much
    /// too deep isn't planned, which can take minutes.
    pub(super) fn check_statement(self, statement: &DfStatement) -> Result<usize> {
        let depth = statement_depth(statement);
        // A column by itself is no operator, as in the plan.
        self.check(depth.parts.saturating_sub(1).div_ceil(PARTS), "the query").map(|()| depth.steps)
    }

    /// The steps of the expression `e`, or an error if there are too many.
    pub(super) fn check_expression(self, e: &ast::Expr) -> Result<usize> {
        let mut path = StatementPath::default();
        let _ = e.visit(&mut path);
        let steps = path.path.deepest.steps;
        self.check(steps, "the expression").map(|()| steps)
    }

    /// An error if `plan` has too many levels.
    pub(super) fn check_plan(self, plan: &LogicalPlan) -> Result<()> {
        self.check(plan_depth(plan)?.parts.div_ceil(PARTS), "the plan of the query")
    }
}

/// How deep the parser goes into `tokens`, as far as its own limit doesn't count that: `EXPLAIN EXPLAIN …`, types of types
/// such as `INT[][]` and `ARRAY<ARRAY<INT>>`, and the parentheses in a pattern of `MATCH_RECOGNIZE`.
fn nesting(tokens: &[TokenWithSpan]) -> usize {
    let (mut open, mut suffixes, mut explains, mut deepest) = (0_usize, 0, 0, 0);
    let mut before: Option<&TokenWithSpan> = None;
    for token in tokens.iter().filter(|t| !matches!(t.token, Token::Whitespace(_))) {
        let after = |what: &Token| before.is_some_and(|t| t.token == *what);
        match &token.token {
            Token::LBracket if after(&Token::RBracket) => (open, suffixes) = (open + 1, suffixes + 1),
            Token::LParen | Token::LBracket | Token::LBrace => (open, suffixes) = (open + 1, 0),
            Token::Lt if before.is_some_and(|t| ["ARRAY", "MAP", "STRUCT"].iter().any(|word| is_word(t, word))) => {
                open += 1;
            }
            Token::RParen | Token::RBracket | Token::RBrace => open = open.saturating_sub(1),
            Token::Word(_) if is_word(token, "EXPLAIN") => explains += 1,
            _ => {}
        }
        deepest = deepest.max(open + suffixes + explains);
        before = Some(token);
    }
    deepest
}

/// How many steps are in each other, and the [`PARTS`] of levels that they count.
#[derive(Clone, Copy, Debug, Default)]
struct Depth {
    steps: usize,
    parts: usize,
}

impl Add for Depth {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self { steps: self.steps + other.steps, parts: self.parts + other.parts }
    }
}

/// Adds up depths on the way down a tree and up again.
#[derive(Default)]
struct Path {
    now: Depth,
    deepest: Depth,
    /// What was above each of the nodes above this one.
    above: Vec<Depth>,
}

impl Path {
    fn down(&mut self, node: Depth) {
        self.above.push(self.now);
        self.now = self.now + node;
        self.has_below(Depth::default());
    }

    fn up(&mut self) {
        self.now = self.above.pop().unwrap_or_default();
    }

    /// Counts what is below here, without going there.
    fn has_below(&mut self, depth: Depth) {
        let Depth { steps, parts } = self.now + depth;
        self.deepest = Depth { steps: self.deepest.steps.max(steps), parts: self.deepest.parts.max(parts) };
    }
}

/// How deep `statement` is. The plan has at least these parts, and some of them only show there, such as those of a
/// `GROUP BY`.
fn statement_depth(statement: &DfStatement) -> Depth {
    let (mut path, mut statement) = (StatementPath::default(), statement);
    while let DfStatement::Explain(explain) = statement {
        statement = &explain.statement;
    }
    let _ = match statement {
        DfStatement::Statement(statement) => statement.visit(&mut path),
        DfStatement::CopyTo(copy) => match &copy.source {
            CopyToSource::Query(query) => query.visit(&mut path),
            CopyToSource::Relation(_) => ControlFlow::Continue(()),
        },
        DfStatement::CreateExternalTable(create) => create.columns.visit(&mut path),
        DfStatement::Explain(_) | DfStatement::Reset(_) => ControlFlow::Continue(()),
    };
    path.path.deepest
}

/// The nodes of a statement. A common table expression is below each place that reads it.
#[derive(Default)]
struct StatementPath {
    path: Path,
    /// The queries around this place.
    queries: Vec<Scope>,
}

/// What a query knows of its common table expressions.
struct Scope {
    /// The deepest that was found before this query.
    before: Depth,
    /// The names of those that come next, the first at the end.
    next: Vec<String>,
    known: HashMap<String, Depth>,
}

impl StatementPath {
    /// Goes down into what has `joins`: next to each other in the text, and in each other in the plan.
    fn joins(&mut self, joins: usize, parts: usize) {
        self.path.has_below(Depth { steps: joins, parts: joins * PLAN_NODE });
        self.path.down(Depth { steps: 1 + joins, parts });
    }
}

/// The name by which a query finds what is called `name`.
fn normalized(name: &Ident) -> String {
    if name.quote_style.is_some() { name.value.clone() } else { name.value.to_lowercase() }
}

impl Visitor for StatementPath {
    type Break = Infallible;

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Infallible> {
        let expressions = query.with.iter().flat_map(|with| &with.cte_tables);
        let next = expressions.rev().map(|cte| normalized(&cte.alias.name)).collect();
        let before = std::mem::replace(&mut self.path.deepest, self.path.now);
        self.queries.push(Scope { before, next, known: HashMap::new() });
        let operations = set_operations(&query.body);
        self.path.has_below(Depth { steps: 0, parts: operations * FLATTENED });
        self.path.down(Depth { steps: 1 + operations, parts: FLATTENED });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<Infallible> {
        self.path.up();
        let (above, below) = (self.path.now, self.path.deepest);
        if let Some(scope) = self.queries.pop() {
            self.path.deepest = scope.before;
            self.path.has_below(Depth { steps: below.steps - above.steps, parts: below.parts - above.parts });
        }
        // The common table expressions of a query are the first ones visited in it. Each gets an alias.
        if let Some(around) = self.queries.last_mut()
            && let Some(name) = around.next.pop()
        {
            let depth = Depth { steps: below.steps - above.steps, parts: below.parts - above.parts + FLATTENED };
            around.known.insert(name, depth);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Infallible> {
        // `FROM a, b` is a join, too.
        self.joins(select.from.iter().map(|t| 1 + t.joins.len()).sum::<usize>().saturating_sub(1), 0);
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _: &Select) -> ControlFlow<Infallible> {
        self.path.up();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<Infallible> {
        match table {
            TableFactor::Table { name, .. } => {
                if let [ObjectNamePart::Identifier(name)] = &name.0[..] {
                    let name = normalized(name);
                    let depth = self.queries.iter().rev().find_map(|query| query.known.get(&name));
                    self.path.has_below(depth.copied().unwrap_or_default());
                }
                self.joins(0, 0);
            }
            TableFactor::NestedJoin { table_with_joins, .. } => self.joins(table_with_joins.joins.len(), 0),
            // The query in it is what counts.
            TableFactor::Derived { .. } => self.joins(0, 0),
            _ => self.joins(0, FLATTENED),
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, _: &TableFactor) -> ControlFlow<Infallible> {
        self.path.up();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, _: &ast::Expr) -> ControlFlow<Infallible> {
        self.path.down(Depth { steps: 1, parts: 1 });
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &ast::Expr) -> ControlFlow<Infallible> {
        self.path.up();
        ControlFlow::Continue(())
    }
}

/// How many set operations are in each other in `body`. The visitor has no function for them.
fn set_operations(body: &SetExpr) -> usize {
    let (mut deepest, mut left_to_do) = (0, vec![(body, 0)]);
    while let Some((body, above)) = left_to_do.pop() {
        deepest = deepest.max(above);
        if let SetExpr::SetOperation { left, right, .. } = body {
            left_to_do.extend([(&**left, above + 1), (&**right, above + 1)]);
        }
    }
    deepest
}

/// How deep `plan` is, with the subqueries in it. Views and common table expressions are part of it, so those that read each
/// other are in each other here, unlike in the text.
///
/// It's this plan that counts, and not the one that runs: before there is that one, DataFusion copies, prints, and drops
/// this one, with the stack of whoever asks for the result.
fn plan_depth(plan: &LogicalPlan) -> DfResult<Depth> {
    let mut path = PlanPath::default();
    plan.visit_with_subqueries(&mut path)?;
    Ok(path.0.deepest)
}

/// The nodes of a plan, each with the deepest of its expressions. The optimizer puts those of one node into another.
#[derive(Default)]
struct PlanPath(Path);

impl<'n> TreeNodeVisitor<'n> for PlanPath {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: &'n LogicalPlan) -> DfResult<TreeNodeRecursion> {
        let mut expression = Depth::default();
        node.apply_expressions(|e| {
            let mut path = ExprPath::default();
            e.visit(&mut path)?;
            expression.steps = expression.steps.max(path.0.deepest.steps);
            // A column by itself is no operator.
            expression.parts = expression.parts.max(path.0.deepest.parts.saturating_sub(PARTS));
            Ok(TreeNodeRecursion::Continue)
        })?;
        self.0.down(Depth { steps: 1 + expression.steps, parts: parts(node) + expression.parts });
        Ok(TreeNodeRecursion::Continue)
    }

    fn f_up(&mut self, _: &'n LogicalPlan) -> DfResult<TreeNodeRecursion> {
        self.0.up();
        Ok(TreeNodeRecursion::Continue)
    }
}

/// What `node` counts, without its expressions.
fn parts(node: &LogicalPlan) -> usize {
    match node {
        LogicalPlan::Union(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Projection(_) => FLATTENED,
        LogicalPlan::Distinct(Distinct::All(input)) if matches!(**input, LogicalPlan::Union(_)) => FLATTENED,
        _ => PLAN_NODE,
    }
}

#[derive(Default)]
struct ExprPath(Path);

impl<'n> TreeNodeVisitor<'n> for ExprPath {
    type Node = Expr;

    fn f_down(&mut self, e: &'n Expr) -> DfResult<TreeNodeRecursion> {
        self.0.down(Depth { steps: 1, parts: if matches!(e, Expr::Alias(_)) { 0 } else { PARTS } });
        Ok(TreeNodeRecursion::Continue)
    }

    fn f_up(&mut self, _: &'n Expr) -> DfResult<TreeNodeRecursion> {
        self.0.up();
        Ok(TreeNodeRecursion::Continue)
    }
}

/// Makes long chains of `OR` in the conditions of `statement` a few levels deep: `(a OR b) OR (c OR d)` instead of
/// `((a OR b) OR c) OR d`. The order of the terms stays, and so does the result, also with nulls. Programs write a condition for
/// each of thousands of values.
pub(super) fn balance(statement: &mut DfStatement) {
    let mut statement = statement;
    while let DfStatement::Explain(explain) = statement {
        statement = &mut explain.statement;
    }
    let _ = match statement {
        DfStatement::Statement(statement) => statement.visit(&mut Conditions),
        DfStatement::CopyTo(copy) => match &mut copy.source {
            CopyToSource::Query(query) => query.visit(&mut Conditions),
            CopyToSource::Relation(_) => return,
        },
        _ => return,
    };
}

/// Balances the conditions of each `SELECT`. Not what it selects: a column without a name has its text for one.
struct Conditions;

impl VisitorMut for Conditions {
    type Break = Infallible;

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Infallible> {
        [&mut select.selection, &mut select.having].into_iter().flatten().try_for_each(|e| e.visit(&mut LongChains))
    }
}

/// Like [`balance`], for a condition by itself.
pub(super) fn balance_condition(condition: &mut ast::Expr) {
    let _ = condition.visit(&mut LongChains);
}

struct LongChains;

impl VisitorMut for LongChains {
    type Break = Infallible;

    fn pre_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<Infallible> {
        if chain(e) > LONG_CHAIN {
            balance_chain(e);
        }
        ControlFlow::Continue(())
    }
}

/// How many `OR`s `e` is a chain of.
fn chain(e: &ast::Expr) -> usize {
    let (mut e, mut ors) = (e, 0);
    while let ast::Expr::BinaryOp { left, op: BinaryOperator::Or, .. } = e {
        (e, ors) = (left, ors + 1);
    }
    ors
}

fn balance_chain(e: &mut ast::Expr) {
    let nothing = || ast::Expr::Value(ast::Value::Null.with_empty_span());
    let (mut terms, mut chain) = (vec![], std::mem::replace(e, nothing()));
    loop {
        match chain {
            ast::Expr::BinaryOp { left, op: BinaryOperator::Or, right } => {
                terms.push(*right);
                chain = *left;
            }
            first => {
                terms.push(first);
                break;
            }
        }
    }
    terms.reverse();
    while terms.len() > 1 {
        let mut pairs = Vec::with_capacity(terms.len().div_ceil(2));
        let mut left_to_do = terms.into_iter();
        while let Some(left) = left_to_do.next() {
            pairs.push(match left_to_do.next() {
                Some(right) => {
                    ast::Expr::BinaryOp { left: Box::new(left), op: BinaryOperator::Or, right: Box::new(right) }
                }
                None => left,
            });
        }
        terms = pairs;
    }
    *e = terms.pop().unwrap_or_else(nothing);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::{Session, Statement};
    use crate::testing::faulty_lake;

    /// What is refused by its text alone would be refused by its plan, too, and common table expressions that read each other
    /// are in each other for both.
    #[tokio::test]
    async fn the_text_never_counts_more_than_the_plan() {
        let joins = |n: usize| (0..n).map(|i| format!(" JOIN t t{i} ON t{i}.a = t.a")).collect::<Vec<_>>().concat();
        let ctes = "WITH t AS (SELECT 1 AS a), c0 AS (SELECT a FROM t), c1 AS (SELECT a FROM c0), c2 AS (SELECT a FROM c1), \
                    \"C2\" AS (SELECT 1 AS a) ";
        let unions = ["SELECT a FROM t"; 9].join(" UNION ALL ");
        let (most, more) = (joins(3), joins(2));
        let session = Session::new(faulty_lake().0);
        for (query, exact) in [
            ("SELECT * FROM c2".to_owned(), true),
            ("SELECT * FROM (WITH c3 AS (SELECT * FROM c2) SELECT * FROM c3)".to_owned(), true),
            ("SELECT * FROM \"C2\"".to_owned(), true),
            ("SELECT * FROM C2, (c1 AS x CROSS JOIN c0 AS y)".to_owned(), false),
            ("SELECT (SELECT max(a) FROM c2) + 1".to_owned(), false),
            (format!("SELECT t.a FROM c2 AS t{most}"), false),
            (format!("SELECT a FROM t WHERE a IN (SELECT t.a FROM c1 AS t{more})"), false),
            (format!("{unions} UNION ALL SELECT t.a FROM c1 AS t{most}"), false),
            (format!("SELECT t.a FROM c1 AS t{more} UNION ALL {unions}"), false),
            (
                "SELECT a FROM c2 WHERE a = 1 AND a + a < 5 OR a IN (1, 2) GROUP BY a HAVING count(*) > 1".to_owned(),
                false,
            ),
        ] {
            let sql = format!("{ctes}{query}");
            let Statement::Sql(statement) = session.parse(&sql).unwrap().remove(0) else { panic!("{sql}") };
            let text = statement_depth(&statement).parts - 1;
            let plan = plan_depth(session.sql(&sql).await.unwrap().logical_plan()).unwrap().parts;
            assert!(text <= plan, "{sql}: {text} {plan}");
            // Of what the text doesn't show, there is the row that a `SELECT` without a table has.
            assert!(!exact || text + PLAN_NODE >= plan, "{sql}: {text} {plan}");
        }
    }
}
