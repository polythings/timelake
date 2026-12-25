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

use std::convert::Infallible;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};
use datafusion::optimizer::{Analyzer, AnalyzerRule, Optimizer, OptimizerConfig, OptimizerRule};
use datafusion::sql::parser::{CopyToSource, Statement as DfStatement};
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, Query, Select, SetExpr, TableFactor, Visit, VisitMut};
use datafusion::sql::sqlparser::ast::{Visitor, VisitorMut};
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

    /// The steps of `statement`, or an error if there are too many for any plan: what each of them is shows only there.
    pub(super) fn check_statement(self, statement: &DfStatement) -> Result<usize> {
        let steps = statement_steps(statement);
        self.check(steps.div_ceil(PARTS), "the query").map(|()| steps)
    }

    /// The steps of the expression `e`, or an error if there are too many.
    pub(super) fn check_expression(self, e: &ast::Expr) -> Result<usize> {
        let mut steps = Path::default();
        let _ = e.visit(&mut steps);
        self.check(steps.deepest.steps, "the expression").map(|()| steps.deepest.steps)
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
        self.now = Depth { steps: self.now.steps + node.steps, parts: self.now.parts + node.parts };
        self.deepest.steps = self.deepest.steps.max(self.now.steps);
        self.deepest.parts = self.deepest.parts.max(self.now.parts);
    }

    /// Goes down so many steps, whatever they count.
    fn steps(&mut self, steps: usize) {
        self.down(Depth { steps, parts: 0 });
    }

    fn up(&mut self) {
        self.now = self.above.pop().unwrap_or_default();
    }
}

fn statement_steps(statement: &DfStatement) -> usize {
    let (mut steps, mut statement) = (Path::default(), statement);
    while let DfStatement::Explain(explain) = statement {
        statement = &explain.statement;
    }
    let _ = match statement {
        DfStatement::Statement(statement) => statement.visit(&mut steps),
        DfStatement::CopyTo(copy) => match &copy.source {
            CopyToSource::Query(query) => query.visit(&mut steps),
            CopyToSource::Relation(_) => return 0,
        },
        DfStatement::CreateExternalTable(create) => create.columns.visit(&mut steps),
        DfStatement::Explain(_) | DfStatement::Reset(_) => return 0,
    };
    steps.deepest.steps
}

impl Visitor for Path {
    type Break = Infallible;

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Infallible> {
        self.steps(1 + set_operations(&query.body));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<Infallible> {
        self.up();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, _: &TableFactor) -> ControlFlow<Infallible> {
        self.steps(1);
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, _: &TableFactor) -> ControlFlow<Infallible> {
        self.up();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, _: &ast::Expr) -> ControlFlow<Infallible> {
        self.steps(1);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &ast::Expr) -> ControlFlow<Infallible> {
        self.up();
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
