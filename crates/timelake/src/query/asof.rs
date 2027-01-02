//! ASOF JOIN (spec 28): each left row with the right row of the same keys whose time is the
//! nearest at or before its own (or after, by the match condition), as Snowflake writes it, or as
//! DuckDB does (`ASOF [LEFT] JOIN r ON p.machine = r.machine AND p.time >= r.time`):
//!
//! ```sql
//! SELECT p.time, p.value AS pressure, s.value AS state
//! FROM readings p ASOF JOIN states s MATCH_CONDITION (p.time >= s.time) ON p.machine = s.machine
//! ```
//!
//! Snowflake's form and DuckDB's `ASOF LEFT JOIN` keep every left row, with nulls where no right row
//! matches; DuckDB's `ASOF JOIN` leaves those rows out. The match condition compares a
//! left time with a right time by `>=`, `>`, `<=` or `<`; the `ON` keys are equalities. Without
//! keys, all rows are one series.
//!
//! The parser reads Snowflake's form only, so [`with_match_conditions`] gives DuckDB's a
//! `MATCH_CONDITION` that says which form it was. The word `ASOF` always stays: a join that isn't
//! understood is an error, or DataFusion's own ASOF JOIN, and never an ordinary join. DataFusion has one since 56, which
//! isn't used yet ([#193](https://github.com/polythings/timelake/issues/193)): [`rewrite_statement`] turns one into a left or inner join whose condition carries the match
//! condition inside a marker function, [`AsofRule`] replaces that join with an [`AsofJoin`] node
//! before the optimizer runs, and [`AsofJoinExec`] runs it: the right side is collected and each
//! key's rows sorted by time, then each left row finds its match by binary search. On a day of the industrial benchmark's one-second readings (8.6 M rows) matched with
//! their machines' states: 0.23 s, against 0.36 s for the same answer from a union and
//! `forward_fill`, and 78 s as a range join.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock};

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, UInt32Array};
use arrow::compute::{cast, concat_batches, take};
use arrow::datatypes::{DataType, Int64Type, SchemaRef, UInt32Type};
use arrow::row::{RowConverter, SortField};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::utils::memory::{RecordBatchMemoryCounter, get_record_batch_memory_size};
use datafusion::common::{DFSchemaRef, internal_err, plan_err};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::logical_plan::builder::build_join_schema;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, Extension, Filter, Join, JoinType, LogicalPlan, Operator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, UserDefinedLogicalNode, UserDefinedLogicalNodeCore, Volatility,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, apply_expression_roots};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, ExecutionPlanProperties, PlanProperties, execute_stream,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion::sql::parser::{CopyToSource, CopyToStatement, Statement};
use datafusion::sql::sqlparser::ast::{
    self, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident, JoinConstraint,
    JoinOperator, ObjectName, Query, SetExpr, TableFactor, TableWithJoins, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan, Word};
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, StreamExt, TryFutureExt, TryStreamExt};

use super::statement::is_word;
use super::time;

/// The marker the rewritten join condition wraps the match condition in.
const MARKER: &str = "timelake_asof";

/// The `MATCH_CONDITION`s that DuckDB's forms get. They are names with a space and without quotes, which SQL can't have.
const INNER: &str = "asof inner";
const LEFT: &str = "asof left";

/// The statement's tokens with DuckDB's `ASOF [INNER | LEFT [OUTER]] JOIN r ON c` written as `ASOF JOIN r
/// MATCH_CONDITION (<INNER or LEFT>) ON c`, for the parser. If anything about that is wrong, the parser fails, since it
/// expects a `MATCH_CONDITION` right behind the right side.
pub(super) fn with_match_conditions(tokens: Vec<TokenWithSpan>) -> Result<Vec<TokenWithSpan>, String> {
    let words: Vec<usize> = (0..tokens.len()).filter(|&i| !matches!(tokens[i].token, Token::Whitespace(_))).collect();
    let word_is = |at: usize, word: &str| words.get(at).is_some_and(|&i| is_word(&tokens[i], word));
    // The words left out, and the conditions put in before others, by their positions.
    let (mut left_out, mut put_in) = (HashSet::new(), HashMap::<usize, Vec<&str>>::new());
    for at in 1..words.len() {
        if !word_is(at, "ASOF") || !ends_a_table(&tokens[words[at - 1]]) {
            continue;
        }
        let (kind, join) = match () {
            () if word_is(at + 1, "JOIN") => (INNER, at + 1),
            () if word_is(at + 1, "INNER") && word_is(at + 2, "JOIN") => (INNER, at + 2),
            () if word_is(at + 1, "LEFT") && word_is(at + 2, "JOIN") => (LEFT, at + 2),
            () if word_is(at + 1, "LEFT") && word_is(at + 2, "OUTER") && word_is(at + 3, "JOIN") => (LEFT, at + 3),
            // The parser refuses the others.
            () => continue,
        };
        let right = words[join + 1..].iter().map(|&i| (i, &tokens[i]));
        match condition_after(right) {
            Some((_, word)) if is_word(word, "MATCH_CONDITION") => {}
            Some((on, word)) if is_word(word, "ON") => {
                left_out.extend(words[at + 1..join].iter().copied());
                put_in.entry(on).or_default().push(kind);
            }
            _ => return Err(NO_CONDITION.to_owned()),
        }
    }
    if put_in.is_empty() {
        return Ok(tokens);
    }
    let mut out = Vec::with_capacity(tokens.len() + 4 * put_in.len());
    for (i, token) in tokens.into_iter().enumerate() {
        for kind in put_in.remove(&i).unwrap_or_default() {
            let name = Word { value: kind.to_owned(), quote_style: None, keyword: Keyword::NoKeyword };
            let condition = [Token::make_keyword("MATCH_CONDITION"), Token::LParen, Token::Word(name), Token::RParen];
            // Errors name the places in the text as it was written.
            let span = token.span;
            out.extend(condition.map(|token| TokenWithSpan { token, span }));
        }
        if !left_out.contains(&i) {
            out.push(token);
        }
    }
    Ok(out)
}

const NO_CONDITION: &str = "ASOF JOIN takes ON with its keys and one comparison of times";

/// Whether a table can end with `token`, so that `ASOF` behind it begins a join and isn't a name.
fn ends_a_table(token: &TokenWithSpan) -> bool {
    match &token.token {
        Token::Word(word) => !matches!(
            word.keyword,
            Keyword::FROM
                | Keyword::JOIN
                | Keyword::AS
                | Keyword::ON
                | Keyword::AND
                | Keyword::OR
                | Keyword::NOT
                | Keyword::LATERAL
                | Keyword::SELECT
                | Keyword::BY
        ),
        Token::RParen | Token::Number(..) | Token::SingleQuotedString(_) => true,
        _ => false,
    }
}

/// The first `MATCH_CONDITION`, `ON`, or `USING` of a join, given what follows its `JOIN`. Those in parentheses belong to
/// other joins.
fn condition_after<'a>(
    mut words: impl Iterator<Item = (usize, &'a TokenWithSpan)>,
) -> Option<(usize, &'a TokenWithSpan)> {
    let mut depth = 0_usize;
    words.find(|(_, word)| match word.token {
        Token::LParen => {
            depth += 1;
            false
        }
        Token::RParen => {
            // The end of what the join is in.
            let ended = depth == 0;
            depth = depth.saturating_sub(1);
            ended
        }
        _ => depth == 0 && ["MATCH_CONDITION", "ON", "USING"].iter().any(|name| is_word(word, name)),
    })
}

/// Rewrites each ASOF join in `statement` into `[LEFT] JOIN … ON keys AND timelake_asof(c)`, which [`AsofRule`] turns back
/// into an ASOF join. Snowflake's form keeps unmatched left rows. In DuckDB's form, the one inequality in `ON` is the match
/// condition. An ASOF join in a place that this doesn't get to stays as it is, and DataFusion refuses to plan it.
pub(super) fn rewrite_statement(statement: &mut Statement) -> Result<(), String> {
    struct Rewrite;
    impl VisitorMut for Rewrite {
        type Break = String;
        fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<String> {
            match rewrite_set_expr(&mut query.body) {
                Ok(()) => ControlFlow::Continue(()),
                Err(e) => ControlFlow::Break(e),
            }
        }
    }
    let rewritten = match statement {
        Statement::Statement(s) => s.visit(&mut Rewrite),
        Statement::CopyTo(CopyToStatement { source: CopyToSource::Query(query), .. }) => query.visit(&mut Rewrite),
        Statement::Explain(e) => return rewrite_statement(&mut e.statement),
        _ => return Ok(()),
    };
    match rewritten {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
    }
}

fn rewrite_set_expr(body: &mut SetExpr) -> Result<(), String> {
    match body {
        SetExpr::Select(select) => select.from.iter_mut().try_for_each(rewrite_joins),
        SetExpr::SetOperation { left, right, .. } => {
            rewrite_set_expr(left)?;
            rewrite_set_expr(right)
        }
        _ => Ok(()),
    }
}

fn rewrite_joins(from: &mut TableWithJoins) -> Result<(), String> {
    if let TableFactor::NestedJoin { table_with_joins, .. } = &mut from.relation {
        rewrite_joins(table_with_joins)?;
    }
    for join in &mut from.joins {
        if let TableFactor::NestedJoin { table_with_joins, .. } = &mut join.relation {
            rewrite_joins(table_with_joins)?;
        }
        let JoinOperator::AsOf { match_condition, constraint } = &join.join_operator else { continue };
        let on = match constraint {
            JoinConstraint::On(on) => Some(on.clone()),
            JoinConstraint::None => None,
            JoinConstraint::Using(_) | JoinConstraint::Natural => {
                return Err("ASOF JOIN takes its keys in ON, not in USING".to_owned());
            }
        };
        join.join_operator = match match_condition {
            ast::Expr::Identifier(Ident { value, quote_style: None, .. })
                if [INNER, LEFT].contains(&value.as_str()) =>
            {
                let (keys, time) = keys_and_time(on.ok_or(NO_CONDITION)?)?;
                marked(keys, time, value == LEFT)
            }
            time => marked(on, time.clone(), true),
        };
    }
    Ok(())
}

/// The keys and the comparison of times in the `ON` of DuckDB's form.
fn keys_and_time(on: ast::Expr) -> Result<(Option<ast::Expr>, ast::Expr), String> {
    let mut parts = vec![];
    conjuncts(on, &mut parts);
    let comparison = |e: &ast::Expr| {
        use ast::BinaryOperator as B;
        matches!(e, ast::Expr::BinaryOp { op: B::GtEq | B::Gt | B::LtEq | B::Lt, .. })
    };
    let (comparisons, keys): (Vec<_>, Vec<_>) = parts.into_iter().partition(comparison);
    let [time] = <[ast::Expr; 1]>::try_from(comparisons)
        .map_err(|_| "ASOF JOIN's ON takes one comparison of times (>=, >, <= or <)".to_owned())?;
    let and = |a, b| ast::Expr::BinaryOp { left: Box::new(a), op: ast::BinaryOperator::And, right: Box::new(b) };
    Ok((keys.into_iter().reduce(and), time))
}

/// `e`'s parts joined by `AND`, parentheses taken off.
fn conjuncts(e: ast::Expr, out: &mut Vec<ast::Expr>) {
    match e {
        ast::Expr::BinaryOp { left, op: ast::BinaryOperator::And, right } => {
            conjuncts(*left, out);
            conjuncts(*right, out);
        }
        ast::Expr::Nested(e) => conjuncts(*e, out),
        other => out.push(other),
    }
}

/// The join an ASOF join is planned as: on `keys` and the marked match condition, a left join if
/// unmatched left rows are kept, else an inner one.
fn marked(keys: Option<ast::Expr>, match_condition: ast::Expr, keep_unmatched: bool) -> JoinOperator {
    let marker = ast::Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(MARKER)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(match_condition))],
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    });
    let on = match keys {
        Some(keys) => ast::Expr::BinaryOp {
            left: Box::new(ast::Expr::Nested(Box::new(keys))),
            op: ast::BinaryOperator::And,
            right: Box::new(marker),
        },
        None => marker,
    };
    if keep_unmatched {
        JoinOperator::LeftOuter(JoinConstraint::On(on))
    } else {
        JoinOperator::Inner(JoinConstraint::On(on))
    }
}

/// The marker function: planned away by [`AsofRule`], an error if anything is left to run.
pub(super) fn marker_udf() -> ScalarUDF {
    ScalarUDF::from(Marker { signature: Signature::exact(vec![DataType::Boolean], Volatility::Immutable) })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Marker {
    signature: Signature,
}

impl ScalarUDFImpl for Marker {
    fn name(&self) -> &str {
        MARKER
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        plan_err!("ASOF JOIN takes equalities in ON and one comparison of times in MATCH_CONDITION")
    }
}

/// How a left row's time relates to its match's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd)]
enum Direction {
    /// The latest right time at or before the left time (`>=`), or strictly before (`>`).
    Before { inclusive: bool },
    /// The earliest right time at or after the left time (`<=`), or strictly after (`<`).
    After { inclusive: bool },
}

/// An ASOF join: the left input's rows, each with its matching right row's columns.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct AsofJoin {
    left: LogicalPlan,
    right: LogicalPlan,
    /// The equal keys, left and right.
    on: Vec<(Expr, Expr)>,
    left_time: Expr,
    right_time: Expr,
    direction: Direction,
    /// Left rows without a match are kept (with nulls), or left out where the join became an inner one.
    keep_unmatched: bool,
    schema: DFSchemaRef,
}

impl PartialOrd for AsofJoin {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let mine = (&self.left, &self.right, &self.on, &self.left_time, &self.right_time);
        let theirs = (&other.left, &other.right, &other.on, &other.left_time, &other.right_time);
        match mine.partial_cmp(&theirs)? {
            Ordering::Equal => {
                (self.direction, self.keep_unmatched).partial_cmp(&(other.direction, other.keep_unmatched))
            }
            unequal => Some(unequal),
        }
    }
}

impl UserDefinedLogicalNodeCore for AsofJoin {
    fn name(&self) -> &'static str {
        "AsofJoin"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.left, &self.right]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        let keys = self.on.iter().flat_map(|(l, r)| [l.clone(), r.clone()]);
        keys.chain([self.left_time.clone(), self.right_time.clone()]).collect()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let on: Vec<String> = self.on.iter().map(|(l, r)| format!("{l} = {r}")).collect();
        let op = match self.direction {
            Direction::Before { inclusive: true } => ">=",
            Direction::Before { inclusive: false } => ">",
            Direction::After { inclusive: true } => "<=",
            Direction::After { inclusive: false } => "<",
        };
        write!(f, "AsofJoin: {} {op} {} on [{}]", self.left_time, self.right_time, on.join(", "))
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> DfResult<Self> {
        let [left, right] = <[LogicalPlan; 2]>::try_from(inputs)
            .map_err(|_| DataFusionError::Internal("an ASOF join has two inputs".into()))?;
        let n = self.on.len();
        if exprs.len() != 2 * n + 2 {
            return internal_err!("an ASOF join's expressions are its keys and two times");
        }
        let on = (0..n).map(|i| (exprs[2 * i].clone(), exprs[2 * i + 1].clone())).collect();
        // The inputs may have lost columns the query doesn't need.
        let join_type = if self.keep_unmatched { JoinType::Left } else { JoinType::Inner };
        let schema = Arc::new(build_join_schema(left.schema(), right.schema(), &join_type)?);
        Ok(Self {
            left,
            right,
            on,
            left_time: exprs[2 * n].clone(),
            right_time: exprs[2 * n + 1].clone(),
            direction: self.direction,
            keep_unmatched: self.keep_unmatched,
            schema,
        })
    }

    /// The left columns asked for from the left input, the right ones from the right input; the
    /// optimizer adds the keys and times.
    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        let n = self.left.schema().fields().len();
        let (left, right): (Vec<usize>, Vec<usize>) = output_columns.iter().partition(|&&i| i < n);
        Some(vec![left, right.into_iter().map(|i| i - n).collect()])
    }
}

/// Replaces a join whose condition carries the marker with an [`AsofJoin`]. It is an analyzer rule,
/// so it runs before the optimizer: filter pushdown would otherwise move a `WHERE` on the right
/// side's columns below the join, and the nearest row would be chosen among the filtered rows.
#[derive(Debug)]
pub(super) struct AsofRule;

impl AnalyzerRule for AsofRule {
    fn name(&self) -> &'static str {
        "timelake_asof_join"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DfResult<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::Join(join) => asof_join(join),
            LogicalPlan::Filter(filter) => push_left(filter),
            plan => Ok(Transformed::no(plan)),
        })
        .data()
    }
}

/// `join` as an [`AsofJoin`] if its condition carries the marker.
fn asof_join(join: Join) -> DfResult<Transformed<LogicalPlan>> {
    let Some(filter) = &join.filter else { return Ok(Transformed::no(LogicalPlan::Join(join))) };
    let parts = split_conjunction_owned(filter.clone());
    let (markers, rest): (Vec<Expr>, Vec<Expr>) = parts.into_iter().partition(is_marker);
    let [marker] = markers.as_slice() else {
        return if markers.is_empty() {
            Ok(Transformed::no(LogicalPlan::Join(join)))
        } else {
            plan_err!("one MATCH_CONDITION per ASOF JOIN")
        };
    };
    let keep_unmatched = match join.join_type {
        JoinType::Left => true,
        JoinType::Inner => false,
        _ => return plan_err!("ASOF JOIN keeps every left row"),
    };
    let sides = Sides { left: &join.left, right: &join.right };
    let mut on = join.on.clone();
    for e in &rest {
        match e {
            Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) => match sides.of(left, right) {
                Some((l, r, _)) => on.push((l, r)),
                None => return plan_err!("ASOF JOIN's keys compare a left column with a right one"),
            },
            _ => return plan_err!("ASOF JOIN takes equalities in ON and one comparison of times in MATCH_CONDITION"),
        }
    }
    let (left_time, right_time, direction) = match_condition(marker, &sides)?;
    let node = AsofJoin {
        left: join.left.as_ref().clone(),
        right: join.right.as_ref().clone(),
        on,
        left_time,
        right_time,
        direction,
        keep_unmatched,
        schema: join.schema,
    };
    Ok(Transformed::yes(LogicalPlan::Extension(Extension { node: Arc::new(node) })))
}

/// A join's two sides, to tell which side an expression reads.
struct Sides<'a> {
    left: &'a LogicalPlan,
    right: &'a LogicalPlan,
}

impl Sides<'_> {
    /// `a` and `b` as (left, right) expressions, and whether they were the other way round; `None`
    /// unless one reads only the left side's columns and the other only the right's.
    fn of(&self, a: &Expr, b: &Expr) -> Option<(Expr, Expr, bool)> {
        let reads = |e: &Expr, side: &LogicalPlan| {
            let columns = e.column_refs();
            !columns.is_empty() && columns.iter().all(|c| side.schema().has_column(c))
        };
        if reads(a, self.left) && reads(b, self.right) {
            Some((a.clone(), b.clone(), false))
        } else if reads(b, self.left) && reads(a, self.right) {
            Some((b.clone(), a.clone(), true))
        } else {
            None
        }
    }
}

/// The left time, the right time and the direction of a `MATCH_CONDITION` (its marker).
fn match_condition(marker: &Expr, sides: &Sides<'_>) -> DfResult<(Expr, Expr, Direction)> {
    let Expr::ScalarFunction(f) = marker else { return internal_err!("a MATCH_CONDITION marker is a call") };
    let Some(Expr::BinaryExpr(BinaryExpr { left, op, right })) = f.args.first() else {
        return plan_err!("MATCH_CONDITION compares a left time with a right time");
    };
    // Written as `left_time op right_time`, or the other way round.
    let (left_time, right_time, op) = match sides.of(left, right) {
        Some((l, r, false)) => (l, r, *op),
        Some((l, r, true)) => {
            let Some(swapped) = op.swap() else { return plan_err!("MATCH_CONDITION takes >=, >, <= or <") };
            (l, r, swapped)
        }
        None => return plan_err!("MATCH_CONDITION compares a left time with a right time"),
    };
    let direction = match op {
        Operator::GtEq => Direction::Before { inclusive: true },
        Operator::Gt => Direction::Before { inclusive: false },
        Operator::LtEq => Direction::After { inclusive: true },
        Operator::Lt => Direction::After { inclusive: false },
        _ => return plan_err!("MATCH_CONDITION takes >=, >, <= or <"),
    };
    Ok((left_time, right_time, direction))
}

/// Pushes the parts of a filter above an [`AsofJoin`] that read only left columns into its left
/// input: a left row's match doesn't depend on the other left rows. DataFusion's filter pushdown
/// can't, as it pushes a filter into every input of a node it doesn't know.
#[derive(Debug)]
pub(super) struct AsofFilterPushdown;

impl OptimizerRule for AsofFilterPushdown {
    fn name(&self) -> &'static str {
        "timelake_asof_filter_pushdown"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Filter(filter) => push_left(filter),
            plan => Ok(Transformed::no(plan)),
        }
    }
}

/// `filter` with the parts that read only an [`AsofJoin`]'s left columns moved into its left input.
fn push_left(filter: Filter) -> DfResult<Transformed<LogicalPlan>> {
    let LogicalPlan::Extension(Extension { node }) = filter.input.as_ref() else {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    };
    let Some(join) = node.as_any().downcast_ref::<AsofJoin>() else {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    };
    let on_left = |e: &Expr| {
        let columns = e.column_refs();
        !e.is_volatile() && !columns.is_empty() && columns.iter().all(|c| join.left.schema().has_column(c))
    };
    let (left, kept): (Vec<Expr>, Vec<Expr>) =
        split_conjunction_owned(filter.predicate.clone()).into_iter().partition(on_left);
    let Some(left) = conjunction(left) else { return Ok(Transformed::no(LogicalPlan::Filter(filter))) };
    let node =
        AsofJoin { left: LogicalPlan::Filter(Filter::try_new(left, Arc::new(join.left.clone()))?), ..join.clone() };
    let joined = LogicalPlan::Extension(Extension { node: Arc::new(node) });
    Ok(Transformed::yes(match conjunction(kept) {
        Some(kept) => LogicalPlan::Filter(Filter::try_new(kept, Arc::new(joined))?),
        None => joined,
    }))
}

fn is_marker(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if f.name() == MARKER)
}

/// Plans an [`AsofJoin`] as an [`AsofJoinExec`].
#[derive(Debug)]
pub(super) struct AsofPlanner;

#[async_trait]
impl ExtensionPlanner for AsofPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
        let Some(join) = node.as_any().downcast_ref::<AsofJoin>() else { return Ok(None) };
        let ([left_logical, right_logical], [left, right]) = (logical_inputs, physical_inputs) else {
            return internal_err!("an ASOF join has two inputs");
        };
        let on_left = |e: &Expr| planner.create_physical_expr(e, left_logical.schema(), session, planning_ctx);
        let on_right = |e: &Expr| planner.create_physical_expr(e, right_logical.schema(), session, planning_ctx);
        let left_keys = join.on.iter().map(|(l, _)| on_left(l)).collect::<DfResult<_>>()?;
        let right_keys = join.on.iter().map(|(_, r)| on_right(r)).collect::<DfResult<_>>()?;
        let matching = Matching {
            left_keys,
            right_keys,
            left_time: on_left(&join.left_time)?,
            right_time: on_right(&join.right_time)?,
            direction: join.direction,
            keep_unmatched: join.keep_unmatched,
        };
        let schema: SchemaRef = Arc::new(join.schema.as_arrow().clone());
        Ok(Some(Arc::new(AsofJoinExec::new(Arc::clone(left), Arc::clone(right), matching, schema))))
    }
}

/// The right side, collected: its rows, and each key's rows sorted by time.
#[derive(Debug)]
struct Built {
    rows: RecordBatch,
    by_key: HashMap<Box<[u8]>, Rows>,
    converter: RowConverter,
    /// The memory all of it takes, in the pool of the session until this is dropped.
    _memory: MemoryReservation,
}

/// The right side for every partition of the left one, which fail together: it can't be read again.
type BuiltOnce = Shared<BoxFuture<'static, Result<Arc<Built>, Arc<DataFusionError>>>>;

/// The rows of a key: their times and positions.
type Rows = Vec<(i64, u32)>;

/// Building the lookup by key lets other tasks run, and counts its memory, once per this many rows.
const ROWS_AT_ONCE: usize = 1 << 16;

impl Built {
    /// The rows of the right input in one batch, with their memory in `memory`.
    async fn collect(
        right: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
        memory: &MemoryReservation,
    ) -> DfResult<RecordBatch> {
        let schema = right.schema();
        let mut right = execute_stream(right, context)?;
        let (mut batches, mut memory_of) = (vec![], RecordBatchMemoryCounter::new());
        while let Some(batch) = right.try_next().await? {
            memory.try_grow(memory_of.count_batch(&batch))?;
            batches.push(batch);
        }
        // While they are copied into one batch, both are there.
        memory.try_grow(memory.size())?;
        let rows = concat_batches(&schema, &batches)?;
        drop(batches);
        memory.try_resize(get_record_batch_memory_size(&rows))?;
        Ok(rows)
    }

    async fn new(right: Arc<dyn ExecutionPlan>, matching: Matching, context: Arc<TaskContext>) -> DfResult<Self> {
        let memory = MemoryConsumer::new("AsofJoinExec").register(context.memory_pool());
        let rows = Self::collect(right, context, &memory).await?;
        let keys = evaluate(&matching.right_keys, &rows)?;
        let fields = keys.iter().map(|k| SortField::new(k.data_type().clone())).collect();
        let converter = RowConverter::new(fields)?;
        let encoded = Keys::new(&converter, &keys)?;
        let time = times(&matching.right_time.evaluate(&rows)?.into_array(rows.num_rows())?)?;
        let time = time.as_primitive::<Int64Type>();
        memory.try_grow(encoded.size())?;
        let (mut by_key, mut added) = (HashMap::<Box<[u8]>, Rows>::new(), 0);
        for i in 0..rows.num_rows() {
            if i % ROWS_AT_ONCE == 0 {
                memory.try_grow(std::mem::take(&mut added))?;
                tokio::task::yield_now().await;
            }
            if time.is_null(i) || keys.iter().any(|k| k.is_null(i)) {
                continue;
            }
            let at = u32::try_from(i).map_err(|_| DataFusionError::Internal("rows".into()))?;
            let key = encoded.of(i);
            let list = by_key.entry(key.into()).or_default();
            if list.is_empty() {
                added += size_of::<(Box<[u8]>, Rows)>() + key.len();
            }
            let capacity = list.capacity();
            list.push((time.value(i), at));
            added += (list.capacity() - capacity) * size_of::<(i64, u32)>();
        }
        memory.try_grow(added)?;
        memory.shrink(encoded.size());
        for list in by_key.values_mut() {
            list.sort_unstable();
        }
        Ok(Self { rows, by_key, converter, _memory: memory })
    }
}

/// The keys of a batch's rows as bytes. Without key columns, which the encoding can't do, all rows have the same key.
struct Keys(Option<arrow::row::Rows>);

impl Keys {
    fn new(converter: &RowConverter, keys: &[ArrayRef]) -> DfResult<Self> {
        Ok(Self(if keys.is_empty() { None } else { Some(converter.convert_columns(keys)?) }))
    }

    fn of(&self, row: usize) -> &[u8] {
        self.0.as_ref().map_or(&[], |keys| keys.row(row).data())
    }

    fn size(&self) -> usize {
        self.0.as_ref().map_or(0, arrow::row::Rows::size)
    }
}

/// What an ASOF join matches rows on, over its inputs' columns.
#[derive(Clone, Debug)]
struct Matching {
    left_keys: Vec<Arc<dyn PhysicalExpr>>,
    right_keys: Vec<Arc<dyn PhysicalExpr>>,
    left_time: Arc<dyn PhysicalExpr>,
    right_time: Arc<dyn PhysicalExpr>,
    direction: Direction,
    keep_unmatched: bool,
}

/// Runs an ASOF join: collects the right input once, then streams the left input's partitions.
/// Clones share the collected right input.
#[derive(Clone, Debug)]
pub(super) struct AsofJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    matching: Matching,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    built: Arc<OnceLock<BuiltOnce>>,
}

impl DisplayAs for AsofJoinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AsofJoinExec: {} keys, {:?}", self.matching.left_keys.len(), self.matching.direction)
    }
}

/// A time column as microseconds (timestamps) or as whole numbers.
fn times(a: &ArrayRef) -> DfResult<ArrayRef> {
    let a = match a.data_type() {
        DataType::Timestamp(..) | DataType::Date32 | DataType::Date64 => time::micros_array(a)?,
        t if t.is_integer() => cast(a, &DataType::Int64)?,
        t => return plan_err!("ASOF JOIN compares times or whole numbers, not {t}"),
    };
    Ok(a)
}

fn evaluate(exprs: &[Arc<dyn PhysicalExpr>], batch: &RecordBatch) -> DfResult<Vec<ArrayRef>> {
    exprs.iter().map(|e| e.evaluate(batch)?.into_array(batch.num_rows())).collect()
}

impl AsofJoinExec {
    fn new(left: Arc<dyn ExecutionPlan>, right: Arc<dyn ExecutionPlan>, matching: Matching, schema: SchemaRef) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            left.output_partitioning().clone(),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self { left, right, matching, schema, properties: Arc::new(properties), built: Arc::default() }
    }

    /// The left batch with its matches' right columns.
    fn probe(&self, built: &Built, batch: &RecordBatch) -> DfResult<RecordBatch> {
        let keys = evaluate(&self.matching.left_keys, batch)?;
        let encoded = Keys::new(&built.converter, &keys)?;
        let time = times(&self.matching.left_time.evaluate(batch)?.into_array(batch.num_rows())?)?;
        let time = time.as_primitive::<Int64Type>();
        let matches: UInt32Array = (0..batch.num_rows())
            .map(|i| {
                if time.is_null(i) {
                    return None;
                }
                let list = built.by_key.get(encoded.of(i))?;
                let t = time.value(i);
                let at = match self.matching.direction {
                    Direction::Before { inclusive } => {
                        let end = list.partition_point(|&(r, _)| if inclusive { r <= t } else { r < t });
                        end.checked_sub(1)?
                    }
                    Direction::After { inclusive } => {
                        let start = list.partition_point(|&(r, _)| if inclusive { r < t } else { r <= t });
                        (start < list.len()).then_some(start)?
                    }
                };
                Some(list[at].1)
            })
            .collect();
        // An inner join drops the unmatched left rows first: its right columns may not hold nulls.
        let (batch, matches) = if self.matching.keep_unmatched {
            (batch.clone(), matches)
        } else {
            let matched = arrow::compute::is_not_null(&matches)?;
            let kept = arrow::compute::filter(&matches, &matched)?;
            (arrow::compute::filter_record_batch(batch, &matched)?, kept.as_primitive::<UInt32Type>().clone())
        };
        let right = built.rows.columns().iter().map(|c| take(c, &matches, None)).collect::<Result<Vec<_>, _>>()?;
        let columns = batch.columns().iter().cloned().chain(right).collect();
        Ok(RecordBatch::try_new(Arc::clone(&self.schema), columns)?)
    }
}

impl ExecutionPlan for AsofJoinExec {
    fn name(&self) -> &'static str {
        "AsofJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::UnspecifiedDistribution, Distribution::UnspecifiedDistribution]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.left, &self.right]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let [left, right] = <[Arc<dyn ExecutionPlan>; 2]>::try_from(children)
            .map_err(|_| DataFusionError::Internal("an ASOF join has two inputs".into()))?;
        Ok(Arc::new(Self::new(left, right, self.matching.clone(), Arc::clone(&self.schema))))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        let m = &self.matching;
        apply_expression_roots(m.left_keys.iter().chain(&m.right_keys).chain([&m.left_time, &m.right_time]), f)
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let left = self.left.execute(partition, Arc::clone(&context))?;
        let build = || {
            let built = Built::new(Arc::clone(&self.right), self.matching.clone(), context);
            built.map_ok(Arc::new).map_err(Arc::new).boxed().shared()
        };
        let built = self.built.get_or_init(build).clone();
        let this = Arc::new(self.clone());
        let stream = futures::stream::once(async move {
            let built = built.await.map_err(DataFusionError::Shared)?;
            Ok::<_, DataFusionError>(left.map(move |batch| this.probe(&built, &batch?)))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&self.schema), stream)))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;
    use datafusion::sql::parser::DFParserBuilder;
    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::tokenizer::Tokenizer;

    use super::*;
    use crate::testing::{self, answer_on_empty_lake, assert_rows_once, faulty_lake, in_partitions, readings};
    use datafusion::common::tree_node::TreeNode as _;

    /// A query's rows, without the header.
    async fn answer(sql: &str) -> crate::Result<Vec<String>> {
        let text = answer_on_empty_lake(sql).await?;
        Ok(text.lines().filter(|l| l.starts_with("| ")).skip(1).map(str::to_owned).collect())
    }

    #[tokio::test]
    async fn rows_come_once_from_inputs_with_other_partitions() {
        let rows = readings(200);
        let column = |name| datafusion::physical_expr::expressions::col(name, &rows.schema()).unwrap();
        let matching = Matching {
            left_keys: vec![column("value")],
            right_keys: vec![column("value")],
            left_time: column("time"),
            right_time: column("time"),
            direction: Direction::Before { inclusive: true },
            keep_unmatched: true,
        };
        let fields: Vec<_> = rows.schema().fields().iter().cloned().collect();
        let schema = Arc::new(arrow::datatypes::Schema::new([fields.clone(), fields].concat()));
        let operator = AsofJoinExec::new(in_partitions(&rows, 3), in_partitions(&rows, 2), matching, schema);
        assert_rows_once(Arc::new(operator), &rows).await;
    }

    /// Every partition of the left side gets the error of the right one, which can be read only once.
    #[tokio::test]
    async fn an_error_of_the_right_side_is_the_querys() {
        let error = answer(
            "WITH l AS (SELECT value AS t, value % 10 AS k FROM generate_series(1, 20000)),
                  r AS (SELECT value AS t, value % 10 AS k, 10 / (value - 30000) AS x FROM generate_series(1, 40000))
             SELECT count(*), sum(x) FROM l ASOF JOIN r MATCH_CONDITION (l.t >= r.t) ON l.k = r.k",
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("Divide by zero"), "{error}");
    }

    const TABLES: &str = "
        WITH l AS (SELECT * FROM (VALUES ('a', 10), ('a', 20), ('a', 35), ('b', 5), ('c', 40)) AS v(k, t)),
             r AS (SELECT * FROM (VALUES ('a', 10, 'x'), ('a', 30, 'y'), ('b', 7, 'z')) AS v(k, t, s))";

    #[tokio::test]
    async fn nearest_match_by_key() {
        let at_or_before =
            answer(&format!("{TABLES} SELECT l.k, l.t, r.s FROM l ASOF JOIN r MATCH_CONDITION (l.t >= r.t) ON l.k = r.k ORDER BY l.k, l.t"))
                .await
                .unwrap();
        assert_eq!(
            at_or_before,
            ["| a | 10 | x |", "| a | 20 | x |", "| a | 35 | y |", "| b | 5  |   |", "| c | 40 |   |"]
        );
        let before =
            answer(&format!("{TABLES} SELECT l.t, r.s FROM l ASOF JOIN r MATCH_CONDITION (r.t < l.t) ON l.k = r.k WHERE l.k = 'a' ORDER BY l.t"))
                .await
                .unwrap();
        assert_eq!(before, ["| 10 |   |", "| 20 | x |", "| 35 | y |"]);
        let after =
            answer(&format!("{TABLES} SELECT l.k, l.t, r.s FROM l ASOF JOIN r MATCH_CONDITION (l.t <= r.t) ON l.k = r.k ORDER BY l.k, l.t"))
                .await
                .unwrap();
        assert_eq!(after, ["| a | 10 | x |", "| a | 20 | y |", "| a | 35 |   |", "| b | 5  | z |", "| c | 40 |   |"]);
        // A filter on the right side's columns keeps only the matched rows.
        let matched = answer(&format!(
            "{TABLES} SELECT l.k, l.t, r.s FROM l ASOF JOIN r MATCH_CONDITION (l.t > r.t) ON l.k = r.k WHERE r.s IS NOT NULL ORDER BY l.k, l.t"
        ))
        .await
        .unwrap();
        assert_eq!(matched, ["| a | 20 | x |", "| a | 35 | y |"]);
        // A filter on the right side's columns applies to the matches, after the nearest row is found.
        let x = answer(&format!(
            "{TABLES} SELECT l.k, l.t, r.s FROM l ASOF JOIN r MATCH_CONDITION (l.t >= r.t) ON l.k = r.k WHERE r.s = 'x' ORDER BY l.t"
        ))
        .await
        .unwrap();
        assert_eq!(x, ["| a | 10 | x |", "| a | 20 | x |"]);
        let inner = answer(&format!(
            "{TABLES} SELECT l.t, r.s FROM l ASOF JOIN r ON l.k = r.k AND l.t >= r.t WHERE r.s = 'x' AND l.t > 10 ORDER BY l.t"
        ))
        .await
        .unwrap();
        assert_eq!(inner, ["| 20 | x |"]);
        let bad = format!("{TABLES} SELECT * FROM l ASOF JOIN r MATCH_CONDITION (l.t = r.t) ON l.k = r.k");
        assert!(answer(&bad).await.is_err());
    }

    #[tokio::test]
    async fn duckdb_form() {
        // ASOF LEFT JOIN keeps every left row; ASOF JOIN only the matched ones.
        let left = answer(&format!(
            "{TABLES} SELECT l.k, l.t, r.s FROM l ASOF LEFT JOIN r ON l.k = r.k AND l.t >= r.t ORDER BY l.k, l.t"
        ))
        .await
        .unwrap();
        assert_eq!(left, ["| a | 10 | x |", "| a | 20 | x |", "| a | 35 | y |", "| b | 5  |   |", "| c | 40 |   |"]);
        let inner = answer(&format!(
            "{TABLES} SELECT l.k, l.t, r.s FROM l asof join r ON r.t <= l.t AND l.k = r.k ORDER BY l.k, l.t"
        ))
        .await
        .unwrap();
        assert_eq!(inner, ["| a | 10 | x |", "| a | 20 | x |", "| a | 35 | y |"]);
        // Both forms in one query, the second ASOF JOIN with a derived table on its right.
        let both = answer(&format!(
            "{TABLES} SELECT l.t, r.s, r2.s AS next FROM l
             ASOF JOIN r MATCH_CONDITION (l.t >= r.t) ON l.k = r.k
             ASOF LEFT JOIN (SELECT k, t, s FROM r) r2 ON l.k = r2.k AND l.t <= r2.t
             WHERE l.k = 'a' ORDER BY l.t"
        ))
        .await
        .unwrap();
        assert_eq!(both, ["| 10 | x | x    |", "| 20 | x | y    |", "| 35 | y |      |"]);
        let two = format!("{TABLES} SELECT * FROM l ASOF JOIN r ON l.k = r.k AND l.t >= r.t AND l.t < r.t + 100");
        assert!(answer(&two).await.is_err());
    }

    /// What can stand on the right side of an ASOF join, each with the rows of `r` under that name.
    const RIGHT_SIDES: [&str; 14] = [
        "r",
        "r AS r",
        "\"r\"",
        "(r)",
        "(SELECT * FROM r) r",
        "(SELECT * FROM r) AS r",
        "((SELECT * FROM r) AS r)",
        "LATERAL (SELECT * FROM r) AS r",
        "(SELECT * FROM r UNION ALL SELECT * FROM r WHERE false) AS r",
        "(WITH q AS (SELECT * FROM r) SELECT * FROM q) AS r",
        "(SELECT * FROM (VALUES (1)) AS one(x) JOIN r ON one.x >= 0) AS r",
        "(r JOIN (VALUES (1)) AS one(x) ON one.x >= 0)",
        "(SELECT r.* FROM r ASOF LEFT JOIN r AS other ON r.k = other.k AND r.t >= other.t) AS r",
        "(SELECT r.* FROM r ASOF JOIN r AS other MATCH_CONDITION (r.t >= other.t) ON r.k = other.k) AS r",
    ];

    /// ([#470](https://github.com/polythings/timelake/issues/470)) A right side in parentheses gave every earlier row.
    #[tokio::test]
    async fn every_right_side_gives_the_nearest_rows() {
        for right in RIGHT_SIDES {
            for (join, unmatched) in [
                (format!("ASOF JOIN {right} ON l.k = r.k AND l.t >= r.t"), false),
                (format!("ASOF INNER JOIN {right} ON r.t <= l.t AND (l.k = r.k)"), false),
                (format!("asof /* ON */ join -- ON\n {right} ON (l.k = r.k AND l.t >= r.t)"), false),
                (format!("ASOF LEFT JOIN {right} ON l.k = r.k AND l.t >= r.t"), true),
                (format!("ASOF LEFT OUTER JOIN {right} ON l.t >= r.t AND l.k = r.k"), true),
                (format!("ASOF JOIN {right} MATCH_CONDITION (l.t >= r.t) ON l.k = r.k"), true),
            ] {
                let rows = answer(&format!("{TABLES} SELECT l.k, l.t, r.s FROM l {join} ORDER BY 1, 2")).await;
                let rows = rows.unwrap_or_else(|e| panic!("{join}: {e}"));
                let mut expected = vec!["| a | 10 | x |", "| a | 20 | x |", "| a | 35 | y |"];
                if unmatched {
                    expected.extend(["| b | 5  |   |", "| c | 40 |   |"]);
                }
                assert_eq!(rows, expected, "{join}");
            }
        }
    }

    /// The same as the plain definition, for random tables with the same key and time several times, and with nulls: of the
    /// right rows that fit, one whose time is nearest.
    #[tokio::test]
    async fn random_tables_give_the_nearest_rows() {
        let mut seed = 470_u64;
        let mut rand = |n: usize| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            usize::try_from(seed >> 33).unwrap() % n
        };
        for case in 0..200 {
            let mut table = |integer: &str| {
                let mut rows = vec!["(-1, 'a', 0, 0)".to_owned()];
                for id in 0..rand(25) {
                    let k = ["'a'", "'b'", "'c'", "NULL"][rand(4)];
                    let n = ["0", "1", "NULL"][rand(3)];
                    let t = if rand(8) == 0 { "NULL".to_owned() } else { rand(10).to_string() };
                    rows.push(format!("({id}, {k}, {n}, {t})"));
                }
                format!(
                    "(SELECT id, k, CAST(n AS {integer}) AS n, CAST(t AS BIGINT) AS t
                      FROM (VALUES {}) AS v(id, k, n, t) WHERE id >= 0)",
                    rows.join(", ")
                )
            };
            let tables = format!("WITH l AS {}, r AS {}", table("INT"), table("BIGINT"));
            let (comparison, nearest) =
                [("l.t >= r.t", "DESC"), ("r.t < l.t", "DESC"), ("l.t <= r.t", "ASC"), ("r.t > l.t", "ASC")][rand(4)];
            let keys = ["", "l.k = r.k", "r.n = l.n", "l.k = r.k AND l.n = r.n"][rand(4)];
            let condition = match (keys, rand(2)) {
                ("", _) => comparison.to_owned(),
                (_, 0) => format!("{keys} AND {comparison}"),
                _ => format!("{comparison} AND {keys}"),
            };
            let right = RIGHT_SIDES[rand(RIGHT_SIDES.len())];
            let (join, unmatched) = match rand(3) {
                0 => (format!("ASOF JOIN {right} ON {condition}"), false),
                1 => (format!("ASOF LEFT JOIN {right} ON {condition}"), true),
                _ if keys.is_empty() => (format!("ASOF JOIN {right} MATCH_CONDITION ({comparison})"), true),
                _ => (format!("ASOF JOIN {right} MATCH_CONDITION ({comparison}) ON {keys}"), true),
            };
            // Of several right rows with the nearest time, any will do, but it has to be one of them.
            let joined = answer(&format!(
                "{tables}, j AS (SELECT l.id, r.id AS found, r.t FROM l {join})
                 SELECT j.id, j.t, j.found IS NULL OR r.id IS NOT NULL AS fits FROM j JOIN l ON j.id = l.id
                 LEFT JOIN r ON j.found = r.id AND j.t = r.t AND {condition} ORDER BY j.id"
            ))
            .await
            .unwrap_or_else(|e| panic!("case {case}, {join}: {e}"));
            let plain = answer(&format!(
                "{tables}, near AS (
                   SELECT l.id, r.t, row_number() OVER (PARTITION BY l.id ORDER BY r.t {nearest}) AS nth
                   FROM l LEFT JOIN r ON {condition})
                 SELECT id, t, true AS fits FROM near WHERE nth = 1 AND ({unmatched} OR t IS NOT NULL) ORDER BY id"
            ))
            .await
            .unwrap();
            assert_eq!(joined, plain, "case {case}: {join}\n{tables}");
        }
    }

    #[tokio::test]
    async fn several_asof_joins_in_a_statement() {
        let expected = ["| 10 | x | x  |", "| 20 | x | y  |", "| 35 | y |    |"];
        for sql in [
            "SELECT l.t, r.s, n.s AS s2 FROM l
             ASOF LEFT JOIN (SELECT * FROM r) AS r ON l.k = r.k AND l.t >= r.t
             ASOF LEFT JOIN (SELECT * FROM r) AS n ON l.k = n.k AND l.t <= n.t WHERE l.k = 'a' ORDER BY l.t",
            "SELECT q.t, q.s, n.s AS s2
             FROM (SELECT l.*, r.s FROM l ASOF JOIN (SELECT * FROM r) AS r ON l.k = r.k AND l.t >= r.t) AS q
             ASOF JOIN (SELECT * FROM r) AS n MATCH_CONDITION (q.t <= n.t) ON q.k = n.k ORDER BY q.t",
            "SELECT q.t, q.s, CASE q.t WHEN 10 THEN 'x' WHEN 20 THEN
               (SELECT max(n.s) FROM l AS o ASOF JOIN (SELECT * FROM r) AS n ON o.k = n.k AND o.t <= n.t WHERE o.k = 'a') END AS s2
             FROM (SELECT l.*, r.s FROM l ASOF JOIN r ON l.k = r.k AND l.t >= r.t) AS q ORDER BY q.t",
        ] {
            assert_eq!(answer(&format!("{TABLES} {sql}")).await.unwrap(), expected, "{sql}");
        }
        let in_cte = "q AS (SELECT l.t, r.s FROM l ASOF JOIN (SELECT * FROM r) AS r ON l.k = r.k AND l.t >= r.t)";
        let union = answer(&format!("{TABLES}, {in_cte} SELECT * FROM q UNION ALL SELECT * FROM q ORDER BY t")).await;
        assert_eq!(
            union.unwrap(),
            ["| 10 | x |", "| 10 | x |", "| 20 | x |", "| 20 | x |", "| 35 | y |", "| 35 | y |"]
        );
    }

    /// The word is taken for a table's alias in no dialect.
    #[tokio::test]
    async fn every_dialect_of_the_parser() {
        for dialect in [
            "generic",
            "mysql",
            "postgresql",
            "hive",
            "sqlite",
            "snowflake",
            "redshift",
            "mssql",
            "clickhouse",
            "bigquery",
            "ansi",
            "duckdb",
            "databricks",
        ] {
            let session = crate::Session::new(faulty_lake().0);
            session.sql(&format!("SET datafusion.sql_parser.dialect = '{dialect}'")).await.unwrap();
            for join in [
                "ASOF JOIN r ON l.k = r.k AND l.t >= r.t",
                "ASOF LEFT JOIN (SELECT * FROM r) AS r ON l.k = r.k AND l.t >= r.t",
                "ASOF JOIN r MATCH_CONDITION (l.t >= r.t) ON l.k = r.k",
            ] {
                let sql = format!("{TABLES} SELECT l.t, r.t FROM l {join} WHERE l.k = 'a' ORDER BY l.t");
                let table = testing::answer(&session, &sql).await.unwrap_or_else(|e| panic!("{dialect}, {join}: {e}"));
                assert!(table.contains("| 20 | 10 |") && !table.contains("| 35 | 10 |"), "{dialect}, {join}\n{table}");
            }
        }
    }

    /// A join that [`rewrite_statement`] doesn't get to is never an ordinary one.
    #[tokio::test]
    async fn the_planner_makes_no_ordinary_join_of_an_asof_join_that_stays() {
        let plan = async |join: &str| {
            let sql = format!("{TABLES} SELECT l.t FROM l {join}");
            let tokens = Tokenizer::new(&GenericDialect {}, &sql).tokenize_with_location().unwrap();
            let mut parser = DFParserBuilder::new(with_match_conditions(tokens).unwrap()).build().unwrap();
            SessionContext::new().state().statement_to_plan(parser.parse_statement().unwrap()).await
        };
        // DataFusion takes what stands for INNER or LEFT for a column.
        let error = plan("ASOF JOIN r ON l.k = r.k AND l.t >= r.t").await.unwrap_err();
        assert!(error.to_string().contains("asof inner"), "{error}");
        let planned = plan("ASOF JOIN r MATCH_CONDITION (l.t >= r.t) ON l.k = r.k").await.unwrap();
        assert!(planned.exists(|node| Ok(matches!(node, LogicalPlan::AsOfJoin(_)))).unwrap(), "{planned}");
    }

    #[tokio::test]
    async fn asof_joins_in_other_statements() {
        let session = crate::Session::new(faulty_lake().0);
        let query =
            format!("{TABLES} SELECT l.t, r.s FROM l ASOF JOIN (SELECT * FROM r) AS r ON l.k = r.k AND l.t >= r.t");
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("nearest.csv");
        testing::answer(&session, &format!("COPY ({query} ORDER BY l.t) TO '{}'", file.display())).await.unwrap();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "t,s\n10,x\n20,x\n35,y\n");
        let plan = answer(&format!("EXPLAIN {query}")).await.unwrap().join("\n");
        assert!(plan.contains("AsofJoin"), "{plan}");
    }

    /// `asof` can also be a name.
    #[tokio::test]
    async fn the_word_asof_elsewhere() {
        for (sql, expected) in [
            ("SELECT 'l ASOF JOIN r ON' AS s", "| l ASOF JOIN r ON |"),
            ("SELECT 1 AS asof", "| 1    |"),
            ("SELECT \"asof\" + 1 AS n FROM (SELECT 1 AS \"asof\") AS q", "| 2 |"),
            ("SELECT asof.t FROM l AS asof JOIN r ON asof.k = r.k AND asof.t = r.t", "| 10 |"),
            (
                "SELECT n FROM (SELECT 1 AS asof) AS q JOIN (SELECT 1 AS n) AS p ON p.n = q.asof JOIN l ON l.t = 5",
                "| 1 |",
            ),
            (
                "SELECT l.t, asof.s FROM l ASOF JOIN r AS asof ON l.k = asof.k AND l.t >= asof.t WHERE l.t = 20",
                "| 20 | x |",
            ),
        ] {
            assert_eq!(answer(&format!("{TABLES} {sql}")).await.unwrap(), [expected], "{sql}");
        }
        let named =
            "WITH asof AS (SELECT 1 AS k), r AS (SELECT 1 AS k, 7 AS v) SELECT v FROM asof JOIN r ON asof.k = r.k";
        assert_eq!(answer(named).await.unwrap(), ["| 7 |"]);
    }

    #[tokio::test]
    async fn without_keys_all_rows_are_one_series() {
        for join in [
            "ASOF LEFT JOIN r ON l.t >= r.t",
            "ASOF LEFT JOIN (SELECT * FROM r) AS r ON l.t >= r.t",
            "ASOF JOIN r MATCH_CONDITION (l.t >= r.t)",
        ] {
            let rows = answer(&format!("{TABLES} SELECT l.t, r.t FROM l {join} ORDER BY l.t")).await.unwrap();
            assert_eq!(rows, ["| 5  |    |", "| 10 | 10 |", "| 20 | 10 |", "| 35 | 30 |", "| 40 | 30 |"], "{join}");
        }
        let literal = "SELECT l.t, v.t FROM l ASOF JOIN (VALUES (10), (30)) AS v(t) ON l.t >= v.t ORDER BY l.t";
        let rows = answer(&format!("{TABLES} {literal}")).await.unwrap();
        assert_eq!(rows, ["| 10 | 10 |", "| 20 | 10 |", "| 35 | 30 |", "| 40 | 30 |"]);
        let series = "SELECT l.t, value FROM l ASOF JOIN generate_series(0, 50, 7) ON l.t >= value ORDER BY l.t";
        let rows = answer(&format!("{TABLES} {series}")).await.unwrap();
        assert_eq!(rows, ["| 5  | 0     |", "| 10 | 7     |", "| 20 | 14    |", "| 35 | 35    |", "| 40 | 35    |"]);
    }

    /// Never an ordinary join.
    #[tokio::test]
    async fn an_asof_join_that_is_not_understood_is_an_error() {
        for join in [
            "ASOF JOIN r",
            "ASOF JOIN r USING (k, t)",
            "ASOF JOIN r MATCH_CONDITION (l.t >= r.t) USING (k)",
            "ASOF JOIN r ON l.k = r.k",
            "ASOF JOIN r ON l.k = r.k OR l.t >= r.t",
            "ASOF JOIN r ON l.k = r.k AND l.t = r.t",
            "ASOF JOIN r ON l.k <> r.k AND l.t >= r.t",
            "ASOF RIGHT JOIN r ON l.k = r.k AND l.t >= r.t",
            "ASOF FULL JOIN r ON l.k = r.k AND l.t >= r.t",
            "ASOF SEMI JOIN r ON l.k = r.k AND l.t >= r.t",
            "ASOF ANTI JOIN r ON l.k = r.k AND l.t >= r.t",
            "ASOF CROSS JOIN r",
            "NATURAL ASOF JOIN r",
            "ASOF JOIN r CROSS JOIN r AS r2 JOIN r AS r3 ON l.k = r3.k AND l.t >= r3.t",
            "ASOF JOIN r JOIN r AS r2 ON l.k = r2.k AND l.t >= r2.t ON l.k = r.k AND l.t >= r.t",
            "ASOF JOIN r ASOF JOIN r AS r2 ON l.k = r2.k AND l.t >= r2.t",
        ] {
            let sql = format!("{TABLES} SELECT l.t FROM l {join}");
            let error = answer(&sql).await.map_err(|e| e.to_string());
            assert!(error.is_err(), "{join}: {error:?}");
        }
        // Errors name the place in the text as it was written.
        let error = answer("SELECT * FROM l ASOF LEFT JOIN r ON l.k = r.k AND l.t >= r.t WHERE )").await.unwrap_err();
        assert!(error.to_string().contains("Line: 1, Column: 68"), "{error}");
    }
}
