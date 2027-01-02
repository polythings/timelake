//! Hash joins that wait for a partition that nobody reads ([#796](https://github.com/polythings/timelake/issues/796)).
//!
//! A hash join gives the scans of its probe side a filter with the keys of its build side. Before it reads the probe side,
//! each partition waits until all have reported theirs. But a partition of a step above may end without a look at its
//! input: a join of two partitioned inputs does if it finds no rows on its build side, and a merge join if one side is
//! empty. In DataFusion 55 and 56, such a partition of a join with one build side for all (`CollectLeft`) never counts as
//! reported, and the others wait for ever ([apache/datafusion#28034](https://github.com/apache/datafusion/issues/28034)).
//! With a build side per partition, one that is dropped does count.
//!
//! So [`NoWaitForSkipped`] takes the filter from `CollectLeft` joins whose partitions can be skipped one by one. Nothing
//! waits then, and their scans read what the filter would have left out. Other joins keep theirs.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, HashJoinExecBuilder, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::tree_node::PlanContext;
use datafusion::physical_plan::union::{InterleaveExec, UnionExec};

/// Takes the filters from joins that would wait for a skipped partition. It has to come after the rules that hand them out.
#[derive(Debug)]
pub(super) struct NoWaitForSkipped;

/// A step of the plan, and whether a partition of it can be skipped while others are read.
type Step = PlanContext<bool>;

impl PhysicalOptimizerRule for NoWaitForSkipped {
    fn name(&self) -> &'static str {
        "no_wait_for_skipped"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> DfResult<Arc<dyn ExecutionPlan>> {
        // Most plans have no such join, and are not built again.
        if !plan.exists(|node| Ok(waiting(node).is_some()))? {
            return Ok(plan);
        }
        let without = Step::new_default(plan).transform_down(|mut step| {
            let skipped = step.data;
            let below = inputs_skipped(&step.plan, skipped);
            for (input, skipped) in step.children.iter_mut().zip(below) {
                input.data = skipped;
            }
            let waiting = if skipped { waiting(&step.plan) } else { None };
            let Some(join) = waiting else { return Ok(Transformed::no(step)) };
            step.plan = without_filter(join)?;
            Ok(Transformed::yes(step))
        });
        without.data().map(|step| step.plan)
    }
}

/// `node` if it is a join that waits for each of its partitions, also for one that is dropped.
fn waiting(node: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
    node.downcast_ref::<HashJoinExec>().filter(|join| {
        *join.partition_mode() == PartitionMode::CollectLeft && !join.dynamic_expressions_produced().is_empty()
    })
}

/// `join`, made again, as the optimizer makes one before it hands out filters.
fn without_filter(join: &HashJoinExec) -> DfResult<Arc<dyn ExecutionPlan>> {
    let [left, right] = [join.left(), join.right()].map(Arc::clone);
    HashJoinExecBuilder::new(left, right, join.on.clone(), join.join_type)
        .with_filter(join.filter.clone())
        .with_projection_ref(join.projection.clone())
        .with_partition_mode(join.mode)
        .with_null_equality(join.null_equality)
        .with_null_aware(join.null_aware)
        .with_null_aware_value_keys(join.null_aware_value_keys)
        .with_fetch(join.fetch())
        .build_exec()
}

/// For each input of `node`, whether a partition of it can be skipped, if those of `node` can be as `skipped` says.
fn inputs_skipped(node: &Arc<dyn ExecutionPlan>, skipped: bool) -> Vec<bool> {
    let inputs = node.children().len();
    // These read every partition of their input, whichever of their own is read.
    if node.is::<RepartitionExec>() || node.is::<CoalescePartitionsExec>() || node.is::<SortPreservingMergeExec>() {
        return vec![false; inputs];
    }
    // One build side for all partitions: if it is empty, none of them reads the other side.
    let build_once = node.is::<CrossJoinExec>() || node.is::<NestedLoopJoinExec>();
    if let Some(join) = node.downcast_ref::<HashJoinExec>()
        && *join.partition_mode() == PartitionMode::Partitioned
    {
        return vec![skipped, skipped || join.join_type().empty_build_side_produces_empty_result()];
    }
    if build_once || node.is::<HashJoinExec>() {
        return vec![false, skipped];
    }
    // A union reads all of its inputs. Any other step with several may end without one of them.
    let reads_all = inputs == 1 || node.is::<UnionExec>() || node.is::<InterleaveExec>();
    vec![skipped || !reads_all; inputs]
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};

    /// If this ends, see whether [`super`] is needed any more. The test of our own joins is in `tests/joins.rs`.
    #[tokio::test]
    async fn datafusion_needs_this() {
        let folder = tempfile::tempdir().unwrap();
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
        for (name, ids) in [("few", "range(1, 4)"), ("many", "range(0, 40)")] {
            let file = folder.path().join(format!("{name}.parquet")).display().to_string();
            let copy = format!("COPY (SELECT value AS id FROM {ids}) TO '{file}' STORED AS PARQUET");
            ctx.sql(&copy).await.unwrap().collect().await.unwrap();
            ctx.register_parquet(name, &file, ParquetReadOptions::default()).await.unwrap();
        }
        let a = "(SELECT l.id FROM few l JOIN few r ON l.id < r.id) a";
        let more = "(SELECT l.id FROM many l JOIN few r ON l.id < r.id) o";
        let counts =
            format!("(SELECT m.id, count(*) AS n FROM many m LEFT JOIN {more} ON m.id = o.id GROUP BY m.id) c");
        let b = format!("(SELECT c.id, c.n FROM few f JOIN {counts} ON f.id = c.id) b");
        let joined = ctx.sql(&format!("SELECT a.id, b.n FROM {a} JOIN {b} ON a.id = b.id")).await.unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(3), joined.collect()).await;
        assert!(answer.is_err(), "DataFusion ends this itself");
    }
}
