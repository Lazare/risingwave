// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A join pushed below a per-group operator (`batch_push_join_below_group_ops`).
//!
//! A "latest row per key" relation, `SELECT DISTINCT ON (k) * FROM x ORDER BY k, ts DESC` (a
//! top-n per group), an aggregation grouped by `k` or a window partitioned by `k`, is often joined
//! with a small selection of the keys: `... JOIN t ON x.k = t.u WHERE t.state = 'open'`. The
//! per-group operator still processes every key of `x` and the join drops most of them afterwards.
//! [`JoinBelowGroupOpRule`] moves the join below the operator, so that it only sees the groups that
//! the join keeps:
//!
//! ```text
//! Join(Inner, x.k = t.u)                 TopN(group x.k, order x.ts DESC, limit 1)
//! ├─TopN(group x.k, order ..., limit 1)  └─Join(Inner, x.k = t.u)
//! │ └─x                          =>        ├─x
//! └─t (unique on u, filtered)              └─t
//! ```
//!
//! The join then goes on down, through filters, projections and the branches of a `UNION ALL`,
//! into the per-group operators below (aggregations on the same key, for example).
//!
//! Why the result is the same. Let `G` be the columns that the operator groups (or partitions, or
//! deduplicates) by, and let every column of the operator that the condition of the join reads be
//! one of `G`, of a type whose equal values are identical (see [`is_simple_type`]). All the rows of
//! a group then agree on every column that the condition reads, so the condition has the same value
//! for every row of the group and a given row `r` of the other side `T`:
//!
//! - inner join, `T` unique on the columns that the condition compares with `=` (the unique key
//!   checks of `unique_key_simplify_rule.rs`, a join with a known key included): a group meets at
//!   most one row `r` of `T`. Below the operator, the join keeps all the rows of the group, each
//!   extended with the same `r`, or none of them. The operator sees the same rows in each kept
//!   group (and the same order of them), so it computes the same result for it, extended with `r`;
//! - left semi join: the join keeps all the rows of a group or none of them, whatever the
//!   duplicates of `T`.
//!
//! Per operator: a top-n per group and a deduplication keep the same rows of a kept group; a
//! window function partitioned by `G` (every window function of the operator) sees the same rows
//! of its partition in the same order; an aggregation computes the same aggregates on the same
//! rows, and the columns of `T` are carried by an `internal_last_seen_value` each (they hold one
//! value per group; the calls that nothing reads are pruned), except those that the condition
//! equates with a group key, which are copied from it.
//! A filter or a projection between the join and the operator commutes with an inner or semi
//! join; a `UNION ALL` distributes over it.
//!
//! The condition must not hold an impure expression (evaluated on more rows below the operator)
//! and must compare at least one column of `G` with a column of `T` with `=`.
//!
//! When: the rewrite is exact, but it moves the join below the operator, where it reads every
//! input row of the operator instead of one row per group. It is worth it when the join keeps few
//! of the rows. With estimates of both (statistics and, with
//! `batch_cardinality_feedback_learning`, the learned ratios), the join is pushed when its
//! estimated output is at most [`SELECTIVE_JOIN_RATIO`] of the input of the operator. Without
//! them, only when `T` is restricted (a filter, a scan predicate or a semi join somewhere in it,
//! see [`is_restricted`]: a conjunct `IS NOT NULL`, which the planner derives on join keys, and a
//! limit do not count) and the condition equates every column of `G` with a column of `T`. An
//! aggregation is never pushed below an inner join with a whole table without filter, where
//! `AggJoinTransposeRule` (`batch_push_agg_below_join`) does the opposite.
//!
//! Through a `UNION ALL`, the join is put on every branch, which then evaluates `T` once each:
//! only when every column of `T` is the same in every evaluation (see [`unstable_columns`]).
//!
//! Batch only. In a streaming job the join below the operator would keep every input row of the
//! operator in its state, instead of one row (or one aggregated value) per group: not a reduction
//! of the state in general.
//!
//! # Semi join copy (`batch_semi_join_below_group_ops`)
//!
//! An inner join whose other side `T` is not unique on the compared columns cannot go below the
//! operator: a group would meet several rows of `T` and be computed once per row. The join then
//! stays where it is, and a left semi join of the operator's side with `T` on the equalities of
//! the condition between a column of each side (all of them, or else one of them alone) goes
//! below the operator instead, as above:
//!
//! ```text
//! Join(Inner, x.k = t.u)                 Join(Inner, x.k = t.u)
//! ├─TopN(group x.k, ...)                 ├─TopN(group x.k, ...)
//! │ └─x                          =>      │ └─Join(LeftSemi, x.k = t.u)
//! └─t (not unique on u)                  │   ├─x
//!                                        │   └─t
//!                                        └─t
//! ```
//!
//! Why the result is the same. The copy's condition `c` is a conjunction of conjuncts of the
//! condition `on` of the join, so `on(l, r)` implies `c(l, r)`. Below the operator, the semi join
//! keeps all the rows of a group or none (see above): the operator computes the same result for
//! each kept group, and nothing for the others. A row `l` of the operator's output that the join
//! above matches with some row `r` (`on(l, r)`) belongs to a group whose rows satisfy `c` with the
//! same `r` (`c` reads only group columns of `l`): its group is kept. A group that the copy drops
//! has no row `r` with `c`, hence none with `on`: the join above drops its rows anyway. The join
//! above sees the same rows that it keeps, and outputs the same result.
//!
//! `T` is evaluated twice (the copy and the join), and the argument above needs, for every row `r`
//! of the evaluation that the join reads, a row of the copy's evaluation equal to `r` on the
//! columns that `c` compares. So the copy is only made when `T` is deterministic on those columns
//! ([`unstable_columns`]): no impure expression anywhere in `T`, no limit or top-n of the whole
//! input, no top-n per group, deduplication or window function without a total order whose
//! arbitrary columns are read in `T` or compared, no order-sensitive aggregate (`first_value`,
//! `string_agg`, a sum of floats...) read in the same way, and only table scans (one snapshot per
//! query), constant rows and the usual relational operators. Otherwise two evaluations may differ
//! (`LIMIT` without `ORDER BY`, `random()`, an unordered `DISTINCT ON`), and the copy may drop a
//! group that the join above matches: a result that no single evaluation of `T` gives.
//!
//! Cost. The copy is one more evaluation of `T`; it pays when it removes more rows from the input
//! of the operator than `T` reads. With estimates: the estimated output of the copy is at most
//! [`SELECTIVE_JOIN_RATIO`] of the input of the operator, and the rows that `T` reads are at most
//! the rows that the copy removes (`input - joined`). Without estimates, `T` must be cheap by its
//! shape ([`is_cheap`]): at most two scans, no aggregation, top-n, window or union (so no copy
//! inside it), each scan restricted itself or read by key from a restricted one (a lookup join;
//! a join on a column that is not the key of an unrestricted table reads all of it). The rows
//! that `T` reads ([`estimated_read_rows`]) count every table in full on both sides of its joins,
//! but a side read by key.
//! Through a `UNION ALL`: when every branch reaches a per-group operator, one copy below each of
//! them (identical copies, the same `T` on the same columns, which
//! `batch_share_identical_subplans` may compute once when they are in the same stage); when only
//! some branches do, one semi join on the union instead, right below the operator above it. The
//! copies made are not pushed further by the join rule in the same stage, and a copy already made
//! (found by the tables that its `T` scans, which survive the column pruning and the predicate
//! pushdown) is not made again.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashSet};
use std::sync::Mutex;

use fixedbitset::FixedBitSet;
use risingwave_common::types::DataType;
use risingwave_expr::aggregate::{AggType, PbAggKind};
use risingwave_expr::window_function::{FrameBounds, WindowFuncKind};
use risingwave_pb::plan_common::JoinType;

use super::constant_key_join_rule::{SMALL_BROADCAST_ROWS, is_provably_small};
use super::cost_based_join_ordering_rule::{
    equi_join_columns, estimated_read_rows, estimated_rows, is_read_by_key,
};
use super::never_true_predicate_rule::is_simple_type;
use super::prelude::{PlanRef, *};
use super::unique_key_simplify_rule::{is_unique_on_compared_columns, unique_keys_of};
use crate::expr::{Expr, ExprImpl, ExprRewriter, ExprType, InputRef};
use crate::optimizer::plan_node::generic::{GenericPlanRef, PlanAggCall};
use crate::optimizer::plan_node::{
    LogicalAgg, LogicalFilter, LogicalJoin, LogicalProject, LogicalUnion, PlanNodeId, PlanTreeNode,
    PlanTreeNodeBinary, PlanTreeNodeUnary,
};
use crate::utils::Condition;

/// The largest ratio of the estimated output rows of the join to the input rows of the per-group
/// operator for which the join is pushed below the operator.
pub const SELECTIVE_JOIN_RATIO: f64 = 0.25;

/// Pushes an inner or left semi join below a per-group operator of one of its sides (a top-n per
/// group, a deduplication, a window partitioned by the group, an aggregation), when the condition
/// only reads the group columns of that side. See the module documentation.
pub struct JoinBelowGroupOpRule {
    /// `batch_push_join_below_group_ops`: the join itself goes below the operator.
    push_join: bool,
    /// `batch_semi_join_below_group_ops`: a semi join copy of an inner join goes below the
    /// operator, when the join itself does not.
    copy_semi_join: bool,
    /// The semi join copies made by this rule (one rule per stage): the join rule does not push
    /// them further down, into the branches of a union for example (one copy per join and `T`).
    copies: Mutex<HashSet<PlanNodeId>>,
}

impl JoinBelowGroupOpRule {
    pub fn create_with(push_join: bool, copy_semi_join: bool) -> BoxedRule {
        Box::new(JoinBelowGroupOpRule {
            push_join,
            copy_semi_join,
            copies: Mutex::new(HashSet::new()),
        })
    }
}

impl Rule<Logical> for JoinBelowGroupOpRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let join = plan.as_logical_join()?;
        if join.should_be_temporal_join() || join.on().conjunctions.iter().any(|e| e.is_impure()) {
            return None;
        }
        let pushed = if self.push_join {
            match join.join_type() {
                JoinType::Inner => push_left(join).or_else(|| push_left(&swap(join))),
                JoinType::LeftSemi if !self.copies.lock().unwrap().contains(&plan.id()) => {
                    push_left(join)
                }
                _ => None,
            }
        } else {
            None
        };
        pushed.or_else(|| {
            if !self.copy_semi_join || join.join_type() != JoinType::Inner {
                return None;
            }
            let (copied, copies) = copy_semi_left(join).or_else(|| copy_semi_left(&swap(join)))?;
            self.copies.lock().unwrap().extend(copies);
            Some(copied)
        })
    }
}

/// Renames the columns read by an expression.
struct MapRefs<F: Fn(usize) -> usize>(F);

impl<F: Fn(usize) -> usize> ExprRewriter for MapRefs<F> {
    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        InputRef::new((self.0)(input_ref.index()), input_ref.return_type()).into()
    }
}

/// The same inner join with its sides swapped.
fn swap(join: &LogicalJoin) -> LogicalJoin {
    let left_len = join.left().schema().len();
    let right_len = join.right().schema().len();
    let map = |i: usize| {
        if i < left_len {
            i + right_len
        } else {
            i - left_len
        }
    };
    let on = join.on().clone().rewrite_expr(&mut MapRefs(map));
    let output = join.output_indices().iter().map(|&i| map(i)).collect();
    LogicalJoin::with_output_indices(join.right(), join.left(), JoinType::Inner, on, output)
}

/// Pushes the join below the per-group operators of its left side.
fn push_left(join: &LogicalJoin) -> Option<PlanRef> {
    let left = join.left();
    let right = join.right();
    let inner = join.join_type() == JoinType::Inner;
    let push = Push {
        join_type: join.join_type(),
        copy: false,
        right_types: right.schema().data_types(),
        right_restricted: is_restricted(&right),
        right_cheap: false,
        right_stable: unstable_columns(&right).is_some_and(|unstable| unstable.is_clear()),
        right_whole_table: reads_whole_table(&right),
        right,
        made: RefCell::new(vec![]),
    };
    // A group meets at most one row of the other side.
    if inner && !is_unique_on_compared_columns(join).1 {
        return None;
    }
    let sunk = push.sink(&left, join.on())?;
    let types = sunk.schema().data_types();
    let exprs = join
        .output_indices()
        .iter()
        .map(|&i| InputRef::new(i, types[i].clone()).into())
        .collect();
    Some(LogicalProject::create(sunk, exprs))
}

/// `batch_semi_join_below_group_ops`: the inner join with, below the per-group operators of its
/// left side, a left semi join with its right side on the equalities of its condition between a
/// column of each side (all of them, or else one alone), and the semi joins made. See the module
/// documentation.
fn copy_semi_left(join: &LogicalJoin) -> Option<(PlanRef, Vec<PlanNodeId>)> {
    let left = join.left();
    let right = join.right();
    let left_len = left.schema().len();
    // `T` is evaluated twice: the columns that the copy compares must be the same in both
    // evaluations.
    let unstable = unstable_columns(&right)?;
    let equalities: Vec<ExprImpl> = join
        .on()
        .conjunctions
        .iter()
        .filter(|expr| {
            expr.as_eq_cond()
                .or_else(|| expr.as_is_not_distinct_from_cond())
                .is_some_and(|(a, b)| {
                    a.index() < left_len
                        && b.index() >= left_len
                        && !unstable.contains(b.index() - left_len)
                })
        })
        .cloned()
        .collect();
    if equalities.is_empty() || has_semi_copy(&left, &scanned_tables(&right)) {
        return None;
    }
    let push = Push {
        join_type: JoinType::LeftSemi,
        copy: true,
        right_types: right.schema().data_types(),
        right_restricted: is_restricted(&right),
        right_cheap: is_cheap(&right),
        right_stable: unstable.is_clear(),
        right_whole_table: reads_whole_table(&right),
        right: right.clone(),
        made: RefCell::new(vec![]),
    };
    let mut candidates = vec![equalities.clone()];
    if equalities.len() > 1 {
        candidates.extend(equalities.into_iter().map(|e| vec![e]));
    }
    // The semi join keeps the columns of the left side: the inner join reads them as before.
    let sunk = candidates
        .into_iter()
        .find_map(|conjunctions| push.sink(&left, &Condition { conjunctions }))?;
    let copied = LogicalJoin::with_output_indices(
        sunk,
        right,
        JoinType::Inner,
        join.on().clone(),
        join.output_indices().clone(),
    )
    .into();
    Some((copied, push.made.into_inner()))
}

/// Whether `plan` already holds, through projections, filters, unions, per-group operators and
/// other semi joins, a left semi join whose right side scans the tables `tables`: a copy made
/// before, not made again. The tables that a relation scans are its fingerprint: the column
/// pruning and the predicate pushdown change the copy after it is made, not the tables it reads.
fn has_semi_copy(plan: &PlanRef, tables: &[u32]) -> bool {
    if let Some(join) = plan.as_logical_join() {
        return join.join_type() == JoinType::LeftSemi
            && (scanned_tables(&join.right()) == tables || has_semi_copy(&join.left(), tables));
    }
    if plan.as_logical_project().is_some()
        || plan.as_logical_filter().is_some()
        || plan.as_logical_union().is_some()
        || GroupOp::of(plan).is_some()
    {
        return plan
            .inputs()
            .iter()
            .any(|input| has_semi_copy(input, tables));
    }
    false
}

/// The ids of the tables that `plan` scans, sorted, with repetitions.
fn scanned_tables(plan: &PlanRef) -> Vec<u32> {
    fn collect(plan: &PlanRef, tables: &mut Vec<u32>) {
        if let Some(scan) = plan.as_logical_scan() {
            tables.push(scan.table().id.as_raw_id());
        }
        for input in plan.inputs() {
            collect(&input, tables);
        }
    }
    let mut tables = vec![];
    collect(plan, &mut tables);
    tables.sort_unstable();
    tables
}

/// What stays the same while the join goes down its left side.
struct Push {
    /// `Inner` or `LeftSemi`.
    join_type: JoinType,
    /// Whether the join is a semi join copy of an inner join that stays above
    /// (`batch_semi_join_below_group_ops`).
    copy: bool,
    /// The right side.
    right: PlanRef,
    right_types: Vec<DataType>,
    /// Whether the right side is restricted (see [`is_restricted`]).
    right_restricted: bool,
    /// Whether the right side is cheap to evaluate once more (see [`is_cheap`]), for a copy.
    right_cheap: bool,
    /// Whether every column of the right side is the same in every evaluation of it (see
    /// [`unstable_columns`]): the join may then be put on every branch of a union.
    right_stable: bool,
    /// Whether the right side reads a whole table without filter.
    right_whole_table: bool,
    /// The joins made by [`Self::plain_join`].
    made: RefCell<Vec<PlanNodeId>>,
}

/// A per-group operator: its input, and the columns it groups by, as pairs (output column, input
/// column).
struct GroupOp {
    input: PlanRef,
    group: Vec<(usize, usize)>,
}

impl GroupOp {
    fn of(plan: &PlanRef) -> Option<GroupOp> {
        let (input, group): (PlanRef, Vec<(usize, usize)>) =
            if let Some(top_n) = plan.as_logical_top_n() {
                (
                    top_n.input(),
                    top_n.group_key().iter().map(|&c| (c, c)).collect(),
                )
            } else if let Some(dedup) = plan.as_logical_dedup() {
                (
                    dedup.input(),
                    dedup.dedup_cols().iter().map(|&c| (c, c)).collect(),
                )
            } else if let Some(over_window) = plan.as_logical_over_window() {
                // The columns that partition every window function.
                let mut common: Option<BTreeSet<usize>> = None;
                for function in over_window.window_functions() {
                    let columns: BTreeSet<usize> =
                        function.partition_by.iter().map(|i| i.index()).collect();
                    common = Some(match common {
                        None => columns,
                        Some(c) => c.intersection(&columns).copied().collect(),
                    });
                }
                (
                    over_window.input(),
                    common?.into_iter().map(|c| (c, c)).collect(),
                )
            } else {
                let agg = plan.as_logical_agg()?;
                if !agg.grouping_sets().is_empty() {
                    return None;
                }
                (agg.input(), agg.group_key().indices().enumerate().collect())
            };
        (!group.is_empty()).then_some(GroupOp { input, group })
    }

    fn input_of(&self, output: usize) -> Option<usize> {
        self.group
            .iter()
            .find(|(o, _)| *o == output)
            .map(|&(_, i)| i)
    }
}

impl Push {
    fn right_len(&self) -> usize {
        self.right_types.len()
    }

    fn inner(&self) -> bool {
        self.join_type == JoinType::Inner
    }

    /// `on`, over the columns of a left side of `left_len` columns and of the right side, over
    /// those of a new left side of `new_left_len` columns, the left columns renamed by `map`.
    fn remap(
        &self,
        on: &Condition,
        left_len: usize,
        new_left_len: usize,
        map: impl Fn(usize) -> usize,
    ) -> Condition {
        on.clone().rewrite_expr(&mut MapRefs(|i| {
            if i < left_len {
                map(i)
            } else {
                new_left_len + i - left_len
            }
        }))
    }

    /// The columns of the right side, after `offset` columns of a left side (inner join only).
    fn right_refs(&self, offset: usize) -> Vec<ExprImpl> {
        if !self.inner() {
            return vec![];
        }
        self.right_types
            .iter()
            .enumerate()
            .map(|(j, t)| InputRef::new(offset + j, t.clone()).into())
            .collect()
    }

    /// The join of `left` with the right side as it is, with all the columns of both sides.
    fn plain_join(&self, left: &PlanRef, on: &Condition) -> PlanRef {
        let join: PlanRef =
            LogicalJoin::new(left.clone(), self.right.clone(), self.join_type, on.clone()).into();
        self.made.borrow_mut().push(join.id());
        join
    }

    /// The join of `left` with the right side on `on` (over the columns of `left`, then of the
    /// right side), with the columns of `left` then (inner join) of the right side, computed with
    /// the join below the per-group operators of `left`. A column of the right side that is not
    /// required may hold `NULL` instead. `None` when the join reaches no per-group operator, or
    /// should not go below it.
    fn sink(&self, left: &PlanRef, on: &Condition) -> Option<PlanRef> {
        let left_len = left.schema().len();
        let read = on.collect_input_refs(left_len + self.right_len());
        if let Some(project) = left.as_logical_project() {
            let input = project.input();
            let input_len = input.schema().len();
            // The columns that the condition reads must be columns of the input.
            let mut map = vec![0; left_len];
            for c in read.ones().filter(|&c| c < left_len) {
                map[c] = project.exprs()[c].as_input_ref()?.index();
            }
            let on = self.remap(on, left_len, input_len, |c| map[c]);
            let below = self.sink(&input, &on)?;
            let mut exprs = project.exprs().clone();
            exprs.extend(self.right_refs(input_len));
            return Some(LogicalProject::new(below, exprs).into());
        }
        if let Some(filter) = left.as_logical_filter() {
            let below = self.sink(&filter.input(), on)?;
            return Some(LogicalFilter::new(below, filter.predicate().clone()).into());
        }
        if let Some(union) = left.as_logical_union() {
            if !union.all() || union.source_col().is_some() {
                return None;
            }
            if self.copy {
                // A copy below the per-group operator of each branch that reaches one and passes
                // its own test (estimates or bound on the reads): it reduces the operators of that
                // branch (a top-n over a union of aggregations on the key: the aggregations). A
                // copy is only a reduction, so the other branches are left as they are. The
                // copies are identical (the same `T` compared on the same columns), so that
                // `batch_share_identical_subplans` may compute `T` once for those in the same
                // stage. When no branch takes one, the caller puts one semi join on the union,
                // right below the operator above it, if that passes its own test.
                let inputs = union.inputs();
                let mut sunk_any = false;
                let branches = inputs
                    .iter()
                    .map(|branch| match self.sink(branch, on) {
                        Some(sunk) => {
                            sunk_any = true;
                            sunk
                        }
                        None => branch.clone(),
                    })
                    .collect();
                return sunk_any.then(|| LogicalUnion::create(true, branches));
            }
            // The join is put on every branch: each one evaluates the right side.
            if !self.right_stable {
                return None;
            }
            let mut pushed = false;
            let branches = union
                .inputs()
                .iter()
                .map(|branch| match self.sink(branch, on) {
                    Some(sunk) => {
                        pushed = true;
                        sunk
                    }
                    None => self.plain_join(branch, on),
                })
                .collect();
            return pushed.then(|| LogicalUnion::create(true, branches));
        }

        let op = GroupOp::of(left)?;
        let left_types = left.schema().data_types();
        // Every column of the operator that the condition reads is a group column, of a type whose
        // equal values are identical.
        for c in read.ones().filter(|&c| c < left_len) {
            if op.input_of(c).is_none() || !is_simple_type(&left_types[c]) {
                return None;
            }
        }
        // The group columns compared with `=` to a column of the right side, and for each column
        // of the right side, a group column equal to it.
        let mut equated = BTreeSet::new();
        let mut right_equal: Vec<Option<usize>> = vec![None; self.right_len()];
        for expr in &on.conjunctions {
            if let Some((a, b)) = expr
                .as_eq_cond()
                .or_else(|| expr.as_is_not_distinct_from_cond())
                && a.index() < left_len
                && b.index() >= left_len
            {
                equated.insert(a.index());
                right_equal[b.index() - left_len].get_or_insert(a.index());
            }
        }
        if equated.is_empty() {
            return None;
        }
        let is_agg = left.as_logical_agg().is_some();
        if is_agg && self.inner() && self.right_whole_table {
            return None;
        }
        let full_key = op.group.iter().all(|(o, _)| equated.contains(o));
        let input = op.input.clone();
        let input_len = input.schema().len();
        let on = self.remap(on, left_len, input_len, |c| op.input_of(c).unwrap());
        let below = if self.copy {
            // A copy: a lower placement (below the operators of the branches of a union, each
            // with its own test) first, else right below this operator if that passes its test.
            match self.sink(&input, &on) {
                Some(below) => below,
                None if self.worth_pushing(&input, &on, full_key) => self.plain_join(&input, &on),
                None => return None,
            }
        } else {
            if !self.worth_pushing(&input, &on, full_key) {
                return None;
            }
            self.sink(&input, &on)
                .unwrap_or_else(|| self.plain_join(&input, &on))
        };
        let right_len = self.right_len();

        if let Some(agg) = left.as_logical_agg() {
            let group_len = agg.group_key().len();
            let call_len = agg.agg_calls().len();
            // The columns of the right side that no group column equals: one value per group,
            // kept by an `internal_last_seen_value` (pruned when it is not read above).
            let carried: Vec<usize> = (0..right_len)
                .filter(|&j| self.inner() && right_equal[j].is_none())
                .collect();
            let mut core = agg.core().clone();
            for &j in &carried {
                let data_type = self.right_types[j].clone();
                core.agg_calls.push(PlanAggCall {
                    agg_type: PbAggKind::InternalLastSeenValue.into(),
                    return_type: data_type.clone(),
                    inputs: vec![InputRef::new(input_len + j, data_type)],
                    distinct: false,
                    order_by: vec![],
                    filter: Condition::true_cond(),
                    direct_args: vec![],
                });
            }
            core.input = below;
            let new_agg: PlanRef = LogicalAgg::from(core).into();
            let types = new_agg.schema().data_types();
            // The output of the aggregation, then the columns of the right side.
            let mut exprs: Vec<ExprImpl> = (0..group_len + call_len)
                .map(|i| InputRef::new(i, types[i].clone()).into())
                .collect();
            if self.inner() {
                for (j, equal) in right_equal.iter().enumerate() {
                    let index = match *equal {
                        // Equal to the group column `c` (an output column of the aggregation
                        // below `group_len`), of a type whose equal values are identical.
                        Some(c) => c,
                        None => {
                            group_len + call_len + carried.iter().position(|&a| a == j).unwrap()
                        }
                    };
                    exprs.push(InputRef::new(index, types[index].clone()).into());
                }
            }
            return Some(LogicalProject::new(new_agg, exprs).into());
        }

        // A top-n, a deduplication or a window: the rows go through with their columns.
        let new_op = left.clone_root_with_inputs(&[below]);
        if left.as_logical_over_window().is_some() && self.inner() {
            // The window functions come after the columns of the right side: put them back after
            // the columns of the input.
            let types = new_op.schema().data_types();
            let exprs = (0..input_len)
                .chain(input_len + right_len..types.len())
                .chain(input_len..input_len + right_len)
                .map(|i| InputRef::new(i, types[i].clone()).into())
                .collect();
            return Some(LogicalProject::new(new_op, exprs).into());
        }
        Some(new_op)
    }

    /// The bound of a copy without estimates of the join (`T` cheap by its shape): when the tables
    /// of `T` have statistics, `T` must read at most [`SELECTIVE_JOIN_RATIO`] of the rows that the
    /// input of the operator reads, or be provably small (at most `SMALL_BROADCAST_ROWS` rows, as
    /// for the broadcast of a cross join). Without statistics of `T`, its shape decides.
    fn reads_little_without_estimates(&self, input: &PlanRef) -> bool {
        let Some(read) = estimated_read_rows(&self.right) else {
            return true;
        };
        read <= SMALL_BROADCAST_ROWS as f64
            || is_provably_small(&self.right)
            || estimated_read_rows(input)
                .is_some_and(|input_read| read <= SELECTIVE_JOIN_RATIO * input_read)
    }

    /// Whether the join is worth computing below a per-group operator of input `input`.
    fn worth_pushing(&self, input: &PlanRef, on: &Condition, full_key: bool) -> bool {
        // A semi join keeps at most the rows that the inner join outputs: its estimate is that of
        // the inner join (the estimate of a semi join is a fixed fraction of its input).
        let joined: PlanRef = LogicalJoin::new(
            input.clone(),
            self.right.clone(),
            JoinType::Inner,
            on.clone(),
        )
        .into();
        match (estimated_rows(input), estimated_rows(&joined)) {
            (Some(rows), Some(joined_rows)) => {
                joined_rows <= SELECTIVE_JOIN_RATIO * rows
                    // A copy evaluates the right side once more (one copy per join): the rows
                    // that it reads must not exceed the rows that the copy removes.
                    && (!self.copy
                        || estimated_read_rows(&self.right)
                            .is_some_and(|read| read <= rows - joined_rows))
            }
            _ if self.copy => {
                self.right_cheap && full_key && self.reads_little_without_estimates(input)
            }
            _ => self.right_restricted && full_key,
        }
    }
}

/// Whether `condition` restricts the rows: a conjunct other than `IS NOT NULL` (which the planner
/// derives on the keys of joins, and which removes few rows in general).
fn restricts(condition: &Condition) -> bool {
    condition.conjunctions.iter().any(|expr| {
        !expr
            .as_function_call()
            .is_some_and(|call| call.func_type() == ExprType::IsNotNull)
    })
}

/// Whether `plan` holds a restriction of the rows it reads: a filter or a scan predicate (see
/// [`restricts`]), constant rows, or a semi or anti join, possibly below projections, limits and
/// inner joins. A limit is not a restriction: it does not make a relation selective on the keys
/// that a join compares, and a limit without order is not deterministic.
fn is_restricted(plan: &PlanRef) -> bool {
    if plan.as_logical_values().is_some() {
        return true;
    }
    if let Some(filter) = plan.as_logical_filter() {
        return restricts(filter.predicate()) || is_restricted(&filter.input());
    }
    if let Some(scan) = plan.as_logical_scan() {
        return restricts(scan.predicate());
    }
    if let Some(project) = plan.as_logical_project() {
        return is_restricted(&project.input());
    }
    if let Some(limit) = plan.as_logical_limit() {
        return is_restricted(&limit.input());
    }
    if let Some(join) = plan.as_logical_join() {
        return match join.join_type() {
            JoinType::Inner => is_restricted(&join.left()) || is_restricted(&join.right()),
            JoinType::LeftSemi | JoinType::RightSemi | JoinType::LeftAnti | JoinType::RightAnti => {
                true
            }
            _ => false,
        };
    }
    false
}

/// Whether `plan` reads a whole table, through projections only, without filter.
fn reads_whole_table(plan: &PlanRef) -> bool {
    let mut node = plan.clone();
    while let Some(project) = node.as_logical_project() {
        node = project.input();
    }
    node.as_logical_scan()
        .is_some_and(|scan| scan.predicate().always_true() && scan.as_of().is_none())
}

/// The largest number of scans of a relation that a semi join copy evaluates once more without
/// estimates (see [`is_cheap`]).
const CHEAP_SCANS: usize = 2;

/// The shape of a relation, for [`is_cheap`]: the number of tables it scans, and whether its rows
/// are restricted (every scan restricted itself or read by key from a restricted one).
struct Shape {
    scans: usize,
    restricted: bool,
}

/// Without estimates: whether evaluating `plan` once more is cheap by its shape. At most
/// [`CHEAP_SCANS`] scans, through projections, filters and inner or semi joins only (no
/// aggregation, top-n, deduplication, window, union, and so no semi join copy made by this rule,
/// which goes below one of them), and every scan restricted itself (see [`restricts`]) or read by
/// key from a restricted relation (see [`is_read_by_key`]): a restricted dimension joined to an
/// unrestricted table on a column that is not its key reads the whole table.
fn is_cheap(plan: &PlanRef) -> bool {
    fn shape(plan: &PlanRef) -> Option<Shape> {
        if let Some(scan) = plan.as_logical_scan() {
            return Some(Shape {
                scans: 1,
                restricted: restricts(scan.predicate()),
            });
        }
        if plan.as_logical_values().is_some() {
            return Some(Shape {
                scans: 0,
                restricted: true,
            });
        }
        if let Some(project) = plan.as_logical_project() {
            return shape(&project.input());
        }
        if let Some(filter) = plan.as_logical_filter() {
            let mut input = shape(&filter.input())?;
            input.restricted |= restricts(filter.predicate());
            return Some(input);
        }
        let join = plan.as_logical_join()?;
        if !matches!(
            join.join_type(),
            JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi
        ) {
            return None;
        }
        let left = shape(&join.left())?;
        let right = shape(&join.right())?;
        let (left_columns, right_columns) = equi_join_columns(join);
        // Both sides restricted, or the side that is not read by key from the restricted one
        // (a lookup join): a join on other columns of an unrestricted side scans all of it. A
        // lookup join reads its right side by key; an inner join may be swapped.
        let restricted = (left.restricted && right.restricted)
            || (left.restricted && is_read_by_key(&join.right(), &right_columns))
            || (join.join_type() != JoinType::LeftSemi
                && right.restricted
                && is_read_by_key(&join.left(), &left_columns));
        restricted.then_some(Shape {
            scans: left.scans + right.scans,
            restricted,
        })
    }
    shape(plan).is_some_and(|shape| shape.restricted && shape.scans <= CHEAP_SCANS)
}

/// Whether one of the expressions holds an impure function.
fn any_impure<'a>(exprs: impl IntoIterator<Item = &'a ExprImpl>) -> bool {
    exprs.into_iter().any(|expr| expr.is_impure())
}

/// Whether an expression reads one of the columns `columns`.
fn reads_any(expr: &ExprImpl, columns: &FixedBitSet) -> bool {
    expr.collect_input_refs(columns.len())
        .intersection(columns)
        .next()
        .is_some()
}

/// Whether the aggregate gives the same result whatever the order of its input rows: the order
/// of the rows of a group may differ between two evaluations. Not `first_value`, `string_agg`,
/// `array_agg`..., nor a sum or an average of floats (rounded in the order of the rows).
fn is_order_insensitive(agg_type: &AggType, input_types: &[DataType]) -> bool {
    let AggType::Builtin(kind) = agg_type else {
        return false;
    };
    match kind {
        PbAggKind::Count
        | PbAggKind::Min
        | PbAggKind::Max
        | PbAggKind::BoolAnd
        | PbAggKind::BoolOr
        | PbAggKind::BitAnd
        | PbAggKind::BitOr
        | PbAggKind::BitXor => true,
        PbAggKind::Sum | PbAggKind::Sum0 | PbAggKind::Avg => input_types
            .iter()
            .all(|t| !matches!(t, DataType::Float32 | DataType::Float64)),
        _ => false,
    }
}

/// Whether `columns` (with the group columns of the operator) order the rows of `input` totally:
/// they hold a unique key of `input`.
fn orders_totally(input: &PlanRef, columns: &BTreeSet<usize>) -> bool {
    unique_keys_of(input)
        .iter()
        .any(|key| key.is_subset(columns))
}

/// The output columns of `plan` whose values may differ between two evaluations of `plan` in the
/// same query, the projection of its rows on the other columns being the same in both. `None`
/// when two evaluations may differ in another way: an impure expression, a limit or a top-n of
/// the whole input, a filter, a join condition or a group key that reads a column that may differ,
/// or an operator that this analysis does not know (a source, a system table, a table function...).
///
/// The columns that may differ: those of a top-n per group without a total order (or `WITH
/// TIES`) and of a deduplication without a key, but their group columns; a window function that
/// depends on the order of the rows of its partition when that order is not total; an
/// order-sensitive aggregate (see [`is_order_insensitive`]); and every expression that reads one of
/// them. A table scan reads the snapshot of the query, the same in both evaluations.
pub(super) fn unstable_columns(plan: &PlanRef) -> Option<FixedBitSet> {
    let len = plan.schema().len();
    let mut out = FixedBitSet::with_capacity(len);
    if let Some(scan) = plan.as_logical_scan() {
        return (!any_impure(&scan.predicate().conjunctions)).then_some(out);
    }
    if let Some(values) = plan.as_logical_values() {
        return (!any_impure(values.rows().iter().flatten())).then_some(out);
    }
    let inputs = plan
        .inputs()
        .iter()
        .map(unstable_columns)
        .collect::<Option<Vec<_>>>()?;

    if let Some(project) = plan.as_logical_project() {
        if any_impure(project.exprs()) {
            return None;
        }
        for (i, expr) in project.exprs().iter().enumerate() {
            if reads_any(expr, &inputs[0]) {
                out.insert(i);
            }
        }
        return Some(out);
    }
    if let Some(filter) = plan.as_logical_filter() {
        let predicate = &filter.predicate().conjunctions;
        if any_impure(predicate) || predicate.iter().any(|e| reads_any(e, &inputs[0])) {
            return None;
        }
        return Some(inputs[0].clone());
    }
    if let Some(join) = plan.as_logical_join() {
        let left_len = join.left().schema().len();
        let mut internal = FixedBitSet::with_capacity(left_len + join.right().schema().len());
        inputs[0].ones().for_each(|c| internal.insert(c));
        inputs[1].ones().for_each(|c| internal.insert(left_len + c));
        let on = &join.on().conjunctions;
        if any_impure(on) || on.iter().any(|e| reads_any(e, &internal)) {
            return None;
        }
        for (o, &i) in join.output_indices().iter().enumerate() {
            if internal.contains(i) {
                out.insert(o);
            }
        }
        return Some(out);
    }
    if let Some(agg) = plan.as_logical_agg() {
        let input = &inputs[0];
        let group_len = agg.group_key().len();
        if !agg.grouping_sets().is_empty()
            || len != group_len + agg.agg_calls().len()
            || agg.group_key().indices().any(|c| input.contains(c))
            || agg
                .agg_calls()
                .iter()
                .any(|call| any_impure(&call.filter.conjunctions))
        {
            return None;
        }
        let input_types = agg.input().schema().data_types();
        for (j, call) in agg.agg_calls().iter().enumerate() {
            let types: Vec<DataType> = call
                .inputs
                .iter()
                .map(|i| input_types[i.index()].clone())
                .collect();
            let unstable = call.inputs.iter().any(|i| input.contains(i.index()))
                || call.order_by.iter().any(|o| input.contains(o.column_index))
                || call.filter.conjunctions.iter().any(|e| reads_any(e, input))
                || !is_order_insensitive(&call.agg_type, &types);
            if unstable {
                out.insert(group_len + j);
            }
        }
        return Some(out);
    }
    if let Some(top_n) = plan.as_logical_top_n() {
        let input = &inputs[0];
        // A top-n of the whole input, as a limit: excluded.
        if top_n.group_key().is_empty() {
            return None;
        }
        let ordered: BTreeSet<usize> = top_n
            .group_key()
            .iter()
            .copied()
            .chain(
                top_n
                    .topn_order()
                    .column_orders
                    .iter()
                    .map(|o| o.column_index),
            )
            .collect();
        if ordered.iter().any(|&c| input.contains(c)) {
            return None;
        }
        out.union_with(input);
        // `WITH TIES` keeps all the rows of the last rank: the same rows in any order.
        if !top_n.limit_attr().with_ties() && !orders_totally(&top_n.input(), &ordered) {
            (0..len)
                .filter(|c| !top_n.group_key().contains(c))
                .for_each(|c| out.insert(c));
        }
        return Some(out);
    }
    if let Some(dedup) = plan.as_logical_dedup() {
        let input = &inputs[0];
        let cols: BTreeSet<usize> = dedup.dedup_cols().iter().copied().collect();
        if cols.iter().any(|&c| input.contains(c)) {
            return None;
        }
        out.union_with(input);
        if !orders_totally(&dedup.input(), &cols) {
            (0..len)
                .filter(|c| !cols.contains(c))
                .for_each(|c| out.insert(c));
        }
        return Some(out);
    }
    if let Some(over_window) = plan.as_logical_over_window() {
        let input = &inputs[0];
        let input_len = over_window.input().schema().len();
        let input_types = over_window.input().schema().data_types();
        out.union_with(input);
        for (j, function) in over_window.window_functions().iter().enumerate() {
            let keyed: BTreeSet<usize> = function
                .partition_by
                .iter()
                .map(|c| c.index())
                .chain(function.order_by.iter().map(|o| o.column_index))
                .collect();
            let total = orders_totally(&over_window.input(), &keyed);
            let stable = !keyed.iter().any(|&c| input.contains(c))
                && !function.args.iter().any(|a| input.contains(a.index()))
                && match &function.kind {
                    // Equal ranks to the rows that tie.
                    WindowFuncKind::Rank | WindowFuncKind::DenseRank => true,
                    WindowFuncKind::RowNumber | WindowFuncKind::Lag | WindowFuncKind::Lead => total,
                    // A `RANGE` frame holds all the rows that tie with its bounds.
                    WindowFuncKind::Aggregate(agg_type) => {
                        let types: Vec<DataType> = function
                            .args
                            .iter()
                            .map(|a| input_types[a.index()].clone())
                            .collect();
                        total
                            || (is_order_insensitive(agg_type, &types)
                                && matches!(function.frame.bounds, FrameBounds::Range(_)))
                    }
                };
            if !stable {
                out.insert(input_len + j);
            }
        }
        return Some(out);
    }
    if let Some(union) = plan.as_logical_union() {
        if union.source_col().is_some() {
            return None;
        }
        inputs.iter().for_each(|input| out.union_with(input));
        // A union without `ALL` removes the duplicates on all the columns.
        if !union.all() && !out.is_clear() {
            return None;
        }
        return Some(out);
    }
    None
}
