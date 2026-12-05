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

use risingwave_pb::plan_common::JoinType;

use super::column_facts_simplify_rule::{ColumnFacts, column_facts, expr_facts};
use super::cost_based_join_ordering_rule::{estimated_rows, relation_cost, table_rows};
use super::join_commute_rule::swap_join_sides;
use super::prelude::{PlanRef, *};
use super::row_bound::row_count_upper_bound;
use super::unique_key_simplify_rule::unique_keys_of;
use crate::expr::{Expr, ExprImpl, ExprType, InputRef};
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{LogicalJoin, PlanTreeNodeBinary, PlanTreeNodeUnary};
use crate::optimizer::plan_visitor::{CardinalityVisitor, PlanVisitor};
use crate::utils::Condition;

/// Batch only (`batch_broadcast_cross_join`): prepares the joins that are cross joins for a
/// nested loop join that copies its left side to every task.
///
/// 1. An equality between the two sides whose operands are the same non-`NULL` constant in every
///    row of their sides (`a.one = b.one` with `1 AS one` projected on both sides, the usual way
///    to write a cross join that a streaming job accepts) is `TRUE` for every pair of rows: it is
///    removed. Planned as a hash join, it sends every row of both sides to the one task of the
///    hash of the constant; without it, the join is a nested loop join.
/// 2. An inner join without equality between its sides whose right side may be copied to every
///    task and whose left side may not, or is estimated larger, has its sides swapped: the left
///    side of a nested loop join is the one that it buffers, and the one that
///    `BatchNestedLoopJoin` copies to every task.
/// 3. A left outer, left semi or left anti join without equality between its sides (once 1.
///    removed its equalities on a constant) whose right side may be copied to every task has its
///    sides swapped: it becomes a right outer, right semi or right anti join, whose left side
///    `BatchNestedLoopJoin` copies to every task. The left side of a left outer, semi or anti
///    join can not be copied: each copy of a row would be output once per task.
/// 4. A semi or anti join without equality whose condition reads no column of the side it tests
///    (an uncorrelated `EXISTS` or `NOT EXISTS`) tests a gate instead of that side:
///    `SELECT 1 FROM (SELECT count(*) AS c FROM t) WHERE c > 0`, one row when `t` has rows, none
///    when it is empty (`LogicalJoin::with_existence_gate`). The gate has at most one row, so it is
///    copied to every task (3.) instead of gathering the outer side into one task with `t`.
///    Since rc18, also when its equalities all compare the same constant on both sides (1.): such
///    a join is uncorrelated once they are removed.
///
/// See `BatchNestedLoopJoin::to_distributed` for the distribution.
///
/// A side may be copied to every task ([`may_broadcast_side`]) when it provably has at most
/// `batch_broadcast_cross_join_max_proven_rows` rows, or when its estimated memory is at most
/// `batch_broadcast_cross_join_max_bytes`. When no side of the nested loop join may be copied, the
/// equality on a constant is kept (1.), so that the join stays the plan it was without the
/// variable.
///
/// # Correctness
///
/// 1. The column facts (see [`column_facts`]) say that the operand of each side holds the same
///    non-`NULL` constant in every row of that side, for the simple types whose equal values are
///    identical: the equality is `TRUE` for every pair, so removing a conjunct that is always
///    `TRUE` keeps the condition, whatever the type of the join. 2. and 3. Swapping the sides of
///    a join, with its type mirrored (`JoinCommuteRule::inverse_join_type`) and the output
///    columns mapped back, is an identity.
pub struct ConstantKeyJoinRule;

impl Rule<Logical> for ConstantKeyJoinRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let join = plan.as_logical_join()?;
        if matches!(
            join.join_type(),
            JoinType::AsofInner | JoinType::AsofLeftOuter | JoinType::Unspecified
        ) {
            return None;
        }
        // 4. An uncorrelated semi or anti join tests a gate of at most one row instead of the
        //    whole side it tests (see `LogicalJoin::with_existence_gate`).
        let gated = join.with_existence_gate_if_uncorrelated();
        let join = gated.as_ref().unwrap_or(join);
        // A join left without equality is a nested loop join: the equality on a constant is
        // removed only when that join copies a side that is small enough to every task.
        let removed = remove_constant_equalities(join)
            .filter(|removed| !removed.eq_indexes().is_empty() || may_broadcast_a_side(removed));
        let current = removed.as_ref().unwrap_or(join);
        let swapped = (current.eq_indexes().is_empty()
            && match current.join_type() {
                JoinType::Inner => should_swap(&current.left(), &current.right()),
                JoinType::LeftOuter | JoinType::LeftSemi | JoinType::LeftAnti => {
                    may_broadcast_side(&current.right())
                }
                _ => false,
            })
        .then(|| swap_join_sides(current));
        swapped.or(removed).or(gated).map(Into::into)
    }
}

/// The most rows of a side that a cross join copies to every task without estimates of both sides.
pub const SMALL_BROADCAST_ROWS: usize = 10_000;

/// Whether `plan` holds at most [`SMALL_BROADCAST_ROWS`] rows: by its structure (constant rows, a
/// limit, an aggregation without group key or on constant keys, see `CardinalityVisitor`), or as a
/// table, below projections and filters, whose statistics count at most that many rows.
pub fn is_provably_small(plan: &PlanRef) -> bool {
    if CardinalityVisitor
        .visit(plan.clone())
        .hi()
        .is_some_and(|hi| hi <= SMALL_BROADCAST_ROWS)
    {
        return true;
    }
    let mut node = plan.clone();
    loop {
        node = if let Some(project) = node.as_logical_project() {
            project.input()
        } else if let Some(filter) = node.as_logical_filter() {
            filter.input()
        } else {
            break;
        };
    }
    node.as_logical_scan().is_some_and(|scan| {
        scan.as_of().is_none()
            && table_rows(scan).is_some_and(|rows| rows <= SMALL_BROADCAST_ROWS as f64)
    })
}

/// Whether a side of a nested loop join may be copied to every task of the other side
/// (`batch_broadcast_cross_join`): it provably has at most
/// `batch_broadcast_cross_join_max_proven_rows` rows ([`row_count_upper_bound`]), or the memory of
/// its rows, estimated by the cost-based estimator (pessimistic rows times the width of a row,
/// with the learned ratios of the cardinality feedback when `batch_cardinality_feedback_learning`
/// is on), is at most `batch_broadcast_cross_join_max_bytes`. A limit of 0 disables its test.
/// Every task holds a copy: the bound is on the memory of one copy.
pub fn may_broadcast_side(side: &PlanRef) -> bool {
    let (max_proven_rows, max_bytes) = {
        let ctx = side.ctx();
        let session = ctx.session_ctx();
        let config = session.config();
        (
            config.batch_broadcast_cross_join_max_proven_rows(),
            config.batch_broadcast_cross_join_max_bytes(),
        )
    };
    if max_proven_rows > 0
        && row_count_upper_bound(side).is_some_and(|rows| rows <= max_proven_rows)
    {
        return true;
    }
    max_bytes > 0 && estimated_bytes(side).is_some_and(|bytes| bytes <= max_bytes as f64)
}

/// The estimated memory of the rows of `plan`: pessimistic rows times the width of a row, or `None`
/// without an estimate.
fn estimated_bytes(plan: &PlanRef) -> Option<f64> {
    relation_cost(plan).map(|cost| cost.rows_hi * cost.width)
}

/// Whether the nested loop join that `join` becomes copies one of its sides to every task: its
/// left side, or for an inner join, either side (the smaller one is put on the left), or the right
/// side of a left outer, semi or anti join (its sides are then swapped).
fn may_broadcast_a_side(join: &LogicalJoin) -> bool {
    match join.join_type() {
        JoinType::Inner => may_broadcast_side(&join.left()) || may_broadcast_side(&join.right()),
        JoinType::RightOuter | JoinType::RightSemi | JoinType::RightAnti => {
            may_broadcast_side(&join.left())
        }
        JoinType::LeftOuter | JoinType::LeftSemi | JoinType::LeftAnti => {
            may_broadcast_side(&join.right())
        }
        _ => false,
    }
}

/// Whether the sides of an inner nested loop join are swapped, so that the left side, the one
/// copied to every task, may be copied, and is the smaller one when both may: a side proven to
/// have at most `batch_broadcast_cross_join_max_proven_rows` rows rather than one that is not, or
/// that has a higher bound (an aggregation without group key, whose single row has no estimate
/// or a wide one, rather than a table estimated small); else by their estimated memory, when
/// known. The left side of a nested loop join is gathered into one task when its right side is
/// in one task (an aggregation without group key): copying the one-row side instead keeps the
/// other side in all its tasks.
fn should_swap(left: &PlanRef, right: &PlanRef) -> bool {
    match (may_broadcast_side(left), may_broadcast_side(right)) {
        (true, true) => match (proven_small_rows(left), proven_small_rows(right)) {
            (None, Some(_)) => true,
            (Some(left), Some(right)) if right != left => right < left,
            (Some(_), None) => false,
            _ => matches!(
                (estimated_bytes(left), estimated_bytes(right)),
                (Some(left), Some(right)) if right < left
            ),
        },
        (false, true) => true,
        _ => false,
    }
}

/// The proven bound of the rows of a side ([`row_count_upper_bound`]) when it is at most
/// `batch_broadcast_cross_join_max_proven_rows` (not 0), else `None`.
fn proven_small_rows(side: &PlanRef) -> Option<usize> {
    let max_proven_rows = side
        .ctx()
        .session_ctx()
        .config()
        .batch_broadcast_cross_join_max_proven_rows();
    row_count_upper_bound(side).filter(|&rows| max_proven_rows > 0 && rows <= max_proven_rows)
}

/// `streaming_broadcast_small_join_side`: whether a side of a cross join is small enough to be
/// copied to every actor of a streaming job: when `max_proven_rows` is not 0, it provably has at
/// most `max_proven_rows` rows ([`row_count_upper_bound`]: constant rows, a limit, an aggregation
/// without group key, a key fixed to a few constants, and what is built on them), or an empty
/// unique key (a view whose proven unique keys include the empty key); or, when
/// `max_estimated_rows` is not 0, it is estimated (table statistics), or proven, to have fewer than
/// `max_estimated_rows` rows. The copies are exact whatever the size: this only bounds their cost.
pub fn is_small_join_side(
    side: &PlanRef,
    max_proven_rows: usize,
    max_estimated_rows: usize,
) -> bool {
    let bound = row_count_upper_bound(side);
    if max_proven_rows > 0
        && (bound.is_some_and(|rows| rows <= max_proven_rows)
            || unique_keys_of(side).iter().any(|key| key.is_empty()))
    {
        return true;
    }
    max_estimated_rows > 0
        && (bound.is_some_and(|rows| rows < max_estimated_rows)
            || estimated_rows(side).is_some_and(|rows| rows < max_estimated_rows as f64))
}

/// `streaming_broadcast_small_join_side`: whether every row of `plan`, a plan rewritten for
/// streaming, has the same stream key: the stream key is empty, or each of its columns holds the
/// same value in every row (column facts). Changes on one stream key arrive in order and keep at
/// most one row with that key: `plan` holds at most one row at every moment, not only at barriers.
pub fn has_single_stream_key(plan: &PlanRef) -> bool {
    let Some(key) = plan.stream_key() else {
        return false;
    };
    if key.is_empty() {
        return true;
    }
    let constants = column_facts(plan).constant_columns();
    key.iter().all(|column| constants.contains(column))
}

impl ConstantKeyJoinRule {
    pub fn create() -> BoxedRule {
        Box::new(ConstantKeyJoinRule)
    }
}

/// The join without the equalities between its sides whose operands are the same constant, or
/// `None` if it has none. Also used by `streaming_broadcast_small_join_side`.
pub fn remove_constant_equalities(join: &LogicalJoin) -> Option<LogicalJoin> {
    let left_len = join.left().schema().len();
    let left_facts = column_facts(&join.left());
    let right_facts = column_facts(&join.right());
    let conjunctions: Vec<ExprImpl> = join
        .on()
        .conjunctions
        .iter()
        .filter(|expr| !is_constant_equality(expr, left_len, &left_facts, &right_facts))
        .cloned()
        .collect();
    (conjunctions.len() != join.on().conjunctions.len())
        .then(|| join.clone_with_cond(Condition { conjunctions }))
}

/// Whether the conjunct is `l = r`, `l` a column of the left side and `r` a column of the right
/// side (in either order), both holding the same non-`NULL` constant in every row.
fn is_constant_equality(
    expr: &ExprImpl,
    left_len: usize,
    left_facts: &ColumnFacts,
    right_facts: &ColumnFacts,
) -> bool {
    let Some(call) = expr.as_function_call() else {
        return false;
    };
    let (ExprType::Equal, [a, b]) = (call.func_type(), call.inputs()) else {
        return false;
    };
    let (Some(a), Some(b)) = (a.as_input_ref(), b.as_input_ref()) else {
        return false;
    };
    let (left, right) = match (a.index() < left_len, b.index() < left_len) {
        (true, false) => (a, b),
        (false, true) => (b, a),
        _ => return false,
    };
    let left_ref: ExprImpl = InputRef::new(left.index(), left.return_type()).into();
    let left_constant = expr_facts(&left_ref, left_facts).0;
    let right_ref: ExprImpl = InputRef::new(right.index() - left_len, right.return_type()).into();
    let right_constant = expr_facts(&right_ref, right_facts).0;
    matches!((left_constant, right_constant), (Some(l), Some(r)) if l == r)
}
