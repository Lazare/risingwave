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

//! `streaming_reduce_stream_key`: a narrower primary key for a new materialized view, from facts
//! that hold for every message taken alone.
//!
//! A stream key must keep the changes of one key value in order for every consumer: one actor
//! emits them all inside an epoch, and in its output the delete of a row comes before the insert
//! of the row that replaces it. A unique key proven for the rows at barriers gives neither. What
//! is safe is to replace a stream key `K` with columns `C` that determine `K` *message by
//! message*: two messages with the same values in `C` then have the same values in `K`, so the
//! messages of one value of `C` are messages of one value of `K`, already in order (a delete
//! carries the columns of the row that it deletes).
//!
//! The facts used, all true of a row whatever the time (never the functional dependencies of the
//! plan, which mix in facts about the rows present at one instant):
//!
//! - a column that is an input column determines it, a call of a function declared injective
//!   determines the columns of its arguments (through array and row constructors and injective
//!   casts, see `expr::message_determined_columns`);
//! - a column that holds one constant in every row needs nothing to determine it;
//! - in a `UNION ALL`, and in the branches of an `Expand` (see `property::expand_branches`), a
//!   column that tells the branches apart (a different constant per branch, or a call of one
//!   injective function with a different constant argument) determines the branch, that is the
//!   branch number that the union adds to its stream key or the flag of the `Expand`.
//!
//! Only the top of the plan of a materialized view is re-keyed, by a projection that carries the
//! reduced key (`generic::Project::reduced_stream_key`) and no longer outputs the hidden columns
//! of the old key. The operators below keep their stream keys.

use std::collections::BTreeSet;

use fixedbitset::FixedBitSet;
use risingwave_pb::plan_common::JoinType;

use super::column_facts_simplify_rule::column_facts;
use super::never_true_predicate_rule::is_simple_type;
use super::prelude::PlanRef;
use crate::expr::{ExprImpl, ExprRewriter, InputRef, message_determined_columns};
use crate::optimizer::optimizer_context::OptimizerContextRef;
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{LogicalProject, PlanTreeNodeBinary, PlanTreeNodeUnary};
use crate::optimizer::property::{expand_branches_unchecked, union_discriminators};
use crate::utils::Substitute;

type Columns = BTreeSet<usize>;

/// Whether `streaming_reduce_stream_key` applies to this plan (not to the plan built without the
/// plan reductions to find the key that the view would have).
pub(crate) fn reduce_stream_key_enabled(ctx: &OptimizerContextRef) -> bool {
    ctx.session_ctx().config().streaming_reduce_stream_key() && !ctx.is_stream_prune_baseline()
}

/// The columns of a logical plan that hold one constant in every row, of the simple types whose
/// equal values are indistinguishable (see `is_simple_type`): such a column tells no two messages
/// apart, in a stream key or in the key of a state table.
pub(crate) fn message_constant_columns(plan: &PlanRef) -> BTreeSet<usize> {
    let schema = plan.schema();
    column_facts(plan)
        .constant_columns()
        .into_iter()
        .filter(|&column| is_simple_type(&schema[column].data_type))
        .collect()
}

/// The input columns that the given output columns of a projection determine, message by message.
fn determined_inputs(exprs: &[ExprImpl], columns: &Columns, input_len: usize) -> Columns {
    let mut determined = FixedBitSet::with_capacity(input_len);
    for &column in columns {
        determined.union_with(&message_determined_columns(&exprs[column], input_len));
    }
    determined.ones().collect()
}

/// A projection and the projections directly below it as one: its expressions over the input
/// of the lowest one. `None` if `plan` is not a projection, or one of them has a reduced stream
/// key (relative to its own input).
fn collapsed_project(plan: &PlanRef) -> Option<(Vec<ExprImpl>, PlanRef)> {
    let project = plan.as_logical_project()?;
    if project.reduced_stream_key().is_some() {
        return None;
    }
    let mut exprs = project.exprs().clone();
    let mut input = project.input();
    while let Some(below) = input.as_logical_project() {
        if below.reduced_stream_key().is_some() {
            return None;
        }
        let mut substitute = Substitute {
            mapping: below.exprs().clone(),
        };
        exprs = exprs
            .into_iter()
            .map(|expr| substitute.rewrite_expr(expr))
            .collect();
        let next = below.input();
        input = next;
    }
    Some((exprs, input))
}

/// Whether the columns `columns` of `plan` determine, message by message, the stream key of
/// `plan`.
///
/// With `rewritten`, `plan` is a plan rewritten for streaming, whose nodes hold their actual
/// stream keys. Without it, `plan` is a logical plan before that rewrite, in which the stream key
/// of a union and of the nodes above it is not known yet: the answer is then a prediction, made
/// through projections, filters, shared sub-plans, unions and inner or left outer joins down to
/// scans (the key of the table) and aggregations (the group key), and `false` for anything else. A prediction only
/// decides whether an operator is kept for the key that it gives (`key_operator_guard`); the
/// stream key itself is only ever reduced from the answer on the rewritten plan.
pub(crate) fn key_determined(plan: &PlanRef, columns: &Columns, rewritten: bool) -> bool {
    let constants = message_constant_columns(plan);
    let covered = |key: &[usize]| {
        key.iter()
            .all(|column| columns.contains(column) || constants.contains(column))
    };
    if rewritten
        && let Some(key) = plan.stream_key()
        && covered(key)
    {
        return true;
    }
    if let Some(filter) = plan.as_logical_filter() {
        // The rows that pass the filter hold the constants that its predicate imposes.
        let mut columns = columns.clone();
        columns.extend(constants);
        return key_determined(&filter.input(), &columns, rewritten);
    }
    if let Some(share) = plan.as_logical_share() {
        return key_determined(&share.input(), columns, rewritten);
    }
    if let Some(project) = plan.as_logical_project() {
        if project.reduced_stream_key().is_some() {
            return false;
        }
        let input = project.input();
        let selected: Vec<ExprImpl> = columns
            .iter()
            .map(|&column| project.exprs()[column].clone())
            .collect();
        if selected.is_empty() {
            return false;
        }
        // Over an `Expand`: the `UNION ALL` of its branches. The columns must tell the branches
        // apart (they then determine the flag) and determine the key in every branch.
        if let Some(branches) = expand_branches_unchecked(&selected, &input) {
            let all: Columns = (0..selected.len()).collect();
            return !union_discriminators(&branches).is_empty()
                && branches
                    .iter()
                    .all(|branch| key_determined(branch, &all, rewritten));
        }
        let determined = determined_inputs(project.exprs(), columns, input.schema().len());
        return key_determined(&input, &determined, rewritten);
    }
    if let Some(union) = plan.as_logical_union() {
        if !union.all() {
            return false;
        }
        let inputs = plan.inputs();
        // Since the rewrite, each branch is a projection that adds the branch number to the
        // projection of the branch: they are looked at as one projection.
        let branches: Option<Vec<(Vec<ExprImpl>, PlanRef)>> = if rewritten {
            inputs.iter().map(collapsed_project).collect()
        } else {
            None
        };
        let branch_plans: Vec<PlanRef> = match &branches {
            Some(branches) => branches
                .iter()
                .map(|(exprs, input)| LogicalProject::create(input.clone(), exprs.clone()))
                .collect(),
            None => inputs.to_vec(),
        };
        // The columns determine the branch: its number, or a column that tells the branches
        // apart.
        let tells_apart = union_discriminators(&branch_plans)
            .iter()
            .any(|column| columns.contains(column));
        if !rewritten {
            return union.source_col().is_none()
                && tells_apart
                && inputs
                    .iter()
                    .all(|input| key_determined(input, columns, false));
        }
        let Some(source_col) = union.source_col() else {
            return false;
        };
        if !tells_apart && !columns.contains(&source_col) {
            return false;
        }
        let (Some(key), Some(branches)) = (plan.stream_key(), branches) else {
            return false;
        };
        // In every branch, a projection since the rewrite: the columns determine the stream key
        // of the input of the branch, and every key column of the union is computed in that
        // branch from columns that they determine.
        return branches.iter().all(|(exprs, branch_input)| {
            let input_len = branch_input.schema().len();
            let determined = determined_inputs(exprs, columns, input_len);
            let branch_constants = message_constant_columns(branch_input);
            key_determined(branch_input, &determined, true)
                && key.iter().all(|&column| {
                    let expr = &exprs[column];
                    expr.is_pure()
                        && expr
                            .collect_input_refs(input_len)
                            .ones()
                            .all(|input_column| {
                                determined.contains(&input_column)
                                    || branch_constants.contains(&input_column)
                            })
                })
        });
    }
    if rewritten {
        return false;
    }
    if let Some(join) = plan.as_logical_join() {
        // The stream key of an inner or left outer join holds the stream key of its left side,
        // its left join columns, and the stream key of its right side unless that one is within
        // the right join columns.
        if !matches!(join.join_type(), JoinType::Inner | JoinType::LeftOuter) {
            return false;
        }
        let (left, right) = (join.left(), join.right());
        let left_len = left.schema().len();
        let mut left_columns = Columns::new();
        let mut right_columns = Columns::new();
        for (output, &internal) in join.output_indices().iter().enumerate() {
            if columns.contains(&output) || constants.contains(&output) {
                if internal < left_len {
                    left_columns.insert(internal);
                } else {
                    right_columns.insert(internal - left_len);
                }
            }
        }
        let pairs = join.eq_indexes();
        if pairs.is_empty() {
            return false;
        }
        // In the rows of an inner join, two compared columns hold the same value.
        if join.join_type() == JoinType::Inner {
            for &(l, r) in &pairs {
                if left_columns.contains(&l) {
                    right_columns.insert(r);
                } else if right_columns.contains(&r) {
                    left_columns.insert(l);
                }
            }
        }
        let right_join_columns: Columns = pairs.iter().map(|&(_, r)| r).collect();
        return pairs.iter().all(|(l, _)| left_columns.contains(l))
            && key_determined(&left, &left_columns, false)
            && (key_determined(&right, &right_columns, false)
                || key_determined(&right, &right_join_columns, false));
    }
    if let Some(scan) = plan.as_logical_scan() {
        // The key of the table, on the columns that the scan outputs.
        let key: Option<Vec<usize>> = scan
            .table()
            .stream_key()
            .into_iter()
            .map(|column| scan.output_col_idx().iter().position(|&o| o == column))
            .collect();
        return key.is_some_and(|key| !key.is_empty() && covered(&key));
    }
    if let Some(agg) = plan.as_logical_agg() {
        let group_key_len = agg.group_key().len();
        return agg.grouping_sets().is_empty()
            && group_key_len > 0
            && covered(&(0..group_key_len).collect::<Vec<_>>());
    }
    false
}

/// `streaming_reduce_join_stream_key`: `plan`, a side of a join rewritten for streaming, keyed by
/// its stream key without the columns that hold one constant in every row, when that key is then
/// within the columns `join_columns` that the join compares; `plan` itself otherwise.
///
/// A column that holds the same value in every message does not tell two messages apart: the
/// key without it has the same classes of messages, hence the same order guarantees (and the
/// messages of every value still come from one actor). The join then finds the stream key of
/// this side within its join key, and replaces it with the join columns of the other side, as it
/// does for any side keyed by its join columns: at every instant at most one row of this side is
/// live for a value of the join columns, in the actor of that value, and the changes of that row
/// arrive in order.
///
/// The new key is carried by a projection of all the columns (see
/// `generic::Project::reduced_stream_key`).
pub(crate) fn with_stream_key_without_constants(plan: PlanRef, join_columns: &[usize]) -> PlanRef {
    let ctx = plan.ctx();
    if !ctx
        .session_ctx()
        .config()
        .streaming_reduce_join_stream_key()
        || ctx.is_stream_prune_baseline()
    {
        return plan;
    }
    let Some(key) = plan.stream_key() else {
        return plan;
    };
    let constants = message_constant_columns(&plan);
    let reduced: Vec<usize> = key
        .iter()
        .copied()
        .filter(|column| !constants.contains(column))
        .collect();
    if reduced.len() == key.len() || !reduced.iter().all(|column| join_columns.contains(column)) {
        return plan;
    }
    let exprs = plan
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(column, field)| InputRef::new(column, field.data_type()).into())
        .collect();
    LogicalProject::new(plan, exprs)
        .with_reduced_stream_key(reduced)
        .into()
}

/// The plan of a materialized view with a reduced stream key, and for each column of `plan` the
/// column of the new plan that it is, if it is still output.
pub(crate) struct ReducedPlan {
    pub plan: PlanRef,
    pub column_of: Vec<Option<usize>>,
    /// The visible columns of the new plan.
    pub out_fields: FixedBitSet,
    /// Whether the new key is the one that the caller preferred.
    pub preferred: bool,
}

/// Re-keys the plan of a new materialized view, rewritten for streaming: a projection of its
/// visible columns (`out_fields`) whose stream key is a set of visible columns that determine the
/// stream key of `plan` message by message (see the module).
///
/// The key tried first is `preferred`, visible columns given by the caller (the primary key that
/// the view has without the plan reductions, for `streaming_preserve_mv_key`), unless it holds
/// more columns than the stream key (a plan reduction made the key narrower). Otherwise: the
/// visible columns of the stream key that do not hold a constant, alone, then with one more
/// visible column; and only when the stream key has hidden columns or constant ones, that is
/// when the new key is not the old one.
///
/// `keep` are columns that the new plan must still output, as hidden columns if they were, and
/// that are added to the new key: the columns that the rows are distributed by.
///
/// `None` when no such key is found, and for a projection with an expression that is not pure
/// (other rewrites then rebuild it).
pub(crate) fn reduce_top_stream_key(
    plan: &PlanRef,
    out_fields: &FixedBitSet,
    preferred: Option<Vec<usize>>,
    keep: &[usize],
) -> Option<ReducedPlan> {
    let key: Vec<usize> = plan.stream_key()?.to_vec();
    let visible: Vec<usize> = out_fields.ones().collect();
    let constants = message_constant_columns(plan);
    // The columns of the new plan: the visible ones, then the ones to keep besides.
    let mut kept = visible.clone();
    for &column in keep {
        if !kept.contains(&column) {
            kept.push(column);
        }
    }
    let old_key: Columns = key.iter().copied().collect();

    let mut candidates: Vec<Columns> = vec![];
    let preferred: Option<Columns> = preferred
        .filter(|preferred| {
            !preferred.is_empty()
                && preferred.len() <= old_key.len()
                && preferred.iter().all(|column| out_fields.contains(*column))
        })
        .map(|preferred| preferred.into_iter().collect());
    candidates.extend(preferred.clone());
    let reducible = key
        .iter()
        .any(|column| !out_fields.contains(*column) || constants.contains(column));
    if reducible {
        let base: Columns = key
            .iter()
            .copied()
            .filter(|column| out_fields.contains(*column) && !constants.contains(column))
            .collect();
        if !base.is_empty() {
            candidates.push(base.clone());
        }
        for &column in &visible {
            if !base.contains(&column) && !constants.contains(&column) {
                let mut candidate = base.clone();
                candidate.insert(column);
                candidates.push(candidate);
            }
        }
    }
    let new_key = candidates
        .into_iter()
        .map(|mut candidate| {
            candidate.extend(keep.iter().copied());
            candidate
        })
        .find(|candidate| {
            *candidate != old_key
                // With columns kept for the distribution, the key must not be wider, and either
                // narrower or with fewer hidden columns to output.
                && (keep.is_empty()
                    || (candidate.len() <= old_key.len()
                        && (candidate.len() < old_key.len() || kept.len() < plan.schema().len())))
                && key_determined(plan, candidate, true)
        })?;

    let mut column_of = vec![None; plan.schema().len()];
    for (new, &old) in kept.iter().enumerate() {
        column_of[old] = Some(new);
    }
    let mut new_out_fields = FixedBitSet::with_capacity(kept.len());
    new_out_fields.insert_range(..visible.len());
    let reduced_key: Vec<usize> = new_key
        .iter()
        .map(|&column| column_of[column].expect("a column of the new plan"))
        .collect();
    let project = match plan.as_logical_project() {
        // The projection at the top of the plan itself, without its hidden columns.
        Some(project) => {
            if project
                .exprs()
                .iter()
                .any(|expr| !expr.is_pure() || expr.is_async())
            {
                return None;
            }
            let exprs = kept
                .iter()
                .map(|&column| project.exprs()[column].clone())
                .collect();
            LogicalProject::new(project.input(), exprs)
        }
        None => {
            let exprs = kept
                .iter()
                .map(|&column| {
                    InputRef::new(column, plan.schema()[column].data_type.clone()).into()
                })
                .collect();
            LogicalProject::new(plan.clone(), exprs)
        }
    };
    Some(ReducedPlan {
        plan: project.with_reduced_stream_key(reduced_key).into(),
        column_of,
        out_fields: new_out_fields,
        preferred: preferred.is_some_and(|preferred| preferred == new_key),
    })
}
