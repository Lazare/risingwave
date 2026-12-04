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

//! Fork: a provable upper bound of the number of rows of a logical plan, from its structure and
//! the predicates on its keys, never from statistics. Used by `streaming_broadcast_small_join_side`
//! and `batch_broadcast_cross_join` to decide that a side of a cross join may be copied.

use std::collections::{BTreeSet, HashMap};

use risingwave_pb::plan_common::JoinType;

use super::prelude::PlanRef;
use super::unique_key_simplify_rule::unique_keys_of;
use crate::expr::{ExprImpl, ExprType};
use crate::optimizer::plan_node::generic::TopNLimit;
use crate::optimizer::plan_node::{
    LogicalScan, PlanTreeNode, PlanTreeNodeBinary, PlanTreeNodeUnary,
};
use crate::optimizer::plan_visitor::{CardinalityVisitor, PlanVisitor};
use crate::utils::Condition;

/// A provable upper bound of the number of rows of `plan` at any time, or `None` if none is known.
/// It holds whatever the data: no statistics, no estimate.
///
/// - `Values`: its number of rows. `Limit`, top-n without group: its limit, and at most its input.
/// - Aggregation without group key: one row. Grouped aggregation, dedup, top-n per group, over
///   window, filter, projection, share: at most their input.
/// - A scan or a filter whose predicate restricts every column of a unique key to constants
///   (`=`, `IS NOT DISTINCT FROM`, `IN` of constants): the product of the number of constants of
///   each column (`pk IN (1, 2, 3)` holds at most 3 rows). A key whose columns are all fixed to one
///   value, or an empty unique key (an aggregation without group key, a view whose proven unique
///   keys include the empty key), gives one row.
/// - `UNION`: the sum of its inputs. Join: the product of its inputs (a left outer join pads a left
///   row once when it has no match: at most `left * max(right, 1)`), semi and anti joins: at most
///   their kept side. `Expand`: its input times its number of column subsets.
/// - Anything else: the upper bound of `CardinalityVisitor`, if any.
pub fn row_count_upper_bound(plan: &PlanRef) -> Option<usize> {
    let derived = derive(plan);
    let cardinality = CardinalityVisitor.visit(plan.clone()).hi();
    match (derived, cardinality) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

fn min(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

fn derive(plan: &PlanRef) -> Option<usize> {
    if plan.as_logical_values().is_some()
        || plan.as_logical_max_one_row().is_some()
        || plan.as_logical_now().is_some()
    {
        return CardinalityVisitor.visit(plan.clone()).hi();
    }
    if let Some(project) = plan.as_logical_project() {
        return derive(&project.input());
    }
    if let Some(share) = plan.as_logical_share() {
        return derive(&share.input());
    }
    if let Some(over_window) = plan.as_logical_over_window() {
        return derive(&over_window.input());
    }
    if let Some(dedup) = plan.as_logical_dedup() {
        if dedup.dedup_cols().is_empty() {
            return Some(1);
        }
        return derive(&dedup.input());
    }
    if let Some(agg) = plan.as_logical_agg() {
        if agg.group_key().is_empty() {
            return Some(1);
        }
        return derive(&agg.input());
    }
    if let Some(limit) = plan.as_logical_limit() {
        let limit_rows = usize::try_from(limit.limit()).ok();
        return min(limit_rows, derive(&limit.input()));
    }
    if let Some(top_n) = plan.as_logical_top_n() {
        let input = derive(&top_n.input());
        if !top_n.group_key().is_empty() {
            return input;
        }
        return match top_n.limit_attr() {
            TopNLimit::Simple(limit) => min(usize::try_from(limit).ok(), input),
            TopNLimit::WithTies(_) => input,
        };
    }
    if let Some(filter) = plan.as_logical_filter() {
        let input = filter.input();
        let by_keys = key_values_bound(filter.predicate(), &unique_keys_of(&input));
        return min(by_keys, derive(&input));
    }
    if let Some(scan) = plan.as_logical_scan() {
        return scan_bound(scan);
    }
    if let Some(union) = plan.as_logical_union() {
        return union
            .inputs()
            .iter()
            .map(derive)
            .try_fold(0usize, |sum, rows| Some(sum.saturating_add(rows?)));
    }
    if let Some(expand) = plan.as_logical_expand() {
        return derive(&expand.input())
            .map(|rows| rows.saturating_mul(expand.column_subsets().len()));
    }
    if let Some(join) = plan.as_logical_join() {
        let left = derive(&join.left());
        let right = derive(&join.right());
        return match join.join_type() {
            JoinType::Inner => Some(left?.saturating_mul(right?)),
            JoinType::LeftOuter => Some(left?.saturating_mul(right?.max(1))),
            JoinType::RightOuter => Some(right?.saturating_mul(left?.max(1))),
            JoinType::FullOuter => Some(left?.saturating_mul(right?.max(1)).saturating_add(right?)),
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::AsofLeftOuter => left,
            JoinType::RightSemi | JoinType::RightAnti => right,
            JoinType::AsofInner => left,
            JoinType::Unspecified => None,
        };
    }
    CardinalityVisitor.visit(plan.clone()).hi()
}

/// The bound of a scan: its predicate on the primary key of the table, or on a proven unique key
/// of a materialized view, and the cardinality recorded in its catalog.
fn scan_bound(scan: &LogicalScan) -> Option<usize> {
    if scan.as_of().is_some() {
        return None;
    }
    let counts = values_per_column(scan.predicate());
    let table_key = scan.table().stream_key();
    let mut bound = scan.table_cardinality().hi();
    if !table_key.is_empty() {
        bound = min(bound, product_over_key(&counts, table_key.iter().copied()));
    }
    // The proven unique keys are on the output columns of the scan; the predicate is on the
    // columns of the table.
    for key in scan.proven_unique_keys() {
        let key = key.iter().map(|&column| scan.output_col_idx()[column]);
        bound = min(bound, product_over_key(&counts, key));
    }
    bound
}

/// The bound that `predicate` gives with one of `keys` (unique keys of its input).
fn key_values_bound(predicate: &Condition, keys: &[BTreeSet<usize>]) -> Option<usize> {
    let counts = values_per_column(predicate);
    keys.iter()
        .filter_map(|key| product_over_key(&counts, key.iter().copied()))
        .min()
}

fn product_over_key(
    counts: &HashMap<usize, usize>,
    key: impl Iterator<Item = usize>,
) -> Option<usize> {
    key.map(|column| counts.get(&column).copied())
        .try_fold(1usize, |product, count| {
            Some(product.saturating_mul(count?))
        })
}

/// For each column that a conjunction of `predicate` restricts to a list of constants, the length
/// of the shortest such list: `c = 1` and `c IS NOT DISTINCT FROM 1` give 1, `c IN (1, 2, 3)` gives
/// 3. Constants are expressions without input reference, subquery or impure call.
fn values_per_column(predicate: &Condition) -> HashMap<usize, usize> {
    let is_constant =
        |expr: &ExprImpl| !expr.has_input_ref() && !expr.has_subquery() && expr.is_pure();
    let mut counts: HashMap<usize, usize> = HashMap::new();
    let mut restrict = |column: usize, count: usize| {
        let entry = counts.entry(column).or_insert(count);
        *entry = (*entry).min(count);
    };
    for conjunction in &predicate.conjunctions {
        let Some(call) = conjunction.as_function_call() else {
            continue;
        };
        match (call.func_type(), call.inputs()) {
            (ExprType::Equal | ExprType::IsNotDistinctFrom, [a, b]) => {
                if let Some(column) = a.as_input_ref()
                    && is_constant(b)
                {
                    restrict(column.index(), 1);
                } else if let Some(column) = b.as_input_ref()
                    && is_constant(a)
                {
                    restrict(column.index(), 1);
                }
            }
            (ExprType::In, [first, list @ ..]) if !list.is_empty() => {
                if let Some(column) = first.as_input_ref()
                    && list.iter().all(is_constant)
                {
                    restrict(column.index(), list.len());
                }
            }
            _ => {}
        }
    }
    counts
}
