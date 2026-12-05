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

//! Simplifications that rely on the unique keys of a plan node: a set of columns on which no two
//! rows of the node agree, `NULL` being a value like any other.
//!
//! The rules replace a stateful operator with a projection, or remove it. The result then relies
//! on the keys being exact, where the removed operator would have tolerated or reported a
//! duplicate. They are only used on demand, by the streaming optimizer and by the batch one
//! (`batch_simplify_on_unique_key`).

use std::collections::{BTreeSet, HashMap};

use fixedbitset::FixedBitSet;
use risingwave_common::types::DataType;
use risingwave_expr::aggregate::{AggType, PbAggKind};
use risingwave_expr::window_function::WindowFuncKind;
use risingwave_pb::plan_common::JoinType;

use super::column_facts_simplify_rule::{column_facts, scan_predicate_constant_columns};
use super::never_true_predicate_rule::is_simple_type;
use super::prelude::{PlanRef, *};
use crate::catalog::table_catalog::TableType;
use crate::expr::{Expr, ExprImpl, ExprType, FunctionCall, InputRef, injective_determined_columns};
use crate::optimizer::plan_node::generic::{GenericPlanRef, PlanAggCall};
use crate::optimizer::plan_node::{
    LogicalAgg, LogicalFilter, LogicalJoin, LogicalProject, LogicalScan, PlanNodeId,
    PlanTreeNodeBinary, PlanTreeNodeUnary,
};
use crate::optimizer::property::{
    expand_branch_keys_enabled, expand_branches, extended_keys_enabled, union_discriminators,
};
use crate::utils::Condition;

/// A set of columns on which no two rows agree. The empty set means at most one row.
type Key = BTreeSet<usize>;

/// Returns the known unique keys of a plan node. A node that is not listed here has no known
/// key, which is always safe.
///
/// The stream key of a logical node is *not* used: before the plan is rewritten for streaming,
/// the stream key of a union is not a key yet, and every node above the union inherits it.
///
/// - `Scan`: the key of the table, if its columns are read or fixed by the predicate (see
///   [`scan_keys`]).
/// - `Values` with at most one row, `Limit` of at most one row: the empty key.
/// - `Filter`, `Share`, `Limit`: the keys of the input, whose rows they only select.
/// - `Filter` over an `OverWindow` (directly or through a `Project`): also the partition columns
///   of a `row_number()` that it keeps at a single number, the empty key without `PARTITION BY`
///   (see [`single_row_number_keys`]).
/// - `OverWindow`: the keys of the input, whose rows and columns it outputs first.
/// - `TopN`: the keys of the input, and the group key if it keeps one row per group.
/// - `Dedup`: the keys of the input, and the columns it deduplicates on.
/// - `Agg` without grouping sets: the group key.
/// - `Project`: the keys of the input whose columns are all projected as they are.
/// - `Join`: see [`join_keys`].
fn unique_keys(plan: &PlanRef, memo: &mut HashMap<PlanNodeId, Vec<Key>>) -> Vec<Key> {
    if let Some(keys) = memo.get(&plan.id()) {
        return keys.clone();
    }
    let mut keys = derive_unique_keys(plan, memo);
    // A column that holds the same value in every row does not tell two rows apart: a table read
    // with `id = 7` on its key holds at most one row.
    let constants = column_facts(plan).constant_columns();
    for key in &mut keys {
        key.retain(|column| !constants.contains(column));
    }
    memo.insert(plan.id(), keys.clone());
    keys
}

/// The known unique keys of a plan node, for `RepeatedLookupMergeRule`: the unique key of a shared
/// sub-plan read twice designates the same row in both reads.
pub(super) fn unique_keys_of(plan: &PlanRef) -> Vec<Key> {
    unique_keys(plan, &mut HashMap::new())
}

/// Fork: the unique keys of the rows of a logical plan, each without the columns that its other
/// columns determine, for the catalog of a materialized view (`streaming_extended_unique_keys`).
/// They hold at every barrier.
pub fn proven_unique_keys(plan: &PlanRef) -> Vec<Vec<usize>> {
    let fd = plan.functional_dependency();
    let len = plan.schema().len();
    let bits = |columns: &Key| {
        let mut bits = FixedBitSet::with_capacity(len);
        columns.iter().for_each(|&c| bits.insert(c));
        bits
    };
    let mut keys: Vec<Vec<usize>> = vec![];
    for mut key in unique_keys_of(plan) {
        // A column that the other ones determine is not needed: they determine the whole key.
        for column in key.clone() {
            let mut rest = key.clone();
            rest.remove(&column);
            if fd.is_determined_by(&bits(&rest), &bits(&Key::from([column]))) {
                key = rest;
            }
        }
        let key: Vec<usize> = key.into_iter().collect();
        if !keys.contains(&key) {
            keys.push(key);
        }
    }
    keys
}

/// The key of a scanned table, on the output columns of the scan.
///
/// A key column that the predicate of the scan fixes to a constant is not needed to tell two rows
/// apart, and the scan usually does not output it any more: `d.id = 7` pushed into the scan of
/// `d` leaves at most one row, whatever the columns that are read.
fn scan_keys(scan: &LogicalScan) -> Vec<Key> {
    let table = scan.table();
    if matches!(table.table_type(), TableType::Internal) {
        return vec![];
    }
    let constants = scan_predicate_constant_columns(scan);
    let mut keys: Vec<Key> = table
        .stream_key()
        .into_iter()
        .filter(|column| !constants.contains(column))
        .map(|column| {
            scan.output_col_idx()
                .iter()
                .position(|&output| output == column)
        })
        .collect::<Option<Key>>()
        .into_iter()
        .collect();
    // Fork: the unique keys proven for a materialized view when it was created, on the output
    // columns of the scan.
    if extended_keys_enabled(&scan.ctx()) {
        keys.extend(
            scan.proven_unique_keys()
                .into_iter()
                .map(|key| key.into_iter().collect::<Key>()),
        );
    }
    keys
}

fn derive_unique_keys(plan: &PlanRef, memo: &mut HashMap<PlanNodeId, Vec<Key>>) -> Vec<Key> {
    if let Some(scan) = plan.as_logical_scan() {
        return scan_keys(scan);
    }
    if let Some(values) = plan.as_logical_values() {
        return if values.rows().len() <= 1 {
            vec![Key::new()]
        } else {
            vec![]
        };
    }
    if let Some(agg) = plan.as_logical_agg() {
        return if agg.grouping_sets().is_empty() {
            // The output columns are the group key columns, then the aggregate calls.
            vec![(0..agg.group_key().len()).collect()]
        } else {
            vec![]
        };
    }
    if let Some(project) = plan.as_logical_project() {
        // The first output column that is exactly the input column, for each input column.
        let mut output_of = HashMap::new();
        for (output, expr) in project.exprs().iter().enumerate() {
            if let Some(input_ref) = expr.as_input_ref() {
                output_of.entry(input_ref.index()).or_insert(output);
            }
        }
        let input_keys = unique_keys(&project.input(), memo);
        let mut keys = map_keys(input_keys.clone(), &output_of);
        if extended_keys_enabled(&plan.ctx()) {
            keys.extend(injective_keys(project, &input_keys));
        }
        // Fork: the columns `coalesce(l.k, r.k)` of a full outer join on `l.k = r.k`.
        if let Some(key) = full_outer_join_coalesce_key(project.exprs(), &project.input(), memo)
            && !keys.contains(&key)
        {
            keys.push(key);
        }
        // Fork: the keys of the `UNION ALL` of the branches of an `Expand` below.
        if let Some(branches) = expand_branches(plan) {
            for key in union_keys(&branches, memo) {
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        return keys;
    }
    if let Some(expand) = plan.as_logical_expand() {
        // Fork: one copy of each input row per column subset, numbered by the flag (the last
        // column): a key of the input, on the input columns that every copy holds (the second
        // half of the output), with the flag.
        if !expand_branch_keys_enabled(&plan.ctx()) {
            return vec![];
        }
        let input_len = expand.input().schema().len();
        return unique_keys(&expand.input(), memo)
            .into_iter()
            .map(|key| {
                let mut key = shift_key(&key, input_len);
                key.insert(2 * input_len);
                key
            })
            .collect();
    }
    if let Some(union) = plan.as_logical_union() {
        return if extended_keys_enabled(&plan.ctx()) && union.all() {
            union_keys(&plan.inputs(), memo)
        } else {
            vec![]
        };
    }
    if let Some(join) = plan.as_logical_join() {
        return join_keys(join, memo);
    }
    let input_keys = |memo: &mut HashMap<PlanNodeId, Vec<Key>>| -> Vec<Key> {
        let inputs = plan.inputs();
        match &inputs[..] {
            [input] => unique_keys(input, memo),
            _ => vec![],
        }
    };
    if let Some(filter) = plan.as_logical_filter() {
        let mut keys = input_keys(memo);
        keys.extend(single_row_number_keys(filter));
        return keys;
    }
    if plan.as_logical_share().is_some() || plan.as_logical_over_window().is_some() {
        return input_keys(memo);
    }
    if let Some(limit) = plan.as_logical_limit() {
        let mut keys = input_keys(memo);
        if limit.limit() <= 1 {
            keys.push(Key::new());
        }
        return keys;
    }
    if let Some(top_n) = plan.as_logical_top_n() {
        let mut keys = input_keys(memo);
        if top_n.limit_attr().max_one_row() {
            keys.push(top_n.group_key().iter().copied().collect());
        }
        return keys;
    }
    if let Some(dedup) = plan.as_logical_dedup() {
        let mut keys = input_keys(memo);
        keys.push(dedup.dedup_cols().iter().copied().collect());
        return keys;
    }
    vec![]
}

/// The keys that a filter over an over window gets from `row_number()`: the partition columns
/// of each `row_number()` that a conjunct of the filter keeps at a single value (`= n`, see
/// [`column_kept_at_one_value`]). `row_number()` numbers the rows of each partition 1, 2, 3...
/// without ties, so at most one row of a partition passes, and two rows that agree on the
/// partition columns (`NULL` included, a partition like any other) are the same row. Without
/// `PARTITION BY` the whole input is one partition: at most one row passes, the empty key.
///
/// The column pruning puts a projection between the filter and the window when a column of the
/// input of the window (an ordering column, say) is not read above: the filter is then looked at
/// through it, on the columns that it passes as they are.
///
/// Not for `rank()` or `dense_rank()`, whose ties get the same number.
fn single_row_number_keys(filter: &LogicalFilter) -> Vec<Key> {
    let input = filter.input();
    // The plan under the filter, and for each column of the filter the column of that plan that
    // it is, if it is one as it is.
    let (window_plan, columns): (PlanRef, Vec<Option<usize>>) = match input.as_logical_project() {
        Some(project) => (
            project.input(),
            project
                .exprs()
                .iter()
                .map(|expr| expr.as_input_ref().map(|input_ref| input_ref.index()))
                .collect(),
        ),
        None => (input.clone(), (0..input.schema().len()).map(Some).collect()),
    };
    let Some(over_window) = window_plan.as_logical_over_window() else {
        return vec![];
    };
    // The output columns of the over window are its input columns, then its window functions.
    let input_len = over_window.input().schema().len();
    let column_of_filter = |column: usize| columns.iter().position(|&c| c == Some(column));
    filter
        .predicate()
        .conjunctions
        .iter()
        .filter_map(|conjunct| {
            let column = (*columns.get(column_kept_at_one_value(conjunct)?)?)?;
            let function = over_window
                .window_functions()
                .get(column.checked_sub(input_len)?)?;
            if function.kind != WindowFuncKind::RowNumber {
                return None;
            }
            // Every partition column must be passed by the projection.
            function
                .partition_by
                .iter()
                .map(|i| column_of_filter(i.index))
                .collect::<Option<Key>>()
        })
        .collect()
}

/// The column `c` of a conjunct that lets at most one value of `c` pass: `c = n` on any integer
/// constant `n`, `c <= 1` or `c < 2` (each written either way round). The last two keep at
/// most the value 1 of a row number, which starts at 1.
fn column_kept_at_one_value(conjunct: &ExprImpl) -> Option<usize> {
    let to_int = |value: ExprImpl| -> Option<i64> {
        let value = value
            .cast_implicit(&DataType::Int64)
            .ok()?
            .fold_const()
            .ok()??;
        Some(*value.as_int64())
    };
    if let Some((input_ref, value)) = conjunct.as_eq_const() {
        return to_int(value).map(|_| input_ref.index());
    }
    let (input_ref, comparison, value) = conjunct.as_comparison_const()?;
    let value = to_int(value)?;
    let kept_at_one = match comparison {
        ExprType::LessThanOrEqual => value == 1,
        ExprType::LessThan => value == 2,
        _ => false,
    };
    kept_at_one.then_some(input_ref.index())
}

/// Keeps the keys whose columns all have an image in the mapping, with their columns mapped.
fn map_keys(keys: Vec<Key>, mapping: &HashMap<usize, usize>) -> Vec<Key> {
    keys.into_iter()
        .filter_map(|key| {
            key.iter()
                .map(|column| mapping.get(column).copied())
                .collect::<Option<Key>>()
        })
        .collect()
}

fn shift_key(key: &Key, offset: usize) -> Key {
    key.iter().map(|column| column + offset).collect()
}

/// Returns whether a key of the plan node is made of the given columns only: no two rows of the
/// node agree on all the given columns.
///
/// Fork: with the extended unique keys on, the columns that the given ones determine (the
/// functional dependencies of the node) count as given.
fn has_key_within(
    plan: &PlanRef,
    columns: &BTreeSet<usize>,
    memo: &mut HashMap<PlanNodeId, Vec<Key>>,
) -> bool {
    let columns = if extended_keys_enabled(&plan.ctx()) {
        let len = plan.schema().len();
        let mut bits = FixedBitSet::with_capacity(len);
        columns.iter().for_each(|&c| bits.insert(c));
        plan.functional_dependency().closure(&bits).ones().collect()
    } else {
        columns.clone()
    };
    unique_keys(plan, memo)
        .iter()
        .any(|key| key.is_subset(&columns))
}

/// Fork: the keys of a projection given by the calls of injective functions it outputs (see
/// `expr::injective`): a call determines the input columns of its arguments, and the columns
/// that these determine; output calls that together determine an input key are a key.
fn injective_keys(project: &LogicalProject, input_keys: &[Key]) -> Vec<Key> {
    let input = project.input();
    let input_len = input.schema().len();
    let input_fd = input.functional_dependency();
    let exprs = project.exprs();
    // The input columns that each output column determines: itself for an input reference.
    let determined: Vec<Option<FixedBitSet>> = exprs
        .iter()
        .map(|expr| match expr.as_input_ref() {
            Some(input_ref) => {
                let mut columns = FixedBitSet::with_capacity(input_len);
                columns.insert(input_ref.index());
                Some(columns)
            }
            None => injective_determined_columns(expr, input_len)
                .map(|columns| input_fd.closure(&columns)),
        })
        .collect();
    if exprs.iter().all(|expr| expr.as_input_ref().is_some()) {
        return vec![];
    }
    let mut keys = vec![];
    for key in input_keys {
        let key_bits = {
            let mut bits = FixedBitSet::with_capacity(input_len);
            key.iter().for_each(|&c| bits.insert(c));
            bits
        };
        // One output column that determines the whole key.
        for (output, columns) in determined.iter().enumerate() {
            if exprs[output].as_input_ref().is_none()
                && let Some(columns) = columns
                && key_bits.is_subset(columns)
            {
                keys.push(Key::from([output]));
            }
        }
        // Output columns that together determine the key: the input references of its columns
        // first, then the injective calls that determine more of it.
        let mut chosen = Key::new();
        let mut covered = FixedBitSet::with_capacity(input_len);
        let order = (0..exprs.len())
            .filter(|&o| exprs[o].as_input_ref().is_some())
            .chain((0..exprs.len()).filter(|&o| exprs[o].as_input_ref().is_none()));
        for output in order {
            if key_bits.is_subset(&input_fd.closure(&covered)) {
                break;
            }
            if let Some(columns) = &determined[output]
                && columns
                    .intersection(&key_bits)
                    .any(|c| !covered.contains(c))
            {
                chosen.insert(output);
                covered.union_with(columns);
            }
        }
        if key_bits.is_subset(&input_fd.closure(&covered)) {
            keys.push(chosen);
        }
    }
    keys
}

/// Fork: the keys of a `UNION ALL` whose branches a column tells apart (see
/// `property::union_discriminators`): a key of every branch, with such a column, is a key of the
/// union (two rows that agree on it come from the same branch).
fn union_keys(inputs: &[PlanRef], memo: &mut HashMap<PlanNodeId, Vec<Key>>) -> Vec<Key> {
    let discriminators = union_discriminators(inputs);
    if discriminators.is_empty() {
        return vec![];
    }
    let input_keys: Vec<Vec<Key>> = inputs
        .iter()
        .map(|input| unique_keys(input, memo))
        .collect();
    let mut keys = vec![];
    for branch_keys in &input_keys {
        for key in branch_keys {
            let in_every_branch = inputs.iter().all(|input| has_key_within(input, key, memo));
            if !in_every_branch {
                continue;
            }
            for &d in &discriminators {
                let mut key = key.clone();
                key.insert(d);
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
    }
    keys
}

/// The columns of each side of a join that its condition binds: for a given row of the other
/// side, every matching row holds the same value in these columns. Indexed by the columns of
/// each side.
///
/// A column is bound by a conjunct `l = r` or `l IS NOT DISTINCT FROM r` between a column of each
/// side, or `c = <constant>`. Only for the simple types of [`is_simple_type`], for which two
/// equal values are indistinguishable, so that "equal" and "same key" mean the same.
fn bound_columns(join: &LogicalJoin) -> (BTreeSet<usize>, BTreeSet<usize>) {
    let left_len = join.left().schema().len();
    let mut bound_left = BTreeSet::new();
    let mut bound_right = BTreeSet::new();
    let mut bind = |input_ref: &InputRef| {
        if !is_simple_type(&input_ref.return_type()) {
            return;
        }
        if input_ref.index() < left_len {
            bound_left.insert(input_ref.index());
        } else {
            bound_right.insert(input_ref.index() - left_len);
        }
    };
    for expr in &join.on().conjunctions {
        if let Some((first, second)) = expr
            .as_eq_cond()
            .or_else(|| expr.as_is_not_distinct_from_cond())
        {
            // Ordered by index: the first one is on the left side if the two sides differ.
            if first.index() < left_len
                && second.index() >= left_len
                && is_simple_type(&first.return_type())
                && is_simple_type(&second.return_type())
            {
                bind(&first);
                bind(&second);
            }
        } else if let Some((input_ref, _)) = expr.as_eq_const() {
            bind(&input_ref);
        }
    }
    (bound_left, bound_right)
}

/// Returns whether the left side, then the right side, of a join is unique on the columns that
/// the condition of the join binds: a row of the other side matches at most one row.
pub(super) fn is_unique_on_compared_columns(join: &LogicalJoin) -> (bool, bool) {
    let (bound_left, bound_right) = bound_columns(join);
    let mut memo = HashMap::new();
    (
        has_key_within(&join.left(), &bound_left, &mut memo),
        has_key_within(&join.right(), &bound_right, &mut memo),
    )
}

/// Returns the keys of a join.
///
/// When the condition binds a key of the right side (see [`bound_columns`]), a row of the left
/// side matches at most one row of the right side, so the keys of the left side are keys of an
/// inner or left outer join. Symmetrically for the left side and an inner or right outer join.
/// For an inner join, the union of a key of each side is a key too. A semi or anti join only
/// selects rows of the side it keeps. Full outer and as-of joins have no known key.
fn join_keys(join: &LogicalJoin, memo: &mut HashMap<PlanNodeId, Vec<Key>>) -> Vec<Key> {
    let (left, right) = (join.left(), join.right());
    let left_len = left.schema().len();
    let left_keys = unique_keys(&left, memo);
    let right_keys = unique_keys(&right, memo);
    let (bound_left, bound_right) = bound_columns(join);
    let left_is_unique = left_keys.iter().any(|key| key.is_subset(&bound_left));
    let right_is_unique = right_keys.iter().any(|key| key.is_subset(&bound_right));
    let shifted_right_keys = || -> Vec<Key> {
        right_keys
            .iter()
            .map(|key| shift_key(key, left_len))
            .collect()
    };
    // The keys over the internal columns of the join.
    let mut keys = vec![];
    match join.join_type() {
        JoinType::Inner => {
            for left_key in &left_keys {
                for right_key in &right_keys {
                    let mut key = left_key.clone();
                    key.extend(shift_key(right_key, left_len));
                    keys.push(key);
                }
            }
            if right_is_unique {
                keys.extend(left_keys.iter().cloned());
            }
            if left_is_unique {
                keys.extend(shifted_right_keys());
            }
        }
        JoinType::LeftOuter if right_is_unique => keys.extend(left_keys.iter().cloned()),
        JoinType::RightOuter if left_is_unique => keys.extend(shifted_right_keys()),
        // The internal columns of a semi or anti join are those of the side it keeps.
        JoinType::LeftSemi | JoinType::LeftAnti => keys.extend(left_keys.iter().cloned()),
        JoinType::RightSemi | JoinType::RightAnti => keys.extend(right_keys.iter().cloned()),
        // Fork: the compared columns of both sides, when each side is unique on them.
        JoinType::FullOuter => {
            if let Some(columns) =
                full_outer_join_columns(&left, &right, join.on(), memo).filter(|c| c.pair_is_key)
            {
                keys.push(columns.pair_key(left_len));
            }
        }
        _ => {}
    }
    let mut output_of = HashMap::new();
    for (output, internal) in join.output_indices().iter().enumerate() {
        output_of.entry(*internal).or_insert(output);
    }
    map_keys(keys, &output_of)
}

/// Fork: the columns that a full outer join compares, when both sides are unique on them
/// (`streaming_full_outer_join_keys`, `batch_full_outer_join_keys`).
struct FullOuterJoinColumns {
    /// A compared column of the left side, and the column of the right side (among the columns
    /// of the right side) that the condition compares it with.
    pairs: Vec<(usize, usize)>,
    /// Whether the compared columns of both sides are together a key of the join.
    pair_is_key: bool,
    /// Whether the columns `coalesce(l, r)` of all the pairs are together a key of the join.
    coalesce_is_key: bool,
}

impl FullOuterJoinColumns {
    /// The compared columns of both sides, as internal columns of the join.
    fn pair_key(&self, left_len: usize) -> Key {
        self.pairs
            .iter()
            .flat_map(|&(l, r)| [l, r + left_len])
            .collect()
    }
}

/// Whether the keys of full outer joins are derived.
fn full_outer_join_keys_enabled(plan: &PlanRef) -> bool {
    let ctx = plan.ctx();
    if ctx.is_stream_prune_baseline() {
        return false;
    }
    let config = ctx.session_ctx().config();
    config.streaming_full_outer_join_keys() || config.batch_full_outer_join_keys()
}

/// Fork: what is known of the columns compared by a full outer join of `left` and `right` on
/// `on`, when each side is unique on the columns that the condition compares with `=` or
/// `IS NOT DISTINCT FROM` to a column of the other side (of the simple types of
/// [`is_simple_type`]): a row of a side then matches at most one row of the other side, and is in
/// exactly one row of the output (with its match, or with `NULL`s).
///
/// The output holds three kinds of rows: `(l, r)` for a match, `(l, NULL..)` and `(NULL.., r)`.
/// Write `l.K` and `r.K` for the compared columns of a row of each side.
///
/// - The rows that hold a row of the left side differ on `l.K`, the other ones (`l.K` all `NULL`)
///   differ on `r.K`. `(l.K, r.K)` is therefore a key unless a row `(l, NULL..)` whose `l.K` is
///   all `NULL` meets a row `(NULL.., r)` whose `r.K` is all `NULL`: excluded when one compared
///   column of one side is never `NULL` (it is then `NULL` exactly in the rows that hold no row
///   of that side). `pair_is_key`.
/// - `coalesce(l.K, r.K)`, column by column, is `r.K` for a match and for `(NULL.., r)`, and
///   `l.K` for `(l, NULL..)` (for a match, the compared values are equal, and equal values of a
///   simple type are indistinguishable). Two rows that hold a row of the right side differ on it,
///   two rows `(l, NULL..)` too. A row `(l, NULL..)` and a row that holds `r` agree on it only if
///   `l.K` and `r.K` are the same, `NULL` compared as a value: when the condition holds nothing
///   but these comparisons, `l` and `r` would then match (and `l` would not be without match)
///   unless a pair compared with `=` is `NULL` on both sides, which is excluded when one of its
///   two columns is never `NULL`. With another conjunct in the condition, two rows with the same
///   compared values may both be without match: not a key. `coalesce_is_key`.
///
/// `None` when the sides are not both unique on the compared columns, or the variable is off.
fn full_outer_join_columns(
    left: &PlanRef,
    right: &PlanRef,
    on: &Condition,
    memo: &mut HashMap<PlanNodeId, Vec<Key>>,
) -> Option<FullOuterJoinColumns> {
    if !full_outer_join_keys_enabled(left) {
        return None;
    }
    let left_len = left.schema().len();
    let left_facts = column_facts(left);
    let right_facts = column_facts(right);
    let mut pairs = vec![];
    let mut only_comparisons = true;
    let mut one_side_non_null = false;
    let mut every_pair_meets = true;
    for conjunct in &on.conjunctions {
        let (pair, null_safe) = match (
            conjunct.as_eq_cond(),
            conjunct.as_is_not_distinct_from_cond(),
        ) {
            (Some(pair), _) => (pair, false),
            (None, Some(pair)) => (pair, true),
            (None, None) => {
                only_comparisons = false;
                continue;
            }
        };
        // Ordered by index: the first one is on the left side if the two sides differ.
        let (first, second) = pair;
        if !(first.index() < left_len
            && second.index() >= left_len
            && is_simple_type(&first.return_type())
            && first.return_type() == second.return_type())
        {
            only_comparisons = false;
            continue;
        }
        let (l, r) = (first.index(), second.index() - left_len);
        let non_null = left_facts.is_non_null(l) || right_facts.is_non_null(r);
        one_side_non_null |= non_null;
        every_pair_meets &= null_safe || non_null;
        if !pairs.contains(&(l, r)) {
            pairs.push((l, r));
        }
    }
    if pairs.is_empty() {
        return None;
    }
    let bound_left: BTreeSet<usize> = pairs.iter().map(|&(l, _)| l).collect();
    let bound_right: BTreeSet<usize> = pairs.iter().map(|&(_, r)| r).collect();
    if !has_key_within(left, &bound_left, memo) || !has_key_within(right, &bound_right, memo) {
        return None;
    }
    Some(FullOuterJoinColumns {
        pairs,
        pair_is_key: one_side_non_null,
        coalesce_is_key: only_comparisons && every_pair_meets,
    })
}

/// Fork: the key of a full outer join made of its compared columns of both sides, as output
/// columns of the join, if it is one (see [`full_outer_join_columns`]) and the join outputs them
/// all. For the functional dependencies of the join.
pub(crate) fn full_outer_join_pair_key(
    left: &PlanRef,
    right: &PlanRef,
    on: &Condition,
    output_indices: &[usize],
) -> Option<Vec<usize>> {
    let columns = full_outer_join_columns(left, right, on, &mut HashMap::new())
        .filter(|columns| columns.pair_is_key)?;
    columns
        .pair_key(left.schema().len())
        .into_iter()
        .map(|internal| output_indices.iter().position(|&o| o == internal))
        .collect()
}

/// Fork: the output columns of a projection of `exprs` over `input` that are together a key
/// because `input` is, below filters, a full outer join and they are the `coalesce(l.k, r.k)`
/// (or `coalesce(r.k, l.k)`: the values are the same when both are set) of every pair of columns
/// that it compares (see [`full_outer_join_columns`]).
fn full_outer_join_coalesce_key(
    exprs: &[ExprImpl],
    input: &PlanRef,
    memo: &mut HashMap<PlanNodeId, Vec<Key>>,
) -> Option<Key> {
    let mut node = input.clone();
    while let Some(filter) = node.as_logical_filter() {
        let next = filter.input();
        node = next;
    }
    let join = node.as_logical_join()?;
    if join.join_type() != JoinType::FullOuter {
        return None;
    }
    let (left, right) = (join.left(), join.right());
    let columns = full_outer_join_columns(&left, &right, join.on(), memo)
        .filter(|columns| columns.coalesce_is_key)?;
    let left_len = left.schema().len();
    let output_of = |internal: usize| join.output_indices().iter().position(|&o| o == internal);
    columns
        .pairs
        .iter()
        .map(|&(l, r)| {
            let pair = BTreeSet::from([output_of(l)?, output_of(r + left_len)?]);
            exprs.iter().position(|expr| {
                let ExprImpl::FunctionCall(call) = expr else {
                    return false;
                };
                call.func_type() == ExprType::Coalesce
                    && call.inputs().len() == 2
                    && call
                        .inputs()
                        .iter()
                        .map(|input| input.as_input_ref().map(|r| r.index()))
                        .collect::<Option<BTreeSet<usize>>>()
                        .is_some_and(|refs| refs == pair)
            })
        })
        .collect()
}

/// [`full_outer_join_coalesce_key`], for the functional dependencies of the projection.
pub(crate) fn full_outer_join_coalesce_key_of(
    exprs: &[ExprImpl],
    input: &PlanRef,
) -> Option<Vec<usize>> {
    full_outer_join_coalesce_key(exprs, input, &mut HashMap::new())
        .map(|key| key.into_iter().collect())
}

/// Removes an outer join whose optional side is not used and can not multiply the rows of the
/// other side.
///
/// ```text
/// Join(LeftOuter, on: f.dim_id = d.id, output: [f.id, f.amt])        Project(f.id, f.amt)
/// ├─Scan(f)                                                     =>   └─Scan(f)
/// └─Scan(d), with the key (id)
/// ```
///
/// - No column of the optional side is in the output of the join.
/// - The condition binds a key of the optional side (see [`bound_columns`]): a row of the other
///   side matches at most one row, and is in the output exactly once whether it matches or not.
///   The other conjuncts of the condition only remove matches.
///
/// The join, its states and the scan of the optional side disappear. An inner join can not be
/// removed this way: a row without a match is not in its output.
pub struct UnusedOuterJoinEliminateRule;

impl Rule<Logical> for UnusedOuterJoinEliminateRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let join = plan.as_logical_join()?;
        let (left, right) = (join.left(), join.right());
        let left_len = left.schema().len();
        let output = join.output_indices();
        let (bound_left, bound_right) = bound_columns(join);
        let mut memo = HashMap::new();
        let right_is_unused = output.iter().all(|&index| index < left_len);
        let left_is_unused = output.iter().all(|&index| index >= left_len);
        match join.join_type() {
            JoinType::LeftOuter if right_is_unused => {
                has_key_within(&right, &bound_right, &mut memo)
                    .then(|| LogicalProject::with_out_col_idx(left, output.iter().copied()).into())
            }
            JoinType::RightOuter if left_is_unused => has_key_within(&left, &bound_left, &mut memo)
                .then(|| {
                    LogicalProject::with_out_col_idx(
                        right,
                        output.iter().map(|&index| index - left_len),
                    )
                    .into()
                }),
            _ => None,
        }
    }
}

impl UnusedOuterJoinEliminateRule {
    pub fn create() -> BoxedRule {
        Box::new(UnusedOuterJoinEliminateRule)
    }
}

/// Removes an aggregation, a top-n or a dedup whose groups all hold exactly one row, because the
/// group key contains a key of the input.
///
/// - `Agg` with a group key and without grouping sets: a projection that computes every aggregate
///   over its single row (see [`agg_over_one_row`]). `SELECT DISTINCT` is such an aggregation
///   without aggregate. Left untouched if one of its aggregates is not listed there.
/// - `TopN` without offset that keeps at least one row per group: its input.
/// - `Dedup`: its input.
///
/// The group key must not be empty for an aggregation: without group key it emits a row over an
/// empty input.
pub struct AggOnKeyEliminateRule;

impl Rule<Logical> for AggOnKeyEliminateRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let mut memo = HashMap::new();
        if let Some(agg) = plan.as_logical_agg() {
            return Self::apply_agg(agg, &mut memo);
        }
        if let Some(top_n) = plan.as_logical_top_n() {
            let input = top_n.input();
            let group_key: BTreeSet<usize> = top_n.group_key().iter().copied().collect();
            return (top_n.offset() == 0
                && top_n.limit_attr().limit() >= 1
                && has_key_within(&input, &group_key, &mut memo))
            .then_some(input);
        }
        let dedup = plan.as_logical_dedup()?;
        let input = dedup.input();
        let dedup_cols: BTreeSet<usize> = dedup.dedup_cols().iter().copied().collect();
        has_key_within(&input, &dedup_cols, &mut memo).then_some(input)
    }
}

impl AggOnKeyEliminateRule {
    pub fn create() -> BoxedRule {
        Box::new(AggOnKeyEliminateRule)
    }

    fn apply_agg(agg: &LogicalAgg, memo: &mut HashMap<PlanNodeId, Vec<Key>>) -> Option<PlanRef> {
        if agg.group_key().is_empty() || !agg.grouping_sets().is_empty() {
            return None;
        }
        let input = agg.input();
        let group_key: BTreeSet<usize> = agg.group_key().indices().collect();
        if !has_key_within(&input, &group_key, memo) {
            return None;
        }
        let extended = extended_keys_enabled(&input.ctx());
        // The output columns are the group key columns, then the aggregate calls.
        let mut exprs: Vec<ExprImpl> = agg
            .group_key()
            .indices()
            .map(|index| InputRef::new(index, input.schema()[index].data_type.clone()).into())
            .collect();
        for call in agg.agg_calls() {
            exprs.push(agg_over_one_row_extended(call, extended)?);
        }
        Some(LogicalProject::create(input, exprs))
    }
}

fn case_when(condition: ExprImpl, then: ExprImpl, otherwise: ExprImpl) -> ExprImpl {
    let return_type = then.return_type();
    FunctionCall::new_unchecked(
        ExprType::Case,
        vec![condition, then, otherwise],
        return_type,
    )
    .into()
}

/// Returns the result of an aggregate call over a group of exactly one row, as an expression of
/// that row, for the built-in aggregates whose result has a simple form:
///
/// - `count(*)` is `1`, `count(x)` is `1` if `x` is not `NULL` and `0` otherwise;
/// - `sum`, `min`, `max`, `first_value`, `last_value`, `bool_and`, `bool_or`, `bit_and`, `bit_or`,
///   `bit_xor` of `x` are `x`, cast to the type of the aggregate; so is the internal aggregate
///   that carries a column that the group key determines;
/// - `string_agg(x, delimiter)` is `x`.
///
/// With a `FILTER` clause that is not `TRUE` for the row, the group is empty for the call: a
/// `count` is `0`, the others are `NULL`. The `DISTINCT` and `ORDER BY` clauses do not change the
/// result over one row.
pub(super) fn agg_over_one_row(call: &PlanAggCall) -> Option<ExprImpl> {
    let AggType::Builtin(kind) = &call.agg_type else {
        return None;
    };
    if !call.direct_args.is_empty() {
        return None;
    }
    let argument = |index: usize| -> ExprImpl { call.inputs[index].clone().into() };
    let (value, on_empty) = match (*kind, call.inputs.len()) {
        (PbAggKind::Count, 0) if call.return_type == DataType::Int64 => {
            (ExprImpl::literal_bigint(1), ExprImpl::literal_bigint(0))
        }
        (PbAggKind::Count, 1) if call.return_type == DataType::Int64 => {
            let is_not_null = FunctionCall::new_unchecked(
                ExprType::IsNotNull,
                vec![argument(0)],
                DataType::Boolean,
            )
            .into();
            (
                case_when(
                    is_not_null,
                    ExprImpl::literal_bigint(1),
                    ExprImpl::literal_bigint(0),
                ),
                ExprImpl::literal_bigint(0),
            )
        }
        (
            PbAggKind::Sum
            | PbAggKind::Min
            | PbAggKind::Max
            | PbAggKind::FirstValue
            | PbAggKind::LastValue
            | PbAggKind::InternalLastSeenValue
            | PbAggKind::BoolAnd
            | PbAggKind::BoolOr
            | PbAggKind::BitAnd
            | PbAggKind::BitOr
            | PbAggKind::BitXor,
            1,
        )
        | (PbAggKind::StringAgg, 2) => (
            argument(0).cast_explicit(&call.return_type).ok()?,
            ExprImpl::literal_null(call.return_type.clone()),
        ),
        _ => return None,
    };
    Some(match call.filter.as_expr_unless_true() {
        Some(filter) => case_when(filter, value, on_empty),
        None => value,
    })
}

/// Fork, with the extended unique keys on: [`agg_over_one_row`], and also `avg(x)` (`x` cast to
/// the type of the aggregate), `sum0(x)` (`coalesce(x, 0)`), `array_agg(x)` (`array[x]`, `NULL`
/// included) and `jsonb_agg(x)` (`jsonb_build_array(x)`). Only for a final result over one row:
/// not a partial result (`AggUnionTransposeRule` finishes partial results with the same calls).
fn agg_over_one_row_extended(call: &PlanAggCall, extended: bool) -> Option<ExprImpl> {
    if let Some(expr) = agg_over_one_row(call) {
        return Some(expr);
    }
    if !extended {
        return None;
    }
    let AggType::Builtin(kind) = &call.agg_type else {
        return None;
    };
    if !call.direct_args.is_empty() {
        return None;
    }
    let argument = |index: usize| -> ExprImpl { call.inputs[index].clone().into() };
    let (value, on_empty) = match (*kind, call.inputs.len()) {
        (PbAggKind::Avg, 1) => (
            argument(0).cast_explicit(&call.return_type).ok()?,
            ExprImpl::literal_null(call.return_type.clone()),
        ),
        (PbAggKind::Sum0, 1) if call.return_type == DataType::Int64 => (
            FunctionCall::new_unchecked(
                ExprType::Coalesce,
                vec![
                    argument(0).cast_explicit(&call.return_type).ok()?,
                    ExprImpl::literal_bigint(0),
                ],
                DataType::Int64,
            )
            .into(),
            ExprImpl::literal_bigint(0),
        ),
        (PbAggKind::ArrayAgg, 1)
            if matches!(&call.return_type, DataType::List(list)
                if *list.elem() == call.inputs[0].return_type()) =>
        {
            (
                FunctionCall::new_unchecked(
                    ExprType::Array,
                    vec![argument(0)],
                    call.return_type.clone(),
                )
                .into(),
                ExprImpl::literal_null(call.return_type.clone()),
            )
        }
        (PbAggKind::JsonbAgg, 1) if call.return_type == DataType::Jsonb => (
            FunctionCall::new(ExprType::JsonbBuildArray, vec![argument(0)])
                .ok()?
                .into(),
            ExprImpl::literal_null(DataType::Jsonb),
        ),
        _ => return None,
    };
    Some(match call.filter.as_expr_unless_true() {
        Some(filter) => case_when(filter, value, on_empty),
        None => value,
    })
}
