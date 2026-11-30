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

//! A table joined back on its key with an aggregation, grouped by that key, of rows derived from
//! itself: the aggregation evaluated per row of the table. Used on demand, behind
//! `streaming_unnest_lateral_functions` for streaming plans and `batch_unnest_lateral_functions` for
//! batch plans; and in its extended form (see [`SelfAggregateJoinRule::create_folding`]) behind
//! `streaming_fold_key_self_join` and `batch_fold_key_self_join`.

use std::collections::{BTreeSet, HashMap};

use risingwave_common::catalog::TableId;
use risingwave_common::types::DataType;
use risingwave_expr::aggregate::{AggType, PbAggKind};
use risingwave_pb::plan_common::JoinType;

use super::join_below_group_op_rule::unstable_columns;
use super::lateral_table_function_rule::{PaddingTest, padding_test, per_row_agg_call, supported};
use super::never_true_predicate_rule::is_simple_type;
use super::prelude::{PlanRef, *};
use super::repeated_lookup_merge_rule::{map_input_refs, referred_columns};
use super::unique_key_simplify_rule::{is_unique_on_compared_columns, unique_keys_of};
use crate::catalog::table_catalog::TableType;
use crate::expr::{
    Expr, ExprImpl, ExprType, FunctionCall, ImpureAnalyzer, InputRef, TableFunction,
    TableFunctionType,
};
use crate::optimizer::plan_node::generic::{Agg, GenericPlanRef};
use crate::optimizer::plan_node::{
    LogicalAgg, LogicalFilter, LogicalJoin, LogicalProject, LogicalProjectSet, LogicalScan,
    PlanAggCall, PlanNodeId, PlanTreeNodeBinary, PlanTreeNodeUnary, VisitExprsRecursive,
};
use crate::utils::{Condition, IndexSet};

/// Evaluates per row of a table an aggregation of rows derived from that table, grouped by its
/// key, that the table is joined back with on its key.
///
/// ```text
///   LogicalJoin [left outer or inner, T.key = A.key]
///   /                      \
/// [T: projections, filters]  LogicalAgg [group by T2.key]
///                              |
///                            [from T2 only: projections, filters, ProjectSet, joins with
///                             other relations on their left side]
///                              |
///                            Scan T2 (the same table)
/// ```
///
/// The table is read once: the rows that the right side derives from a row of `T` are computed on
/// that row, keeping every row of `T` (a function that returns no row gives one padded row, see
/// `LateralTableFunctionRule`; a filter and an inner join become a flag on the rows instead of
/// dropping them: an inner join becomes a left outer join, matched when a column that its
/// condition compares for equality is not NULL). The aggregation is then grouped by the key of
/// `T`, each call filtered on the flag, and counts the flagged rows: a row of `T` with no flagged
/// row had no group on the right side, so its right columns are NULL (left outer join) or the row
/// is dropped (inner join).
///
/// Sound because the key of `T` is a unique key of the table (proven from its definition, never
/// assumed): the row of the left side and the group that the condition matches it with come from
/// the same row of `T`, and every column of the group key is computed from that row only.
///
/// Both forms have a cost guard (see [`carries_through_state`] and [`CARRIED_WIDTH_LIMIT`]): the
/// join back is kept when wide columns of `T` would be kept once per derived row.
///
/// The variant for batch plans (`create_for_batch`) computes `sum` as it is: a batch `sum` over no
/// row is NULL, where a streaming `sum` returns 0 once its non-NULL values are retracted.
///
/// The extended form (`create_folding`, `create_folding_for_batch`) folds more shapes of the same
/// self-join (see [`Opts::extended`]): the relation `T` may be a shared sub-plan with a proven
/// unique key instead of a table, the derived rows may go through an aggregation grouped by the
/// key of `T` (two stacked aggregations), the aggregate calls may be `DISTINCT`, and the condition
/// may compare columns of `T` other than its key, as long as it covers a unique key with columns of
/// the group key.
pub struct SelfAggregateJoinRule {
    for_batch: bool,
    extended: bool,
    /// Extended form only: when it refuses a join (its conditions or its cost guard), the first
    /// form is tried, exactly as its own stage would (set when the variable of the first form is
    /// set too, so that the extended form never undoes what the first form folds).
    fallback: bool,
}

/// What a rewrite may do, see [`SelfAggregateJoinRule`].
#[derive(Clone, Copy)]
struct Opts {
    /// A `sum` is NULL when it saw no non-NULL value (streaming plans).
    guard_sum: bool,
    /// The extended form:
    /// - the relation may be a shared sub-plan with a unique key (see [`Relation::Shared`]);
    /// - the derived rows may go through an aggregation whose groups hold rows of one row of the
    ///   relation (its group key holds the key of the relation);
    /// - `DISTINCT` aggregate calls;
    /// - the condition may compare any column of the relation, as a column of the group key or as
    ///   an `internal_last_seen_value` of it, as long as the compared columns of the group key
    ///   hold a unique key of the relation;
    /// - every expression of the derived rows must be pure: an impure one is not merged.
    extended: bool,
    /// A batch plan: a shared sub-plan is evaluated once per reader, so the relation must give the
    /// same rows to every evaluation.
    for_batch: bool,
}

impl Rule<Logical> for SelfAggregateJoinRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let join = plan.as_logical_join()?;
        let opts = Opts {
            guard_sum: !self.for_batch,
            extended: self.extended,
            for_batch: self.for_batch,
        };
        if let Some(result) = apply_with(join, opts) {
            return Some(result);
        }
        if self.extended && self.fallback {
            return apply_with(
                join,
                Opts {
                    extended: false,
                    ..opts
                },
            );
        }
        None
    }
}

/// The rewrite of the join in the given form, trying both sides of an inner join.
fn apply_with(join: &LogicalJoin, opts: Opts) -> Option<PlanRef> {
    match join.join_type() {
        JoinType::LeftOuter | JoinType::Inner => {
            if let Some(result) = rewrite(join, opts) {
                return Some(result);
            }
            if join.join_type() == JoinType::Inner {
                return rewrite(&swap(join, JoinType::Inner), opts);
            }
            None
        }
        JoinType::RightOuter => rewrite(&swap(join, JoinType::LeftOuter), opts),
        _ => None,
    }
}

impl SelfAggregateJoinRule {
    pub fn create() -> BoxedRule {
        Box::new(SelfAggregateJoinRule {
            for_batch: false,
            extended: false,
            fallback: false,
        })
    }

    /// The variant for batch plans, see the rule.
    pub fn create_for_batch() -> BoxedRule {
        Box::new(SelfAggregateJoinRule {
            for_batch: true,
            extended: false,
            fallback: false,
        })
    }

    /// The extended form for streaming plans (`streaming_fold_key_self_join`), see the rule;
    /// `fallback`: the first form where the extended one refuses.
    pub fn create_folding(fallback: bool) -> BoxedRule {
        Box::new(SelfAggregateJoinRule {
            for_batch: false,
            extended: true,
            fallback,
        })
    }

    /// The extended form for batch plans (`batch_fold_key_self_join`), see the rule;
    /// `fallback`: the first form where the extended one refuses.
    pub fn create_folding_for_batch(fallback: bool) -> BoxedRule {
        Box::new(SelfAggregateJoinRule {
            for_batch: true,
            extended: true,
            fallback,
        })
    }
}

/// The relation that both sides of the join read: the left side carries its rows, the right side
/// aggregates rows derived from them.
#[derive(Clone)]
enum Relation {
    /// A table, read by scans. Its columns are the columns of the table; its key is the key of the
    /// table (proven from its definition).
    Table(TableId),
    /// A shared sub-plan that both sides read (the same node). Its columns are its output columns;
    /// its keys are the unique keys proven on its input (see [`unique_keys_of`]), on columns of the
    /// simple types (two equal values are the same value). The share is evaluated once in a
    /// streaming plan; in a batch plan its input must give the same rows to every evaluation.
    Shared(PlanNodeId),
}

impl Relation {
    fn is_scan_of(&self, scan: &LogicalScan) -> bool {
        matches!(self, Relation::Table(id) if scan.table().id == *id && scan.as_of().is_none())
    }

    fn is_share(&self, plan: &PlanRef) -> bool {
        matches!(self, Relation::Shared(id) if plan.as_logical_share().is_some() && plan.id() == *id)
    }
}

/// A relation that the derived rows read, with its keys and how to read it.
struct Candidate {
    relation: Relation,
    /// The unique keys of the relation, on its columns.
    keys: Vec<Vec<usize>>,
    /// The scan at the bottom of the derived rows (a table).
    leaf: Option<LogicalScan>,
}

/// The relations that the derived rows read down the path of their left inputs: the table at the
/// bottom, then (extended form) every share on the way that has a unique key.
fn candidates(derived: &PlanRef, opts: Opts) -> Vec<Candidate> {
    let mut shares = vec![];
    let mut plan = derived.clone();
    let leaf = loop {
        if let Some(scan) = plan.as_logical_scan() {
            break Some(scan.clone());
        }
        if opts.extended
            && plan.as_logical_share().is_some()
            && let Some(keys) = share_keys(&plan, opts.for_batch)
        {
            shares.push(Candidate {
                relation: Relation::Shared(plan.id()),
                keys,
                leaf: None,
            });
        }
        let next = if let Some(join) = plan.as_logical_join() {
            join.left()
        } else {
            let inputs = plan.inputs();
            match &inputs[..] {
                [input] => input.clone(),
                _ => break None,
            }
        };
        plan = next;
    };
    let mut out = vec![];
    if let Some(leaf) = leaf
        && leaf.as_of().is_none()
        && !matches!(leaf.table().table_type(), TableType::Internal)
    {
        let key = leaf.table().stream_key();
        if !key.is_empty() {
            out.push(Candidate {
                relation: Relation::Table(leaf.table().id),
                keys: vec![key],
                leaf: Some(leaf),
            });
        }
    }
    out.extend(shares);
    out
}

/// The unique keys of a share, on columns of the simple types, when its rows are the same for
/// both readers: no impure expression (streaming, evaluated once), and in a batch plan (evaluated
/// once per reader) no column that may differ between two evaluations.
fn share_keys(share: &PlanRef, for_batch: bool) -> Option<Vec<Vec<usize>>> {
    let inputs = share.inputs();
    let [input] = &inputs[..] else {
        return None;
    };
    if for_batch {
        if !unstable_columns(input)?.is_clear() {
            return None;
        }
    } else if has_impure_expr(input) {
        return None;
    }
    let fields = share.schema().fields();
    let mut keys: Vec<Vec<usize>> = unique_keys_of(share)
        .into_iter()
        .filter(|key| {
            !key.is_empty()
                && key
                    .iter()
                    .all(|&column| is_simple_type(&fields[column].data_type()))
        })
        .map(|key| key.into_iter().collect())
        .collect();
    keys.sort_by_key(|key| key.len());
    (!keys.is_empty()).then_some(keys)
}

/// Whether a node of the plan holds an impure expression (`random()`, `now()`, a volatile
/// user-defined function...).
fn has_impure_expr(plan: &PlanRef) -> bool {
    let mut analyzer = ImpureAnalyzer::default();
    plan.visit_exprs_recursive(&mut analyzer);
    analyzer.is_impure()
}

/// The join with its two sides exchanged, of the given type, with the same output.
fn swap(join: &LogicalJoin, join_type: JoinType) -> LogicalJoin {
    let left_len = join.left().schema().len();
    let right_len = join.right().schema().len();
    let moved = |index: usize| {
        if index < left_len {
            index + right_len
        } else {
            index - left_len
        }
    };
    let on = Condition {
        conjunctions: join
            .on()
            .conjunctions
            .iter()
            .map(|e| {
                map_input_refs(e, |r| {
                    InputRef::new(moved(r.index()), r.return_type()).into()
                })
            })
            .collect(),
    };
    let output = join.output_indices().iter().map(|&index| moved(index));
    LogicalJoin::with_output_indices(join.right(), join.left(), join_type, on, output.collect())
}

fn rewrite(join: &LogicalJoin, opts: Opts) -> Option<PlanRef> {
    let (left, right, on, join_type, output_indices) = join.clone().decompose();
    if !matches!(join_type, JoinType::LeftOuter | JoinType::Inner) {
        return None;
    }

    // The right side: an aggregation, maybe under a projection, of rows derived from a relation.
    let (agg_plan, right_exprs) = match right.as_logical_project() {
        Some(project) => (project.input(), Some(project.exprs().clone())),
        None => (right.clone(), None),
    };
    let agg = agg_plan.as_logical_agg()?;
    if !agg.grouping_sets().is_empty()
        || !agg
            .agg_calls()
            .iter()
            .all(|call| per_row_call(call, opts.extended))
    {
        return None;
    }
    let derived = agg.input();
    let parts = JoinParts {
        left: &left,
        right_len: right.schema().len(),
        on: &on,
        join_type,
        output_indices: &output_indices,
        agg,
        derived: &derived,
        right_exprs: right_exprs.as_ref(),
    };
    candidates(&derived, opts)
        .iter()
        .find_map(|candidate| fold(&parts, candidate, opts))
}

/// The join and its right side, see [`rewrite`].
struct JoinParts<'a> {
    left: &'a PlanRef,
    right_len: usize,
    on: &'a Condition,
    join_type: JoinType,
    output_indices: &'a [usize],
    agg: &'a LogicalAgg,
    derived: &'a PlanRef,
    right_exprs: Option<&'a Vec<ExprImpl>>,
}

/// The aggregate calls computed per row of the relation: those of
/// `LateralTableFunctionRule`, and in the extended form their `DISTINCT` variants (a distinct
/// call with a filter deduplicates the rows that pass the filter, in batch and streaming plans) and
/// `internal_last_seen_value` of a column of the relation (checked in [`fold`]).
fn per_row_call(call: &PlanAggCall, extended: bool) -> bool {
    if extended
        && call.agg_type == AggType::Builtin(PbAggKind::InternalLastSeenValue)
        && !call.distinct
        && call.inputs.len() == 1
    {
        return true;
    }
    if call.distinct && extended {
        let mut call = call.clone();
        call.distinct = false;
        return per_row_agg_call(&call);
    }
    per_row_agg_call(call)
}

/// The rewrite of the join for one relation that the derived rows read.
fn fold(parts: &JoinParts<'_>, candidate: &Candidate, opts: Opts) -> Option<PlanRef> {
    let JoinParts {
        left,
        right_len,
        on,
        join_type,
        output_indices,
        agg,
        derived,
        right_exprs,
    } = *parts;
    let left_len = left.schema().len();
    let relation = &candidate.relation;
    let group_key: Vec<usize> = agg.group_key().indices().collect();
    // Each column of the group key, as an expression of the row of the relation it comes from.
    let group_traces: Vec<ExprImpl> = group_key
        .iter()
        .map(|&column| trace(derived, column, relation))
        .collect::<Option<_>>()?;
    // An `internal_last_seen_value` call reads a value of the row of the relation, the same in
    // every row derived from it.
    for call in agg.agg_calls() {
        if call.agg_type == AggType::Builtin(PbAggKind::InternalLastSeenValue) {
            trace(derived, call.inputs[0].index(), relation)?;
        }
    }
    // The column of the relation that each output column of the right side is, if it is one (in
    // the first form, a column of the key only), and whether it is a column of the group key.
    let right_relation_column = |output: usize| -> Option<(usize, bool)> {
        let agg_output = match right_exprs {
            Some(exprs) => exprs[output].as_input_ref()?.index(),
            None => output,
        };
        let (column, in_group_key) = match group_traces.get(agg_output) {
            Some(trace) => (trace.as_input_ref()?.index(), true),
            // Extended form: `internal_last_seen_value` of a column of the relation, the form
            // that a column of the group key takes once the other columns of the group key
            // determine it. The groups that the condition matches hold the rows derived from one
            // row of the relation (the compared columns hold its key), where that column has one
            // value.
            None if opts.extended => {
                let call = &agg.agg_calls()[agg_output - group_traces.len()];
                if call.agg_type != AggType::Builtin(PbAggKind::InternalLastSeenValue)
                    || call.distinct
                    || !call.filter.always_true()
                {
                    return None;
                }
                let [input] = &call.inputs[..] else {
                    return None;
                };
                let column = trace(derived, input.index(), relation)?
                    .as_input_ref()?
                    .index();
                (column, false)
            }
            None => return None,
        };
        (opts.extended || candidate.keys[0].contains(&column)).then_some((column, in_group_key))
    };

    // The condition: only equalities between a column of the left side and a column of the
    // relation in the group key, covering a whole unique key. The columns of the left side must be
    // the same columns of a row of the relation that the left side carries, see `attach`.
    let mut compared = vec![];
    // The compared columns that are columns of the group key: the key must be among them, so
    // that a group holds the rows derived from one row of the relation.
    let mut compared_in_group_key = BTreeSet::new();
    // The columns compared with `=`, which a NULL never matches.
    let mut compared_with_equal = BTreeSet::new();
    for conjunct in &on.conjunctions {
        let ExprImpl::FunctionCall(call) = conjunct else {
            return None;
        };
        if !matches!(
            call.func_type(),
            ExprType::Equal | ExprType::IsNotDistinctFrom
        ) {
            return None;
        }
        let [ExprImpl::InputRef(a), ExprImpl::InputRef(b)] = call.inputs() else {
            return None;
        };
        let (l, r) = if a.index() < left_len && b.index() >= left_len {
            (a.index(), b.index() - left_len)
        } else if b.index() < left_len && a.index() >= left_len {
            (b.index(), a.index() - left_len)
        } else {
            return None;
        };
        let (column, in_group_key) = right_relation_column(r)?;
        compared.push((l, column));
        if in_group_key {
            compared_in_group_key.insert(column);
        }
        if call.func_type() == ExprType::Equal {
            compared_with_equal.insert(column);
        }
    }
    let covered: BTreeSet<usize> = compared.iter().map(|&(_, c)| c).collect();
    let key: Vec<usize> = if opts.extended {
        // The shortest unique key that the compared columns of the group key hold.
        candidate
            .keys
            .iter()
            .find(|key| key.iter().all(|c| compared_in_group_key.contains(c)))?
            .clone()
    } else {
        let key = candidate.keys[0].clone();
        if covered.len() != key.len() {
            return None;
        }
        key
    };

    // The columns of the relation that the derived rows need.
    let mut needed: BTreeSet<usize> = key.iter().copied().collect();
    needed.extend(referred_columns(&group_traces));
    if let Some(leaf) = &candidate.leaf {
        needed.extend(leaf.output_col_idx().iter().copied());
        needed.extend(referred_columns(&leaf.predicate().conjunctions));
    }

    let per_row = PerRow {
        relation,
        key: &key,
        needed: &needed,
        derived,
        agg_calls: agg.agg_calls(),
        group_traces: &group_traces,
        right_exprs,
        outer: join_type == JoinType::LeftOuter,
        compared_with_equal: &compared_with_equal,
        guard_sum: opts.guard_sum,
        extended: opts.extended,
    };
    // The columns of the left side that the join reads: the others are pruned after the rewrite.
    let mut required: BTreeSet<usize> = output_indices
        .iter()
        .copied()
        .filter(|&i| i < left_len)
        .collect();
    required.extend(compared.iter().map(|&(l, _)| l));
    let (new_left, extras) = attach(left, &compared, &required, &per_row)?;
    // The extra columns: the columns of the right side, then whether the row is matched.
    if extras.len() != right_len + 1 {
        return None;
    }
    let mut result = new_left;
    if join_type == JoinType::Inner {
        let matched = InputRef::new(extras[right_len], DataType::Boolean);
        result = LogicalFilter::create(result, Condition::with_expr(matched.into()));
    }
    let exprs = output_indices
        .iter()
        .map(|&i| {
            let at = if i < left_len {
                i
            } else {
                extras[i - left_len]
            };
            InputRef::new(at, result.schema()[at].data_type()).into()
        })
        .collect();
    Some(LogicalProject::new(result, exprs).into())
}

/// The column of the table that each output column of the input of a share is, when the input is
/// the scan of the table under projections that pick columns and filters: one row per row of the
/// table that it reads.
fn shared_table_columns(plan: &PlanRef, table_id: TableId) -> Option<Vec<Option<usize>>> {
    if let Some(scan) = plan.as_logical_scan() {
        if scan.table().id != table_id || scan.as_of().is_some() {
            return None;
        }
        return Some(scan.output_col_idx().iter().map(|&c| Some(c)).collect());
    }
    if let Some(project) = plan.as_logical_project() {
        let input = shared_table_columns(&project.input(), table_id)?;
        return Some(
            project
                .exprs()
                .iter()
                .map(|e| e.as_input_ref().and_then(|r| input[r.index()]))
                .collect(),
        );
    }
    if let Some(filter) = plan.as_logical_filter() {
        return shared_table_columns(&filter.input(), table_id);
    }
    None
}

/// What the aggregation of the right side needs to be computed on the rows of the table.
struct PerRow<'a> {
    relation: &'a Relation,
    /// The unique key of the relation that the condition covers, on its columns.
    key: &'a [usize],
    needed: &'a BTreeSet<usize>,
    derived: &'a PlanRef,
    agg_calls: &'a [PlanAggCall],
    group_traces: &'a [ExprImpl],
    right_exprs: Option<&'a Vec<ExprImpl>>,
    outer: bool,
    compared_with_equal: &'a BTreeSet<usize>,
    /// A `sum` is NULL when it saw no non-NULL value, see `SelfAggregateJoinRule`.
    guard_sum: bool,
    /// The extended form, see [`Opts::extended`].
    extended: bool,
}

impl PerRow<'_> {
    /// The rows of the table (a scan, or a share of a scan) with the columns of the right side
    /// and the matched flag appended: the derived rows of each row are aggregated, grouped by the
    /// key of the table.
    fn build(
        &self,
        rows: PlanRef,
        position: &HashMap<usize, usize>,
        original_len: usize,
        required: &BTreeSet<usize>,
    ) -> Option<PlanRef> {
        let rows_len = rows.schema().len();
        // Cost guard (both forms): the columns that the left side reads from the relation
        // (`required`, the others are pruned), other than its key, are carried along the derived
        // rows up to the aggregation. Through a stateful operator that sees several derived rows
        // per row of the relation, they would be kept once per derived row; refused unless they
        // are narrow.
        let key_positions: BTreeSet<usize> = self.key.iter().map(|c| position[c]).collect();
        let carried: Vec<DataType> = required
            .iter()
            .copied()
            .filter(|p| *p < original_len && !key_positions.contains(p))
            .map(|p| rows.schema()[p].data_type())
            .collect();
        if !carried_columns_are_narrow(&carried)
            && carries_through_state(self.derived, self.relation)
        {
            return None;
        }
        let ctx = Ctx {
            rows: rows.clone(),
            rows_len,
            position,
            relation: self.relation,
            key: self.key,
            extended: self.extended,
        };
        let per_row = derive(self.derived, &ctx)?;
        let offset = rows_len + 1;
        let flag = Condition::with_expr(InputRef::new(rows_len, DataType::Boolean).into());
        let mut calls = vec![];
        let mut guards = vec![];
        for call in self.agg_calls {
            let mut call = call.clone();
            for input in &mut call.inputs {
                input.shift_with_offset(offset as isize);
            }
            for order in &mut call.order_by {
                order.column_index += offset;
            }
            let conjunctions = call
                .filter
                .conjunctions
                .iter()
                .map(|e| {
                    map_input_refs(e, |r| {
                        InputRef::new(r.index() + offset, r.return_type()).into()
                    })
                })
                .collect();
            call.filter = Condition { conjunctions }.and(flag.clone());
            if self.guard_sum && call.agg_type == AggType::Builtin(PbAggKind::Sum) {
                guards.push((
                    calls.len(),
                    count_call(call.inputs.clone(), call.filter.clone()),
                ));
            }
            calls.push(call);
        }
        let mut group: Vec<usize> = self.key.iter().map(|c| position[c]).collect();
        group.sort_unstable();
        group.dedup();
        let key_len = group.len();
        let calls_len = calls.len();
        let mut call_values: Vec<ExprImpl> = calls
            .iter()
            .enumerate()
            .map(|(j, call)| InputRef::new(key_len + j, call.return_type.clone()).into())
            .collect();
        for (g, (j, guard)) in guards.into_iter().enumerate() {
            let count = InputRef::new(key_len + calls_len + g, DataType::Int64);
            let return_type = call_values[j].return_type();
            call_values[j] = case_when(
                greater_than_zero(count),
                call_values[j].clone(),
                return_type,
            );
            calls.push(guard);
        }
        let matched_rows = InputRef::new(key_len + calls.len(), DataType::Int64);
        calls.push(count_call(vec![], flag));
        // The value of each column of the rows after the aggregation.
        let mut row_values: Vec<ExprImpl> = vec![];
        for p in 0..rows_len {
            let data_type = rows.schema()[p].data_type();
            let at = match group.iter().position(|&g| g == p) {
                Some(at) => at,
                None => {
                    calls.push(PlanAggCall {
                        agg_type: PbAggKind::InternalLastSeenValue.into(),
                        return_type: data_type.clone(),
                        inputs: vec![InputRef::new(p, data_type.clone())],
                        distinct: false,
                        order_by: vec![],
                        filter: Condition::true_cond(),
                        direct_args: vec![],
                    });
                    key_len + calls.len() - 1
                }
            };
            row_values.push(InputRef::new(at, data_type).into());
        }
        let agg: PlanRef = Agg::new(calls, IndexSet::from(group), per_row).into();
        // The row of the table had a group on the right side, and the condition matches it.
        let mut matched = vec![greater_than_zero(matched_rows)];
        for column in self.compared_with_equal {
            let value = row_values[position[column]].clone();
            matched.push(
                FunctionCall::new_unchecked(ExprType::IsNotNull, vec![value], DataType::Boolean)
                    .into(),
            );
        }
        let matched = and_all(matched);
        let of_table = |expr: &ExprImpl| -> ExprImpl {
            map_input_refs(expr, |r| row_values[position[&r.index()]].clone())
        };
        let agg_values: Vec<ExprImpl> = self
            .group_traces
            .iter()
            .map(of_table)
            .chain(call_values)
            .collect();
        let right_values: Vec<ExprImpl> = match self.right_exprs {
            Some(exprs) => exprs
                .iter()
                .map(|e| map_input_refs(e, |r| agg_values[r.index()].clone()))
                .collect(),
            None => agg_values,
        };
        // [the columns of the rows as they were, the right side, matched]
        let mut exprs: Vec<ExprImpl> = row_values[..original_len].to_vec();
        for value in right_values {
            exprs.push(if self.outer {
                let return_type = value.return_type();
                case_when(matched.clone(), value, return_type)
            } else {
                value
            });
        }
        exprs.push(matched);
        Some(LogicalProject::new(agg, exprs).into())
    }
}

/// Appends to the output of `plan` the columns of the right side computed on the row of the
/// table whose key columns are the given output columns of `plan` (`(output column, key column
/// of the table)`), and returns their positions.
///
/// The row is found down a path of projections that pass the key columns as they are, filters,
/// and joins that keep every row of the side of the path (inner joins, the outer side of an outer
/// join), to a scan of the table or a share of such a scan (or, for a shared relation, to the
/// share itself). On that path every row of `plan` carries one real row of the relation, whose
/// columns are the given output columns: the aggregation is computed there, grouped by the key of
/// the relation, and its columns are passed up. A scan reads the columns that the derived rows
/// need; a shared scan must already read them, as the share is not changed.
///
/// `required`: the output columns of `plan` that the plan above reads.
fn attach(
    plan: &PlanRef,
    columns: &[(usize, usize)],
    required: &BTreeSet<usize>,
    per_row: &PerRow<'_>,
) -> Option<(PlanRef, Vec<usize>)> {
    let leaf_scan_of = |scan: &LogicalScan| -> bool {
        per_row.relation.is_scan_of(scan)
            && columns.iter().all(|&(o, c)| scan.output_col_idx()[o] == c)
    };
    let appended = |new: PlanRef, original_len: usize| -> (PlanRef, Vec<usize>) {
        let extras = (original_len..new.schema().len()).collect();
        (new, extras)
    };
    if let Some(scan) = plan.as_logical_scan() {
        if !leaf_scan_of(scan) {
            return None;
        }
        let output = scan.output_col_idx();
        let mut new_output = output.clone();
        for &c in per_row.needed {
            if !new_output.contains(&c) {
                new_output.push(c);
            }
        }
        let position: HashMap<usize, usize> = new_output
            .iter()
            .enumerate()
            .map(|(p, &c)| (c, p))
            .rev()
            .collect();
        let rows: PlanRef = scan.clone_with_output_indices(new_output).into();
        let new = per_row.build(rows, &position, output.len(), required)?;
        return Some(appended(new, output.len()));
    }
    if per_row.relation.is_share(plan) {
        // The shared relation itself: its columns are its output columns.
        if !columns.iter().all(|&(o, c)| o == c) {
            return None;
        }
        let len = plan.schema().len();
        let position: HashMap<usize, usize> = (0..len).map(|c| (c, c)).collect();
        let new = per_row.build(plan.clone(), &position, len, required)?;
        return Some(appended(new, len));
    }
    if let Some(share) = plan.as_logical_share() {
        // The share is kept as it is: the table columns of its output must hold what is needed.
        let Relation::Table(table_id) = per_row.relation else {
            return None;
        };
        let columns_of_share = shared_table_columns(&share.input(), *table_id)?;
        if !columns.iter().all(|&(o, c)| columns_of_share[o] == Some(c)) {
            return None;
        }
        let mut position = HashMap::new();
        for &c in per_row.needed {
            position.insert(c, columns_of_share.iter().position(|&o| o == Some(c))?);
        }
        let len = columns_of_share.len();
        let new = per_row.build(plan.clone(), &position, len, required)?;
        return Some(appended(new, len));
    }
    if let Some(project) = plan.as_logical_project() {
        let inner_columns = columns
            .iter()
            .map(|&(o, c)| Some((project.exprs()[o].as_input_ref()?.index(), c)))
            .collect::<Option<Vec<_>>>()?;
        let mut inner_required = referred_columns(required.iter().map(|&o| &project.exprs()[o]));
        inner_required.extend(inner_columns.iter().map(|&(i, _)| i));
        let (input, extras) = attach(&project.input(), &inner_columns, &inner_required, per_row)?;
        let mut exprs = project.exprs().clone();
        let original_len = exprs.len();
        for at in extras {
            exprs.push(InputRef::new(at, input.schema()[at].data_type()).into());
        }
        return Some(appended(
            LogicalProject::new(input, exprs).into(),
            original_len,
        ));
    }
    if let Some(filter) = plan.as_logical_filter() {
        let mut inner_required = required.clone();
        inner_required.extend(referred_columns(&filter.predicate().conjunctions));
        let (input, extras) = attach(&filter.input(), columns, &inner_required, per_row)?;
        return Some((
            LogicalFilter::new(input, filter.predicate().clone()).into(),
            extras,
        ));
    }
    if let Some(join) = plan.as_logical_join() {
        let (join_left, join_right, on, join_type, output_indices) = join.clone().decompose();
        let join_left_len = join_left.schema().len();
        let inner: Vec<(usize, usize)> = columns
            .iter()
            .map(|&(o, c)| (output_indices[o], c))
            .collect();
        let original_len = output_indices.len();
        // The internal columns of the join that are read: by the plan above, or by its condition.
        let mut internal: BTreeSet<usize> = required.iter().map(|&o| output_indices[o]).collect();
        internal.extend(referred_columns(&on.conjunctions));
        if inner.iter().all(|&(i, _)| i < join_left_len)
            && matches!(join_type, JoinType::Inner | JoinType::LeftOuter)
        {
            let left_required = internal
                .iter()
                .copied()
                .filter(|&i| i < join_left_len)
                .collect();
            let (new_left, extras) = attach(&join_left, &inner, &left_required, per_row)?;
            let added = new_left.schema().len() - join_left_len;
            let moved = |i: usize| if i < join_left_len { i } else { i + added };
            let on = Condition {
                conjunctions: on
                    .conjunctions
                    .iter()
                    .map(|e| {
                        map_input_refs(e, |r| {
                            InputRef::new(moved(r.index()), r.return_type()).into()
                        })
                    })
                    .collect(),
            };
            let mut new_output: Vec<usize> = output_indices.iter().map(|&i| moved(i)).collect();
            new_output.extend(extras);
            let new: PlanRef =
                LogicalJoin::with_output_indices(new_left, join_right, join_type, on, new_output)
                    .into();
            return Some(appended(new, original_len));
        }
        if inner.iter().all(|&(i, _)| i >= join_left_len)
            && matches!(join_type, JoinType::Inner | JoinType::RightOuter)
        {
            let inner: Vec<(usize, usize)> =
                inner.iter().map(|&(i, c)| (i - join_left_len, c)).collect();
            let right_required = internal
                .iter()
                .filter(|&&i| i >= join_left_len)
                .map(|&i| i - join_left_len)
                .collect();
            let (new_right, extras) = attach(&join_right, &inner, &right_required, per_row)?;
            let mut new_output = output_indices;
            new_output.extend(extras.into_iter().map(|p| join_left_len + p));
            let new: PlanRef =
                LogicalJoin::with_output_indices(join_left, new_right, join_type, on, new_output)
                    .into();
            return Some(appended(new, original_len));
        }
        return None;
    }
    None
}

struct Ctx<'a> {
    /// The rows of the relation read by the left side, with the columns in `position`.
    rows: PlanRef,
    rows_len: usize,
    /// The position in `rows` of each column of the relation that is read.
    position: &'a HashMap<usize, usize>,
    relation: &'a Relation,
    /// The unique key of the relation, on its columns.
    key: &'a [usize],
    /// The extended form, see [`Opts::extended`].
    extended: bool,
}

/// An output column of the derived rows, as an expression of the columns of the row of the
/// relation it comes from, when it is computed from that row only.
fn trace(plan: &PlanRef, column: usize, relation: &Relation) -> Option<ExprImpl> {
    if let Some(scan) = plan.as_logical_scan() {
        if !relation.is_scan_of(scan) {
            return None;
        }
        let table_column = scan.output_col_idx()[column];
        let data_type = scan.table().columns()[table_column].data_type().clone();
        return Some(InputRef::new(table_column, data_type).into());
    }
    if relation.is_share(plan) {
        return Some(InputRef::new(column, plan.schema()[column].data_type()).into());
    }
    let substitute = |expr: &ExprImpl, input: &PlanRef| -> Option<ExprImpl> {
        if !expr.is_pure() || expr.has_table_function() {
            return None;
        }
        let mut failed = false;
        let traced = map_input_refs(expr, |r| match trace(input, r.index(), relation) {
            Some(e) => e,
            None => {
                failed = true;
                r.into()
            }
        });
        (!failed).then_some(traced)
    };
    if let Some(project) = plan.as_logical_project() {
        return substitute(&project.exprs()[column], &project.input());
    }
    if let Some(filter) = plan.as_logical_filter() {
        return trace(&filter.input(), column, relation);
    }
    if let Some(share) = plan.as_logical_share() {
        return trace(&share.input(), column, relation);
    }
    if let Some(agg) = plan.as_logical_agg() {
        // A column of the group key is the column of the input; an aggregate call reads rows.
        if !agg.grouping_sets().is_empty() {
            return None;
        }
        let input_column = agg.group_key().indices().nth(column)?;
        return trace(&agg.input(), input_column, relation);
    }
    if let Some(project_set) = plan.as_logical_project_set() {
        if column == 0 {
            return None;
        }
        return substitute(&project_set.select_list()[column - 1], &project_set.input());
    }
    if let Some(join) = plan.as_logical_join() {
        let index = join.output_indices()[column];
        if index >= join.left().schema().len() {
            return None;
        }
        return trace(&join.left(), index, relation);
    }
    None
}

/// The rows derived from each row of the relation, evaluated on the rows of `ctx`, with the
/// layout [columns of the relation, flag, columns of `plan`]. Every row of the relation gives at
/// least one row; the flag tells the rows that `plan` gives.
///
/// In the extended form every expression must be pure (see [`Opts::extended`]), and an
/// aggregation is accepted when its groups never mix rows derived from different rows of the
/// relation.
fn derive(plan: &PlanRef, ctx: &Ctx<'_>) -> Option<PlanRef> {
    let n = ctx.rows_len;
    let offset = n + 1;
    let shift = |expr: &ExprImpl| {
        map_input_refs(expr, |r| {
            InputRef::new(r.index() + offset, r.return_type()).into()
        })
    };
    let carried = |plan: &PlanRef| -> Vec<ExprImpl> {
        (0..n)
            .map(|i| InputRef::new(i, plan.schema()[i].data_type()).into())
            .collect()
    };
    let flag_of = |_plan: &PlanRef| -> ExprImpl { InputRef::new(n, DataType::Boolean).into() };
    let own = |plan: &PlanRef, len: usize| -> Vec<ExprImpl> {
        (0..len)
            .map(|k| InputRef::new(offset + k, plan.schema()[offset + k].data_type()).into())
            .collect()
    };

    let impure = |exprs: &[ExprImpl]| ctx.extended && exprs.iter().any(|e| e.is_impure());

    if let Some(scan) = plan.as_logical_scan() {
        if !ctx.relation.is_scan_of(scan) || impure(&scan.predicate().conjunctions) {
            return None;
        }
        let to_rows = |expr: &ExprImpl| {
            map_input_refs(expr, |r| {
                InputRef::new(ctx.position[&r.index()], r.return_type()).into()
            })
        };
        let mut exprs = carried(&ctx.rows);
        exprs.push(and_all(
            scan.predicate().conjunctions.iter().map(to_rows).collect(),
        ));
        for &column in scan.output_col_idx() {
            let data_type = scan.table().columns()[column].data_type().clone();
            exprs.push(InputRef::new(ctx.position[&column], data_type).into());
        }
        return Some(LogicalProject::new(ctx.rows.clone(), exprs).into());
    }
    if ctx.relation.is_share(plan) {
        // The rows of the shared relation are the rows themselves.
        let mut exprs = carried(&ctx.rows);
        exprs.push(ExprImpl::literal_bool(true));
        for column in 0..plan.schema().len() {
            let at = ctx.position[&column];
            exprs.push(InputRef::new(at, ctx.rows.schema()[at].data_type()).into());
        }
        return Some(LogicalProject::new(ctx.rows.clone(), exprs).into());
    }
    if let Some(share) = plan.as_logical_share() {
        return derive(&share.input(), ctx);
    }
    if let Some(agg) = plan.as_logical_agg() {
        return derive_agg(agg, ctx);
    }
    if let Some(project) = plan.as_logical_project() {
        if impure(project.exprs()) {
            return None;
        }
        let input = derive(&project.input(), ctx)?;
        let mut exprs = carried(&input);
        exprs.push(flag_of(&input));
        exprs.extend(project.exprs().iter().map(shift));
        return Some(LogicalProject::new(input, exprs).into());
    }
    if let Some(filter) = plan.as_logical_filter() {
        if impure(&filter.predicate().conjunctions) {
            return None;
        }
        let input = derive(&filter.input(), ctx)?;
        let len = filter.input().schema().len();
        let mut exprs = carried(&input);
        let mut flag = vec![flag_of(&input)];
        flag.extend(filter.predicate().conjunctions.iter().map(shift));
        exprs.push(and_all(flag));
        exprs.extend(own(&input, len));
        return Some(LogicalProject::new(input, exprs).into());
    }
    if let Some(project_set) = plan.as_logical_project_set() {
        let input = derive(&project_set.input(), ctx)?;
        let items = project_set.select_list();
        // [rows columns, flag, items, twins, one row]
        let mut select_list: Vec<ExprImpl> = (0..offset)
            .map(|i| InputRef::new(i, input.schema()[i].data_type()).into())
            .collect();
        let mut parts = vec![];
        let mut twins = vec![];
        for (i, item) in items.iter().enumerate() {
            let item = shift(item);
            match &item {
                ExprImpl::TableFunction(function) => {
                    if !supported(function) {
                        return None;
                    }
                    match padding_test(function) {
                        PaddingTest::NeverNull => {
                            parts.push(is_not_null(1 + offset + i, function.return_type.clone()))
                        }
                        PaddingTest::Twin(twin) => twins.push(twin),
                        PaddingTest::Unknown => return None,
                    }
                }
                other => {
                    if other.has_table_function() || other.has_subquery() || !other.is_pure() {
                        return None;
                    }
                }
            }
            select_list.push(item);
        }
        for twin in twins {
            parts.push(is_not_null(1 + select_list.len(), twin.return_type()));
            select_list.push(twin);
        }
        let one_row = TableFunction::new(
            TableFunctionType::GenerateSeries,
            vec![ExprImpl::literal_int(1), ExprImpl::literal_int(1)],
        )
        .ok()?;
        select_list.push(one_row.into());
        let new: PlanRef = LogicalProjectSet::new(input.clone(), select_list).into();
        let mut exprs: Vec<ExprImpl> = (0..n)
            .map(|i| InputRef::new(1 + i, input.schema()[i].data_type()).into())
            .collect();
        let any_row = parts.into_iter().reduce(|a, b| {
            FunctionCall::new_unchecked(ExprType::Or, vec![a, b], DataType::Boolean).into()
        })?;
        exprs.push(and_all(vec![
            InputRef::new(1 + n, DataType::Boolean).into(),
            any_row,
        ]));
        exprs.push(InputRef::new(0, DataType::Int64).into());
        exprs.extend(items.iter().enumerate().map(|(i, item)| -> ExprImpl {
            InputRef::new(1 + offset + i, item.return_type()).into()
        }));
        return Some(LogicalProject::new(new, exprs).into());
    }
    if let Some(join) = plan.as_logical_join() {
        let (join_left, join_right, on, join_type, output_indices) = join.clone().decompose();
        if impure(&on.conjunctions) {
            return None;
        }
        let old_left_len = join_left.schema().len();
        let input = derive(&join_left, ctx)?;
        let conjunctions: Vec<ExprImpl> = on.conjunctions.iter().map(shift).collect();
        let mut flag = vec![flag_of(&input)];
        match join_type {
            JoinType::LeftOuter => {}
            JoinType::Inner => {
                // Matched when a column of the right side that the condition compares for
                // equality is not NULL.
                let matched = on.conjunctions.iter().find_map(|conjunct| {
                    let ExprImpl::FunctionCall(call) = conjunct else {
                        return None;
                    };
                    if call.func_type() != ExprType::Equal {
                        return None;
                    }
                    call.inputs().iter().find_map(|side| match side {
                        ExprImpl::InputRef(r) if r.index() >= old_left_len => {
                            Some(is_not_null(r.index() + offset, r.return_type()))
                        }
                        _ => None,
                    })
                })?;
                flag.push(matched);
            }
            _ => return None,
        }
        let new: PlanRef = LogicalJoin::new(
            input,
            join_right,
            JoinType::LeftOuter,
            Condition { conjunctions },
        )
        .into();
        let mut exprs = carried(&new);
        exprs.push(and_all(flag));
        for &index in &output_indices {
            exprs.push(
                InputRef::new(index + offset, new.schema()[index + offset].data_type()).into(),
            );
        }
        return Some(LogicalProject::new(new, exprs).into());
    }
    None
}

/// An aggregation of the derived rows (extended form): the first of two stacked aggregations,
/// grouped by the key of the relation and other columns. Its groups must hold the rows derived from
/// one row of the relation only: its group key holds every column of the key of the relation, as
/// it is. It is then grouped by the key of the rows, the flag and its own group key: a group whose
/// flag is true holds exactly the rows of one group of the original aggregation (the rows that the
/// derived plan gives for that row of the relation), so every aggregate call is computed as it is;
/// the rows that the derived plan does not give fall into groups whose flag is not true. Every row
/// of the relation still has at least one group.
fn derive_agg(agg: &LogicalAgg, ctx: &Ctx<'_>) -> Option<PlanRef> {
    if !ctx.extended || !agg.grouping_sets().is_empty() {
        return None;
    }
    let agg_input = agg.input();
    for &column in ctx.key {
        let in_group_key = agg.group_key().indices().any(|g| {
            trace(&agg_input, g, ctx.relation).and_then(|e| e.as_input_ref().map(|r| r.index()))
                == Some(column)
        });
        if !in_group_key {
            return None;
        }
    }
    if agg
        .agg_calls()
        .iter()
        .any(|call| call.filter.conjunctions.iter().any(|e| e.is_impure()))
    {
        return None;
    }
    let input = derive(&agg_input, ctx)?;
    let n = ctx.rows_len;
    let offset = n + 1;
    let mut group: Vec<usize> = ctx.key.iter().map(|c| ctx.position[c]).collect();
    group.push(n);
    group.extend(agg.group_key().indices().map(|g| g + offset));
    group.sort_unstable();
    group.dedup();
    let group_len = group.len();
    let mut calls: Vec<PlanAggCall> = agg
        .agg_calls()
        .iter()
        .map(|call| {
            let mut call = call.clone();
            for input in &mut call.inputs {
                input.shift_with_offset(offset as isize);
            }
            for order in &mut call.order_by {
                order.column_index += offset;
            }
            let conjunctions = call
                .filter
                .conjunctions
                .iter()
                .map(|e| {
                    map_input_refs(e, |r| {
                        InputRef::new(r.index() + offset, r.return_type()).into()
                    })
                })
                .collect();
            call.filter = Condition { conjunctions };
            call
        })
        .collect();
    let own_calls_len = calls.len();
    // The output position of each column of the input that is in the group key.
    let at_group = |p: usize| group.iter().position(|&g| g == p);
    // The columns of the rows: in the group key, or carried (the same in every row of a group).
    let mut exprs: Vec<ExprImpl> = vec![];
    for p in 0..n {
        let data_type = input.schema()[p].data_type();
        let at = match at_group(p) {
            Some(at) => at,
            None => {
                calls.push(PlanAggCall {
                    agg_type: PbAggKind::InternalLastSeenValue.into(),
                    return_type: data_type.clone(),
                    inputs: vec![InputRef::new(p, data_type.clone())],
                    distinct: false,
                    order_by: vec![],
                    filter: Condition::true_cond(),
                    direct_args: vec![],
                });
                group_len + calls.len() - 1
            }
        };
        exprs.push(InputRef::new(at, data_type).into());
    }
    exprs.push(InputRef::new(at_group(n)?, DataType::Boolean).into());
    // The output of the original aggregation: its group key, then its calls.
    for g in agg.group_key().indices() {
        let at = at_group(g + offset)?;
        exprs.push(InputRef::new(at, input.schema()[g + offset].data_type()).into());
    }
    for (j, call) in calls.iter().take(own_calls_len).enumerate() {
        exprs.push(InputRef::new(group_len + j, call.return_type.clone()).into());
    }
    let new: PlanRef = Agg::new(calls, IndexSet::from(group), input).into();
    Some(LogicalProject::new(new, exprs).into())
}

/// The most bytes per row that the carried columns may take, as estimated by
/// [`estimated_width`], to be kept once per derived row (see [`carries_through_state`]).
///
/// Measured on synthetic data (state benchmark of the proto workflow, 50k rows, one element
/// table joined): carrying a 32-byte string gives 7% less state than the join back with one array
/// element per row and the same state with three; carrying a 900-byte `jsonb` gives 68% more state
/// with one element and 151% more with three.
const CARRIED_WIDTH_LIMIT: usize = 32;

/// An estimate of the bytes of a value of the type: `None` for a type without a bound (`jsonb`,
/// `bytea`, arrays, structs, maps...). A `varchar` counts as 32 bytes.
pub(super) fn estimated_width(data_type: &DataType) -> Option<usize> {
    Some(match data_type {
        DataType::Boolean => 1,
        DataType::Int16 => 2,
        DataType::Int32 | DataType::Float32 | DataType::Date => 4,
        DataType::Int64
        | DataType::Float64
        | DataType::Time
        | DataType::Timestamp
        | DataType::Timestamptz
        | DataType::Serial => 8,
        DataType::Decimal | DataType::Interval => 16,
        DataType::Int256 => 32,
        DataType::Varchar => 32,
        _ => return None,
    })
}

/// Whether the carried columns are narrow: no type without a bound, and at most
/// [`CARRIED_WIDTH_LIMIT`] bytes in all.
fn carried_columns_are_narrow(types: &[DataType]) -> bool {
    let mut total = 0;
    for data_type in types {
        match estimated_width(data_type) {
            Some(width) => total += width,
            None => return false,
        }
    }
    total <= CARRIED_WIDTH_LIMIT
}

/// Whether the derived rows go through a stateful operator that keeps several derived rows per
/// row of the relation, each with the carried columns: a join (its left state) or a first
/// aggregation (a group per finer key) above an operator that multiplies the rows (a `ProjectSet`,
/// or a join whose other side is not unique on the columns it compares). A `ProjectSet`, a filter
/// and a projection keep no state; the last aggregation keeps one row per row of the relation.
fn carries_through_state(derived: &PlanRef, relation: &Relation) -> bool {
    /// (the rows are multiplied, a stateful operator keeps multiplied rows)
    fn walk(plan: &PlanRef, relation: &Relation) -> (bool, bool) {
        if relation.is_share(plan) || plan.as_logical_scan().is_some() {
            return (false, false);
        }
        if let Some(project_set) = plan.as_logical_project_set() {
            let (_, costly) = walk(&project_set.input(), relation);
            return (true, costly);
        }
        if let Some(join) = plan.as_logical_join() {
            let (multiplied, costly) = walk(&join.left(), relation);
            let (_, right_unique) = is_unique_on_compared_columns(join);
            return (multiplied || !right_unique, costly || multiplied);
        }
        if let Some(agg) = plan.as_logical_agg() {
            let (multiplied, costly) = walk(&agg.input(), relation);
            return (multiplied, costly || multiplied);
        }
        let inputs = plan.inputs();
        match &inputs[..] {
            [input] => walk(input, relation),
            // Not a form of the derived rows: assume the worst.
            _ => (true, true),
        }
    }
    walk(derived, relation).1
}

fn and_all(exprs: Vec<ExprImpl>) -> ExprImpl {
    exprs
        .into_iter()
        .reduce(|a, b| {
            FunctionCall::new_unchecked(ExprType::And, vec![a, b], DataType::Boolean).into()
        })
        .unwrap_or_else(|| ExprImpl::literal_bool(true))
}

fn is_not_null(index: usize, data_type: DataType) -> ExprImpl {
    FunctionCall::new_unchecked(
        ExprType::IsNotNull,
        vec![InputRef::new(index, data_type).into()],
        DataType::Boolean,
    )
    .into()
}

fn greater_than_zero(count: InputRef) -> ExprImpl {
    FunctionCall::new_unchecked(
        ExprType::GreaterThan,
        vec![count.into(), ExprImpl::literal_bigint(0)],
        DataType::Boolean,
    )
    .into()
}

fn case_when(condition: ExprImpl, value: ExprImpl, return_type: DataType) -> ExprImpl {
    FunctionCall::new_unchecked(ExprType::Case, vec![condition, value], return_type).into()
}

fn count_call(inputs: Vec<InputRef>, filter: Condition) -> PlanAggCall {
    PlanAggCall {
        agg_type: PbAggKind::Count.into(),
        return_type: DataType::Int64,
        inputs,
        distinct: false,
        order_by: vec![],
        filter,
        direct_args: vec![],
    }
}
