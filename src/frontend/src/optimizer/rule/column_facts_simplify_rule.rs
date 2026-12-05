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

use std::collections::{BTreeMap, BTreeSet, HashMap};

use risingwave_common::catalog::ColumnDesc;
use risingwave_common::types::{DataType, Datum, DefaultOrd, ScalarImpl};
use risingwave_common::util::value_encoding::DatumFromProtoExt;
use risingwave_expr::aggregate::{AggType, PbAggKind};
use risingwave_pb::plan_common::JoinType;
use risingwave_pb::plan_common::column_desc::GeneratedOrDefaultColumn;

use super::contradictory_null_filter_rule::null_rejected_columns;
use super::never_true_predicate_rule::{
    column_comparison, constant_value, fold_join_without_match, is_never_true, is_simple_type,
    simple_column,
};
use super::prelude::{PlanRef, *};
use crate::expr::{
    Expr, ExprImpl, ExprRewriter, ExprType, FunctionCall, InputRef, Literal, default_rewrite_expr,
    fold_boolean_constant, try_get_bool_constant,
};
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{
    LogicalFilter, LogicalJoin, LogicalProject, LogicalScan, PlanNodeId, PlanTreeNodeBinary,
    PlanTreeNodeUnary,
};
use crate::optimizer::property::mv_functional_dependencies_enabled;
use crate::utils::Condition;

/// What is known about the columns of a plan node, for every row it will ever produce.
#[derive(Debug, Default, Clone)]
pub(super) struct ColumnFacts {
    /// The columns that hold the same non-`NULL` constant in every row. Only for the simple
    /// types of [`is_simple_type`], for which two equal values are indistinguishable.
    constants: BTreeMap<usize, Literal>,
    /// The columns that are never `NULL`, besides the constant ones.
    non_null: BTreeSet<usize>,
    /// The fields of struct columns that hold the same non-`NULL` constant in every row, by
    /// column and field position; the struct itself is then never `NULL`. This is how a constant
    /// survives when several values are packed into one `ROW(...)`, as the planner does for the
    /// `first_value` / `last_value` calls of an aggregation that share their ordering.
    field_constants: BTreeMap<(usize, usize), Literal>,
}

impl ColumnFacts {
    fn constant(&self, index: usize) -> Option<&Literal> {
        self.constants.get(&index)
    }

    /// The columns that hold the same non-`NULL` constant in every row.
    pub(super) fn constant_columns(&self) -> BTreeSet<usize> {
        self.constants.keys().copied().collect()
    }

    pub(super) fn is_non_null(&self, index: usize) -> bool {
        self.non_null.contains(&index) || self.constants.contains_key(&index)
    }

    /// The constant fields of a struct column, by field position.
    fn fields_of(&self, index: usize) -> impl Iterator<Item = (usize, &Literal)> {
        self.field_constants
            .range((index, 0)..=(index, usize::MAX))
            .map(|((_, field), literal)| (*field, literal))
    }

    /// Records the facts of a column of another set as those of the column `output` here.
    fn copy_column(&mut self, output: usize, other: &ColumnFacts, input: usize) {
        if let Some(literal) = other.constant(input) {
            self.constants.insert(output, literal.clone());
        } else if other.is_non_null(input) {
            self.non_null.insert(output);
        }
        for (field, literal) in other.fields_of(input) {
            self.field_constants
                .insert((output, field), literal.clone());
        }
    }

    /// Adds the facts of another set about the same columns.
    pub(super) fn merge(&mut self, other: ColumnFacts) {
        for (index, literal) in other.constants {
            self.constants.entry(index).or_insert(literal);
        }
        self.non_null.extend(other.non_null);
        for (key, literal) in other.field_constants {
            self.field_constants.entry(key).or_insert(literal);
        }
    }

    /// The same facts, with every column index moved by `offset`.
    pub(super) fn shift(self, offset: usize) -> Self {
        Self {
            constants: self
                .constants
                .into_iter()
                .map(|(index, literal)| (index + offset, literal))
                .collect(),
            non_null: self
                .non_null
                .into_iter()
                .map(|index| index + offset)
                .collect(),
            field_constants: self
                .field_constants
                .into_iter()
                .map(|((index, field), literal)| ((index + offset, field), literal))
                .collect(),
        }
    }

    /// The facts about the output columns of an operator whose output column `o` is its
    /// input column `mapping[o]`.
    fn select(&self, mapping: impl IntoIterator<Item = usize>) -> Self {
        let mut facts = Self::default();
        for (output, input) in mapping.into_iter().enumerate() {
            facts.copy_column(output, self, input);
        }
        facts
    }

    /// The facts that hold for all the rows of a union: those that hold for every input.
    fn intersect(self, other: &ColumnFacts) -> Self {
        let mut facts = Self::default();
        for (index, literal) in self.constants {
            if other.constant(index) == Some(&literal) {
                facts.constants.insert(index, literal);
            } else if other.is_non_null(index) {
                facts.non_null.insert(index);
            }
        }
        for index in self.non_null {
            if other.is_non_null(index) {
                facts.non_null.insert(index);
            }
        }
        for (key, literal) in self.field_constants {
            if other.field_constants.get(&key) == Some(&literal) {
                facts.field_constants.insert(key, literal);
            }
        }
        facts
    }
}

/// The facts that hold for every row that satisfies all the given conjuncts (each is `TRUE`):
///
/// - `#i = c` with a column of a simple type and a non-`NULL` constant of the same type: the
///   column is the constant;
/// - a boolean column `#i` alone, or `NOT #i`: the column is `TRUE`, or `FALSE`;
/// - a conjunct that rejects `NULL` for `#i` (see [`null_rejected_columns`]): the column is not
///   `NULL`.
pub(super) fn predicate_facts<'a>(
    conjuncts: impl IntoIterator<Item = &'a ExprImpl>,
) -> ColumnFacts {
    let mut facts = ColumnFacts::default();
    for expr in conjuncts {
        facts.non_null.extend(null_rejected_columns(expr));
        if let Some((index, ExprType::Equal, value)) = column_comparison(expr)
            && let Some((_, data_type)) = expr
                .as_function_call()
                .and_then(|call| call.inputs().iter().find_map(simple_column))
        {
            facts
                .constants
                .entry(index)
                .or_insert_with(|| Literal::new(Some(value), data_type));
        } else if let Some((index, DataType::Boolean)) = simple_column(expr) {
            facts
                .constants
                .entry(index)
                .or_insert_with(|| Literal::new(Some(ScalarImpl::Bool(true)), DataType::Boolean));
        } else if let Some(call) = expr.as_function_call()
            && call.func_type() == ExprType::Not
            && let [input] = call.inputs()
            && let Some((index, DataType::Boolean)) = simple_column(input)
        {
            facts
                .constants
                .entry(index)
                .or_insert_with(|| Literal::new(Some(ScalarImpl::Bool(false)), DataType::Boolean));
        }
    }
    facts
}

/// What is known about the value of an expression over rows with the given facts: its constant
/// value if any, and whether it is never `NULL`.
///
/// An expression is only reported as never `NULL` when it can not fail either, because a failed
/// expression evaluates to `NULL` in a streaming job: a column, a constant, an `IS ...` test, or
/// a `COALESCE` with such an argument.
pub(super) fn expr_facts(expr: &ExprImpl, input: &ColumnFacts) -> (Option<Literal>, bool) {
    if let Some(input_ref) = expr.as_input_ref() {
        let index = input_ref.index();
        return (input.constant(index).cloned(), input.is_non_null(index));
    }
    match constant_value(expr) {
        Some(Some(value)) => {
            let data_type = expr.return_type();
            let literal = is_simple_type(&data_type).then(|| Literal::new(Some(value), data_type));
            return (literal, true);
        }
        Some(None) => return (None, false),
        None => {}
    }
    let Some(call) = expr.as_function_call() else {
        return (None, false);
    };
    let non_null = match call.func_type() {
        ExprType::IsNull
        | ExprType::IsNotNull
        | ExprType::IsTrue
        | ExprType::IsNotTrue
        | ExprType::IsFalse
        | ExprType::IsNotFalse
        | ExprType::IsDistinctFrom
        | ExprType::IsNotDistinctFrom => true,
        ExprType::Coalesce => call
            .inputs()
            .iter()
            .any(|input_expr| expr_facts(input_expr, input).1),
        _ => false,
    };
    (None, non_null)
}

/// The output columns of `plan` that hold the same non-`NULL` constant in every row (see
/// [`column_facts`]).
pub(crate) fn constant_output_columns(plan: &PlanRef) -> BTreeSet<usize> {
    column_facts(plan).constant_columns()
}

/// Whether `expr`, evaluated on the rows of `plan`, is never `NULL` (see [`column_facts`] and
/// [`expr_facts`]).
pub(crate) fn is_never_null(plan: &PlanRef, expr: &ExprImpl) -> bool {
    expr_facts(expr, &column_facts(plan)).1
}

/// Returns whether the result of an aggregate function is never `NULL`.
fn agg_is_non_null(agg_type: &AggType) -> bool {
    matches!(
        agg_type,
        AggType::Builtin(PbAggKind::Count | PbAggKind::Sum0 | PbAggKind::ApproxCountDistinct)
    )
}

/// Returns whether the result of an aggregate function over a group is always the argument of
/// one of the rows of the group, when no argument is `NULL`.
fn agg_returns_an_input(agg_type: &AggType) -> bool {
    matches!(
        agg_type,
        AggType::Builtin(
            PbAggKind::Min
                | PbAggKind::Max
                | PbAggKind::FirstValue
                | PbAggKind::LastValue
                | PbAggKind::InternalLastSeenValue
        )
    )
}

/// Returns whether a column of a table declared `NOT NULL` never holds a `NULL`.
///
/// A table drops the rows that violate its `NOT NULL` constraints, whatever writes them (DML, its
/// connector, a sink into the table), so every stored row satisfies them. A column with a
/// `DEFAULT` needs more care: the rows written before the column was added read the default
/// value evaluated when it was added, which must not be `NULL` either.
fn is_not_null_column(column: &ColumnDesc) -> bool {
    if column.nullable {
        return false;
    }
    match &column.generated_or_default_column {
        None => true,
        Some(GeneratedOrDefaultColumn::DefaultColumn(default_column)) => {
            default_column.snapshot_value.as_ref().is_some_and(|value| {
                matches!(Datum::from_protobuf(value, &column.data_type), Ok(Some(_)))
            })
        }
        Some(GeneratedOrDefaultColumn::GeneratedColumn(_)) => false,
    }
}

/// The facts about the columns of a scanned table that come from its constraints, indexed by the
/// columns of the table.
pub(super) fn table_constraint_facts(scan: &LogicalScan) -> ColumnFacts {
    let mut facts = ColumnFacts::default();
    let table = scan.table();
    // Fork: the columns of a materialized view proven never `NULL` when it was created.
    if !table.proven_non_null_columns.is_empty() && mv_functional_dependencies_enabled(&scan.ctx())
    {
        for (index, column) in table.columns().iter().enumerate() {
            if table.proven_non_null_columns.contains(&column.column_id()) {
                facts.non_null.insert(index);
            }
        }
    }
    if table.is_user_table() && !table.has_generated_column() {
        for (index, column) in table.columns().iter().enumerate() {
            if is_not_null_column(&column.column_desc) {
                facts.non_null.insert(index);
            }
        }
    }
    facts
}

/// Fork: the output columns of a logical plan that are proven never `NULL`, for the catalog of a
/// materialized view (`streaming_mv_functional_dependencies`).
pub(crate) fn proven_non_null_columns(plan: &PlanRef) -> Vec<usize> {
    let facts = column_facts(plan);
    (0..plan.schema().len())
        .filter(|&column| facts.is_non_null(column))
        .collect()
}

/// The columns of a scanned table that its predicate fixes to a constant, indexed by the columns
/// of the table, whether the scan outputs them or not.
pub(super) fn scan_predicate_constant_columns(scan: &LogicalScan) -> BTreeSet<usize> {
    predicate_facts(&scan.predicate().conjunctions).constant_columns()
}

/// Derives the [`ColumnFacts`] of a plan node from those of its inputs. A node that is not
/// listed here has no known facts, which is always safe.
///
/// - `Values`: a column with the same constant in every row.
/// - `Scan`, `Filter`: the facts of the predicate (see [`predicate_facts`]), added to those of
///   the input for a filter. For the scan of a table, the columns declared `NOT NULL` are never
///   `NULL` (see [`is_not_null_column`]); not for a table with a generated column, whose
///   constraints are checked on the columns that accept DML only.
/// - `Project`: see [`expr_facts`]. `ROW(...)` is never `NULL` and keeps the constants among its
///   fields.
/// - `ProjectSet`: its scalar items as in a `Project` (their value is repeated on every row that
///   the set-returning items produce from an input row), and its `projected_row_id`, never
///   `NULL`; nothing about the set-returning items.
/// - `Join`: the facts of a side hold for its columns in the output, unless the join pads the
///   side with `NULL` (the right side of a left outer join, the left side of a right outer join,
///   both sides of a full outer join). The facts of the condition of an inner join hold too.
/// - `Union`: the facts that hold for every input.
/// - `Agg` without grouping sets: the facts of the group key columns, and the counting
///   aggregates are never `NULL`. With a group key, an aggregate that returns one of its inputs
///   (`min`, `max`, `first_value`, `last_value`, `internal_last_seen_value`) has the facts of
///   its argument: a constant argument gives a constant column. Not without group key: such an
///   aggregation returns one row on an empty input too, where these aggregates are `NULL`.
/// - `Share`, `Dedup`, `TopN`, `Limit`: the facts of the input, whose rows they only select.
pub(super) fn column_facts(plan: &PlanRef) -> ColumnFacts {
    column_facts_inner(plan, &mut HashMap::new())
}

fn column_facts_inner(plan: &PlanRef, memo: &mut HashMap<PlanNodeId, ColumnFacts>) -> ColumnFacts {
    if let Some(facts) = memo.get(&plan.id()) {
        return facts.clone();
    }
    let facts = derive_column_facts(plan, memo);
    memo.insert(plan.id(), facts.clone());
    facts
}

fn derive_column_facts(plan: &PlanRef, memo: &mut HashMap<PlanNodeId, ColumnFacts>) -> ColumnFacts {
    if let Some(values) = plan.as_logical_values() {
        let mut facts = ColumnFacts::default();
        let Some((first, rest)) = values.rows().split_first() else {
            return facts;
        };
        for (index, expr) in first.iter().enumerate() {
            let (literal, non_null) = expr_facts(expr, &ColumnFacts::default());
            let others: Vec<_> = rest
                .iter()
                .map(|row| expr_facts(&row[index], &ColumnFacts::default()))
                .collect();
            if let Some(literal) = literal
                && others
                    .iter()
                    .all(|(other, _)| other.as_ref() == Some(&literal))
            {
                facts.constants.insert(index, literal);
            } else if non_null && others.iter().all(|(_, non_null)| *non_null) {
                facts.non_null.insert(index);
            }
        }
        return facts;
    }
    if let Some(scan) = plan.as_logical_scan() {
        // The predicate refers to the columns of the table.
        let mut facts = table_constraint_facts(scan);
        facts.merge(predicate_facts(&scan.predicate().conjunctions));
        return facts.select(scan.output_col_idx().iter().copied());
    }
    if let Some(filter) = plan.as_logical_filter() {
        let mut facts = column_facts_inner(&filter.input(), memo);
        facts.merge(predicate_facts(&filter.predicate().conjunctions));
        return facts;
    }
    if let Some(project) = plan.as_logical_project() {
        let input = column_facts_inner(&project.input(), memo);
        let mut facts = ColumnFacts::default();
        for (index, expr) in project.exprs().iter().enumerate() {
            if let Some(input_ref) = expr.as_input_ref() {
                facts.copy_column(index, &input, input_ref.index());
                continue;
            }
            match expr_facts(expr, &input) {
                (Some(literal), _) => {
                    facts.constants.insert(index, literal);
                }
                (None, true) => {
                    facts.non_null.insert(index);
                }
                (None, false) => {}
            }
            // `ROW(...)` is never `NULL`, and each of its fields is the value of an argument.
            if let Some(call) = expr.as_function_call()
                && call.func_type() == ExprType::Row
            {
                facts.non_null.insert(index);
                for (field, argument) in call.inputs().iter().enumerate() {
                    if let (Some(literal), _) = expr_facts(argument, &input) {
                        facts.field_constants.insert((index, field), literal);
                    }
                }
            }
        }
        return facts;
    }
    if let Some(project_set) = plan.as_logical_project_set() {
        // The first output column is the `projected_row_id`, never `NULL`. Each output row of an
        // input row holds the value of a scalar item (a column, a constant, an expression) on
        // that input row, on every output row of it; a set-returning item is padded with `NULL`
        // when it has fewer rows than another one, so it has no known facts.
        let input = column_facts_inner(&project_set.input(), memo);
        let mut facts = ColumnFacts::default();
        facts.non_null.insert(0);
        for (position, expr) in project_set.select_list().iter().enumerate() {
            let index = position + 1;
            if matches!(expr, ExprImpl::TableFunction(_)) {
                continue;
            }
            if let Some(input_ref) = expr.as_input_ref() {
                facts.copy_column(index, &input, input_ref.index());
                continue;
            }
            match expr_facts(expr, &input) {
                (Some(literal), _) => {
                    facts.constants.insert(index, literal);
                }
                (None, true) => {
                    facts.non_null.insert(index);
                }
                (None, false) => {}
            }
        }
        return facts;
    }
    if let Some(join) = plan.as_logical_join() {
        let left_len = join.left().schema().len();
        let left = column_facts_inner(&join.left(), memo);
        let right = column_facts_inner(&join.right(), memo);
        // The facts about the internal columns of the join.
        let internal = match join.join_type() {
            JoinType::Inner => {
                let mut facts = left;
                facts.merge(right.shift(left_len));
                facts.merge(predicate_facts(&join.on().conjunctions));
                facts
            }
            JoinType::LeftOuter => left,
            JoinType::RightOuter => right.shift(left_len),
            // The internal columns of a semi or anti join are those of the side it keeps.
            JoinType::LeftSemi | JoinType::LeftAnti => left,
            JoinType::RightSemi | JoinType::RightAnti => right,
            _ => ColumnFacts::default(),
        };
        return internal.select(join.output_indices().iter().copied());
    }
    if plan.as_logical_union().is_some() {
        let mut inputs = plan.inputs().into_iter();
        let Some(first) = inputs.next() else {
            return ColumnFacts::default();
        };
        let mut facts = column_facts_inner(&first, memo);
        for input in inputs {
            facts = facts.intersect(&column_facts_inner(&input, memo));
        }
        return facts;
    }
    if let Some(agg) = plan.as_logical_agg() {
        if !agg.grouping_sets().is_empty() {
            return ColumnFacts::default();
        }
        // The output columns are the group key columns, then the aggregate calls.
        let input = column_facts_inner(&agg.input(), memo);
        let mut facts = input.select(agg.group_key().indices());
        let group_key_len = agg.group_key().len();
        for (index, call) in agg.agg_calls().iter().enumerate() {
            if agg_is_non_null(&call.agg_type) {
                facts.non_null.insert(group_key_len + index);
            }
            // A group holds at least one row, and the aggregate returns the value of one of
            // them: what holds for the argument in every row holds for the result.
            if group_key_len > 0
                && agg_returns_an_input(&call.agg_type)
                && call.filter.always_true()
                && let [argument] = &call.inputs[..]
            {
                facts.copy_column(group_key_len + index, &input, argument.index());
            }
        }
        return facts;
    }
    if plan.as_logical_share().is_some()
        || plan.as_logical_dedup().is_some()
        || plan.as_logical_top_n().is_some()
        || plan.as_logical_limit().is_some()
    {
        let inputs = plan.inputs();
        if let [input] = &inputs[..] {
            return column_facts_inner(input, memo);
        }
    }
    ColumnFacts::default()
}

/// Replaces the columns that are known to be constant with their value, and `IS [NOT] NULL` on an
/// expression that is known to be never `NULL` (see [`expr_facts`]) with its result.
struct FactsRewriter<'a> {
    facts: &'a ColumnFacts,
}

impl ExprRewriter for FactsRewriter<'_> {
    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        match self.facts.constant(input_ref.index()) {
            Some(literal) => literal.clone().into(),
            None => input_ref.into(),
        }
    }

    fn rewrite_function_call(&mut self, func_call: FunctionCall) -> ExprImpl {
        let func_type = func_call.func_type();
        if matches!(func_type, ExprType::IsNull | ExprType::IsNotNull)
            && let [input] = func_call.inputs()
            && expr_facts(input, self.facts).1
        {
            return ExprImpl::literal_bool(func_type == ExprType::IsNotNull);
        }
        // A field of a struct column that is known to be constant.
        if func_type == ExprType::Field
            && let [input, field] = func_call.inputs()
            && let Some(input_ref) = input.as_input_ref()
            && let Some(Some(ScalarImpl::Int32(field))) = constant_value(field)
            && let Ok(field) = usize::try_from(field)
            && let Some(literal) = self.facts.field_constants.get(&(input_ref.index(), field))
        {
            return literal.clone().into();
        }
        let (func_type, inputs, return_type) = func_call.decompose();
        let inputs = inputs
            .into_iter()
            .map(|expr| self.rewrite_expr(expr))
            .collect();
        FunctionCall::new_unchecked(func_type, inputs, return_type).into()
    }
}

/// Evaluates the constant sub-expressions, and removes the branches of the `CASE` expressions
/// whose condition is a constant. A constant sub-expression that fails to evaluate is kept.
struct ConstantFolder;

impl ExprRewriter for ConstantFolder {
    fn rewrite_expr(&mut self, expr: ExprImpl) -> ExprImpl {
        if !matches!(expr, ExprImpl::Literal(_))
            && let Some(Ok(value)) = expr.try_fold_const()
        {
            return Literal::new(value, expr.return_type()).into();
        }
        default_rewrite_expr(self, expr)
    }

    fn rewrite_function_call(&mut self, func_call: FunctionCall) -> ExprImpl {
        let (func_type, inputs, return_type) = func_call.decompose();
        let inputs: Vec<_> = inputs
            .into_iter()
            .map(|expr| self.rewrite_expr(expr))
            .collect();
        match func_type {
            ExprType::Case => simplify_case(inputs, return_type),
            ExprType::And | ExprType::Or if inputs.len() == 2 => simplify_and_or(func_type, inputs),
            _ => FunctionCall::new_unchecked(func_type, inputs, return_type).into(),
        }
    }
}

/// Simplifies `a AND b` or `a OR b` when an operand is the constant `TRUE` or `FALSE`:
/// `FALSE AND b` is `FALSE` and `TRUE AND b` is `b`, whatever `b`; likewise for `OR`.
fn simplify_and_or(func_type: ExprType, inputs: Vec<ExprImpl>) -> ExprImpl {
    // The constant that decides the result on its own.
    let absorbing = func_type == ExprType::Or;
    let as_bool = |expr: &ExprImpl| match constant_value(expr) {
        Some(Some(ScalarImpl::Bool(value))) => Some(value),
        _ => None,
    };
    let [first, second]: [ExprImpl; 2] = inputs.try_into().expect("two operands");
    match (as_bool(&first), as_bool(&second)) {
        (Some(value), _) if value == absorbing => ExprImpl::literal_bool(absorbing),
        (_, Some(value)) if value == absorbing => ExprImpl::literal_bool(absorbing),
        (Some(_), _) => second,
        (_, Some(_)) => first,
        _ => FunctionCall::new_unchecked(func_type, vec![first, second], DataType::Boolean).into(),
    }
}

/// Simplifies `CASE WHEN c1 THEN r1 WHEN c2 THEN r2 ... [ELSE e] END`, given as
/// `[c1, r1, c2, r2, ..., e]`:
///
/// - a branch whose condition is the constant `FALSE` or `NULL` is never taken and is removed;
/// - a branch whose condition is the constant `TRUE` is always taken when it is reached: the
///   branches after it are removed and its result becomes the `ELSE` result.
///
/// Without any branch left, the expression is its `ELSE` result, or `NULL`.
fn simplify_case(inputs: Vec<ExprImpl>, return_type: DataType) -> ExprImpl {
    let original = inputs.clone();
    let rebuild = |inputs: Vec<ExprImpl>| -> ExprImpl {
        FunctionCall::new_unchecked(ExprType::Case, inputs, return_type.clone()).into()
    };
    let mut inputs = inputs;
    let mut otherwise = if inputs.len() % 2 == 1 {
        inputs.pop()
    } else {
        None
    };
    let mut branches = Vec::with_capacity(inputs.len());
    let mut iter = inputs.into_iter();
    while let (Some(condition), Some(result)) = (iter.next(), iter.next()) {
        let is_null_literal =
            matches!(&condition, ExprImpl::Literal(literal) if literal.get_data().is_none());
        match try_get_bool_constant(&condition) {
            Some(true) => {
                otherwise = Some(result);
                break;
            }
            Some(false) => {}
            None if is_null_literal => {}
            None => {
                branches.push(condition);
                branches.push(result);
            }
        }
    }
    if branches.is_empty() {
        let result = otherwise.unwrap_or_else(|| ExprImpl::literal_null(return_type.clone()));
        // The results of a `CASE` are cast to its type by the binder: keep the expression as it
        // is if that does not hold.
        return if result.return_type() == return_type {
            result
        } else {
            rebuild(original)
        };
    }
    branches.extend(otherwise);
    rebuild(branches)
}

/// Rewrites an expression with the facts about the columns it refers to, then folds what became
/// constant. Returns the expression unchanged if nothing applies to it.
fn simplify_expr(expr: &ExprImpl, facts: &ColumnFacts) -> ExprImpl {
    let rewritten = FactsRewriter { facts }.rewrite_expr(expr.clone());
    if rewritten == *expr {
        return rewritten;
    }
    let folded = ConstantFolder.rewrite_expr(rewritten);
    if folded.return_type() == DataType::Boolean {
        fold_boolean_constant(folded)
    } else {
        folded
    }
}

/// Whether a conjunct must be left as it is.
fn is_protected_conjunct(expr: &ExprImpl, is_join_condition: bool) -> bool {
    // A temporal filter compares a column with `now()`.
    expr.count_nows() > 0
        // The equalities between a column of each side are the keys of the join.
        || (is_join_condition
            && (expr.as_eq_cond().is_some() || expr.as_is_not_distinct_from_cond().is_some()))
}

/// Simplifies the conjuncts of a predicate evaluated with filter semantics, with the facts about
/// its input columns (`base`) and the facts that the other conjuncts imply. Returns `None` if
/// nothing changes.
///
/// The conjuncts are rewritten one after the other, each with the facts of the *current* form of
/// the others, so that two conjuncts can not be removed on behalf of each other: replacing one
/// conjunct with an expression that is equivalent whenever the others are `TRUE` keeps the
/// conjunction equivalent.
fn simplify_conjuncts(
    conjuncts: &[ExprImpl],
    base: &ColumnFacts,
    is_join_condition: bool,
) -> Option<Vec<ExprImpl>> {
    let mut current = conjuncts.to_vec();
    let mut changed = false;
    let mut position = 0;
    while position < current.len() {
        // A constant conjunct that is `TRUE` filters nothing.
        if constant_value(&current[position]) == Some(Some(ScalarImpl::Bool(true))) {
            current.remove(position);
            changed = true;
            continue;
        }
        if is_protected_conjunct(&current[position], is_join_condition) {
            position += 1;
            continue;
        }
        let mut facts = base.clone();
        facts.merge(predicate_facts(
            current
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != position)
                .map(|(_, expr)| expr),
        ));
        let rewritten = simplify_expr(&current[position], &facts);
        if rewritten == current[position] {
            position += 1;
            continue;
        }
        changed = true;
        if try_get_bool_constant(&rewritten) == Some(true) {
            current.remove(position);
        } else {
            current[position] = rewritten;
            position += 1;
        }
    }
    if let Some(reduced) = drop_redundant_bounds(&current) {
        current = reduced;
        changed = true;
    }
    changed.then_some(current)
}

/// Removes the bounds of a column that a tighter bound of the same column implies, e.g. `x > 3`
/// next to `x > 5`. Returns `None` if nothing changes.
fn drop_redundant_bounds(conjuncts: &[ExprImpl]) -> Option<Vec<ExprImpl>> {
    // Per column and per direction (`true` for a lower bound): the position of the tightest
    // bound so far, its value and whether it is inclusive.
    let mut tightest: BTreeMap<(usize, bool), (usize, ScalarImpl, bool)> = BTreeMap::new();
    let mut redundant = BTreeSet::new();
    for (position, expr) in conjuncts.iter().enumerate() {
        let Some((index, func_type, value)) = column_comparison(expr) else {
            continue;
        };
        let (is_lower, inclusive) = match func_type {
            ExprType::GreaterThan => (true, false),
            ExprType::GreaterThanOrEqual => (true, true),
            ExprType::LessThan => (false, false),
            ExprType::LessThanOrEqual => (false, true),
            _ => continue,
        };
        let Some((current_position, current, current_inclusive)) = tightest.get(&(index, is_lower))
        else {
            tightest.insert((index, is_lower), (position, value, inclusive));
            continue;
        };
        let ordering = if is_lower {
            value.default_cmp(current)
        } else {
            current.default_cmp(&value)
        };
        // The new bound is tighter if it is further inside, or the same but exclusive.
        let is_tighter = ordering.is_gt() || (ordering.is_eq() && !inclusive && *current_inclusive);
        if is_tighter {
            redundant.insert(*current_position);
            tightest.insert((index, is_lower), (position, value, inclusive));
        } else {
            redundant.insert(position);
        }
    }
    if redundant.is_empty() {
        return None;
    }
    Some(
        conjuncts
            .iter()
            .enumerate()
            .filter(|(position, _)| !redundant.contains(position))
            .map(|(_, expr)| expr.clone())
            .collect(),
    )
}

/// Simplifies the expressions of a plan node with what is known about its input columns (see
/// [`column_facts`]). Must be applied bottom-up, before [`NeverTruePredicateRule`] so that a
/// predicate that became constant is recognized.
///
/// - `Filter`, `Scan` and `Join` predicates (see [`simplify_conjuncts`]): a column known to be
///   constant is replaced with its value, `x IS NULL` on a column that is never `NULL` becomes
///   `FALSE`, the conjuncts that became `TRUE` and the redundant bounds are removed. The
///   equalities between the two sides of a join and the temporal filters are left as they are;
///   as-of joins are left untouched.
/// - `Project`: the same replacements inside the expressions. An expression that is just a
///   column is kept, so that the keys and the watermarks of the plan still see a column.
///
/// The rule is only used on demand, by the streaming optimizer and by the batch one
/// (`batch_simplify_column_facts`).
///
/// For a streaming job (`create_for_stream`), a join whose condition never holds is folded only
/// if the part it removes can not carry a watermark (see `fold_join_without_match`).
///
/// [`NeverTruePredicateRule`]: super::NeverTruePredicateRule
pub struct ColumnFactsSimplifyRule {
    for_stream: bool,
}

impl Rule<Logical> for ColumnFactsSimplifyRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        if let Some(filter) = plan.as_logical_filter() {
            let input = filter.input();
            let conjuncts = simplify_conjuncts(
                &filter.predicate().conjunctions,
                &column_facts(&input),
                false,
            )?;
            return Some(LogicalFilter::create(input, to_condition(conjuncts)));
        }
        if let Some(scan) = plan.as_logical_scan() {
            // The predicate refers to the columns of the table, as the facts of its constraints.
            let conjuncts = simplify_conjuncts(
                &scan.predicate().conjunctions,
                &table_constraint_facts(scan),
                false,
            )?;
            let predicate = to_condition(conjuncts);
            // A predicate that is never true is folded into `FALSE`, which would make the
            // condition of the temporal join that reads this scan `AS OF` trivial: in streaming,
            // such a scan keeps its predicate as written (it is never emptied either).
            if self.for_stream && scan.as_of().is_some() && is_never_true(&predicate) {
                return None;
            }
            return Some(scan.clone_with_predicate(predicate).into());
        }
        if let Some(join) = plan.as_logical_join() {
            return self.apply_join(&plan, join);
        }
        let project = plan.as_logical_project()?;
        let input = project.input();
        let facts = column_facts(&input);
        let exprs: Vec<ExprImpl> = project
            .exprs()
            .iter()
            .map(|expr| {
                if expr.as_input_ref().is_some() {
                    expr.clone()
                } else {
                    simplify_expr(expr, &facts)
                }
            })
            .collect();
        (exprs != *project.exprs()).then(|| LogicalProject::create(input, exprs))
    }
}

impl ColumnFactsSimplifyRule {
    /// For batch queries.
    pub fn create() -> BoxedRule {
        Box::new(ColumnFactsSimplifyRule { for_stream: false })
    }

    /// For streaming jobs: a part that may carry a watermark is never emptied.
    pub fn create_for_stream() -> BoxedRule {
        Box::new(ColumnFactsSimplifyRule { for_stream: true })
    }

    fn apply_join(&self, plan: &PlanRef, join: &LogicalJoin) -> Option<PlanRef> {
        if matches!(
            join.join_type(),
            JoinType::AsofInner | JoinType::AsofLeftOuter
        ) {
            return None;
        }
        // The condition is evaluated on a row of each side, whatever the type of the join: the
        // facts of both sides hold for it.
        let left_len = join.left().schema().len();
        let mut facts = column_facts(&join.left());
        facts.merge(column_facts(&join.right()).shift(left_len));
        let simplified: Option<PlanRef> = simplify_conjuncts(&join.on().conjunctions, &facts, true)
            .map(|conjuncts| join.clone_with_cond(to_condition(conjuncts)).into());
        let current = simplified.as_ref().unwrap_or(plan);
        let current_join = current.as_logical_join()?;
        // The equalities between the two sides are kept as they are, since they are the keys of
        // the join, but with the constant columns replaced with their value they may show that
        // the condition never holds. E.g. `t.x = 3 AND t.x = 4` in the condition of a left join
        // becomes `t.x = s.c1 AND t.x = s.c2` with two constant columns computed below.
        let substituted = Condition {
            conjunctions: current_join
                .on()
                .conjunctions
                .iter()
                .filter(|expr| expr.count_nows() == 0)
                .map(|expr| simplify_expr(expr, &facts))
                .collect(),
        };
        if is_never_true(&substituted)
            && let Some(folded) = fold_join_without_match(current, current_join, self.for_stream)
        {
            return Some(folded);
        }
        // In streaming, a join that is not folded (a part that it would remove may carry a
        // watermark) keeps its condition as written: a condition folded into `FALSE` would lose
        // its equalities, and a join without them can not be planned in streaming.
        if self.for_stream && is_never_true(current_join.on()) {
            return None;
        }
        simplified
    }
}

fn to_condition(conjuncts: Vec<ExprImpl>) -> Condition {
    conjuncts
        .into_iter()
        .fold(Condition::true_cond(), |condition, expr| {
            condition.and(Condition::with_expr(expr))
        })
}
