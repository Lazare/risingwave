// Copyright 2022 RisingWave Labs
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

use std::collections::{BTreeMap, HashSet};

use fixedbitset::FixedBitSet;
use itertools::Itertools;
use pretty_xmlish::XmlNode;
use risingwave_common::session_config::LocalityBackfillExpressions;

use super::utils::{Distill, childless_record};
use super::{
    BatchPlanRef, BatchProject, ColPrunable, ExprRewritable, Logical, LogicalPlanRef as PlanRef,
    LogicalPlanRef, PlanBase, PlanTreeNodeUnary, PredicatePushdown, StreamMaterializedExprs,
    StreamPlanRef, StreamProject, ToBatch, ToStream, gen_filter_and_pushdown, generic,
};
use crate::error::Result;
use crate::expr::{Expr, ExprImpl, ExprRewriter, ExprVisitor, InputRef, collect_input_refs};
use crate::optimizer::plan_node::expr_visitable::ExprVisitable;
use crate::optimizer::plan_node::generic::{GenericPlanNode, GenericPlanRef};
use crate::optimizer::plan_node::logical_union::{required_hash_key, union_takes_required_dist};
use crate::optimizer::plan_node::stream::StreamPlanNodeMetadata;
use crate::optimizer::plan_node::{
    ColumnPruningContext, PredicatePushdownContext, RewriteStreamContext, ToStreamContext,
};
use crate::optimizer::property::{
    Distribution, Order, RequiredDist, StreamKind, expand_branch_functional_dependency,
};
use crate::optimizer::rule::full_outer_join_coalesce_key_of;
use crate::session::current;
use crate::utils::{ColIndexMapping, ColIndexMappingRewriteExt, Condition, Substitute};

/// `LogicalProject` computes a set of expressions from its input relation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LogicalProject {
    pub base: PlanBase<Logical>,
    core: generic::Project<PlanRef>,
}

impl LogicalProject {
    pub fn create(input: PlanRef, exprs: Vec<ExprImpl>) -> PlanRef {
        Self::new(input, exprs).into()
    }

    // TODO(kwannoel): We only need create/new don't keep both.
    pub fn new(input: PlanRef, exprs: Vec<ExprImpl>) -> Self {
        let core = generic::Project::new(exprs, input);
        Self::with_core(core)
    }

    pub fn with_core(core: generic::Project<PlanRef>) -> Self {
        // Fork: the dependencies that the branches of an `Expand` below give, as the `UNION ALL`
        // of these branches would (see `property::expand_branches`).
        let branch_fd = expand_branch_functional_dependency(&core.exprs, &core.input);
        // Fork: the columns `coalesce(l.k, r.k)` of a full outer join below, when they are a key
        // (see `full_outer_join_coalesce_key_of`), determine every column.
        let coalesce_key = full_outer_join_coalesce_key_of(&core.exprs, &core.input);
        let base = if branch_fd.is_some() || coalesce_key.is_some() {
            let mut fd = core.functional_dependency();
            for dependency in branch_fd.into_iter().flat_map(|fd| fd.into_dependencies()) {
                fd.add_functional_dependency(dependency);
            }
            if let Some(key) = coalesce_key {
                fd.add_key(&key);
            }
            PlanBase::new_logical(core.ctx(), core.schema(), core.stream_key(), fd)
        } else {
            PlanBase::new_logical_with_core(&core)
        };
        LogicalProject { base, core }
    }

    /// Fork (`streaming_reduce_stream_key`): the same projection with the given output columns as
    /// its stream key (see `generic::Project::reduced_stream_key`).
    pub fn with_reduced_stream_key(&self, key: Vec<usize>) -> Self {
        let mut core = self.core.clone();
        core.reduced_stream_key = Some(key);
        Self::with_core(core)
    }

    pub fn reduced_stream_key(&self) -> Option<&Vec<usize>> {
        self.core.reduced_stream_key.as_ref()
    }

    pub fn o2i_col_mapping(&self) -> ColIndexMapping {
        self.core.o2i_col_mapping()
    }

    pub fn i2o_col_mapping(&self) -> ColIndexMapping {
        self.core.i2o_col_mapping()
    }

    /// Creates a `LogicalProject` which select some columns from the input.
    ///
    /// `mapping` should maps from `(0..input_fields.len())` to a consecutive range starting from 0.
    ///
    /// This is useful in column pruning when we want to add a project to ensure the output schema
    /// is correct.
    pub fn with_mapping(input: PlanRef, mapping: ColIndexMapping) -> Self {
        Self::with_core(generic::Project::with_mapping(input, mapping))
    }

    /// Creates a `LogicalProject` which select some columns from the input.
    pub fn with_out_fields(input: PlanRef, out_fields: &FixedBitSet) -> Self {
        Self::with_core(generic::Project::with_out_fields(input, out_fields))
    }

    /// Creates a `LogicalProject` which select some columns from the input.
    pub fn with_out_col_idx(input: PlanRef, out_fields: impl Iterator<Item = usize>) -> Self {
        Self::with_core(generic::Project::with_out_col_idx(input, out_fields))
    }

    pub fn exprs(&self) -> &Vec<ExprImpl> {
        &self.core.exprs
    }

    pub fn is_identity(&self) -> bool {
        self.core.is_identity()
    }

    pub fn try_as_projection(&self) -> Option<Vec<usize>> {
        self.core.try_as_projection()
    }

    pub fn decompose(self) -> (Vec<ExprImpl>, PlanRef) {
        self.core.decompose()
    }

    pub fn is_all_inputref(&self) -> bool {
        self.core.is_all_inputref()
    }
}

impl PlanTreeNodeUnary<Logical> for LogicalProject {
    fn input(&self) -> LogicalPlanRef {
        self.core.input.clone()
    }

    fn clone_with_input(&self, input: LogicalPlanRef) -> Self {
        Self::new(input, self.exprs().clone())
    }

    fn rewrite_with_input(
        &self,
        input: PlanRef,
        mut input_col_change: ColIndexMapping,
    ) -> (Self, ColIndexMapping) {
        let exprs = self
            .exprs()
            .clone()
            .into_iter()
            .map(|expr| input_col_change.rewrite_expr(expr))
            .collect();
        let proj = Self::new(input, exprs);
        // change the input columns index will not change the output column index
        let out_col_change = ColIndexMapping::identity(self.schema().len());
        (proj, out_col_change)
    }
}

impl_plan_tree_node_for_unary! { Logical, LogicalProject}

impl Distill for LogicalProject {
    fn distill<'a>(&self) -> XmlNode<'a> {
        childless_record(
            "LogicalProject",
            self.core.fields_pretty(self.base.schema()),
        )
    }
}

impl ColPrunable for LogicalProject {
    fn prune_col(&self, required_cols: &[usize], ctx: &mut ColumnPruningContext) -> PlanRef {
        let input_col_num: usize = self.input().schema().len();
        let input_required_cols = collect_input_refs(
            input_col_num,
            required_cols.iter().map(|i| &self.exprs()[*i]),
        )
        .ones()
        .collect_vec();
        let new_input = self.input().prune_col(&input_required_cols, ctx);
        let mut mapping = ColIndexMapping::with_remaining_columns(
            &input_required_cols,
            self.input().schema().len(),
        );
        // Rewrite each InputRef with new index.
        let exprs = required_cols
            .iter()
            .map(|&id| mapping.rewrite_expr(self.exprs()[id].clone()))
            .collect();

        // Reconstruct the LogicalProject.
        LogicalProject::new(new_input, exprs).into()
    }
}

impl ExprRewritable<Logical> for LogicalProject {
    fn has_rewritable_expr(&self) -> bool {
        true
    }

    fn rewrite_exprs(&self, r: &mut dyn ExprRewriter) -> PlanRef {
        let mut core = self.core.clone();
        core.rewrite_exprs(r);
        Self {
            base: self.base.clone_with_new_plan_id(),
            core,
        }
        .into()
    }
}

impl ExprVisitable for LogicalProject {
    fn visit_exprs(&self, v: &mut dyn ExprVisitor) {
        self.core.visit_exprs(v);
    }
}

impl PredicatePushdown for LogicalProject {
    fn predicate_pushdown(
        &self,
        predicate: Condition,
        ctx: &mut PredicatePushdownContext,
    ) -> PlanRef {
        // convert the predicate to one that references the child of the project
        let mut subst = Substitute {
            mapping: self.exprs().clone(),
        };

        let impure_mask = {
            let mut impure_mask = FixedBitSet::with_capacity(self.exprs().len());
            for (i, e) in self.exprs().iter().enumerate() {
                impure_mask.set(i, e.is_impure())
            }
            impure_mask
        };
        // (with impure input, with pure input)
        let (remained_cond, pushed_cond) = predicate.split_disjoint(&impure_mask);
        let pushed_cond = pushed_cond.rewrite_expr(&mut subst);

        gen_filter_and_pushdown(self, remained_cond, pushed_cond, ctx)
    }
}

impl ToBatch for LogicalProject {
    fn to_batch(&self) -> Result<BatchPlanRef> {
        self.to_batch_with_order_required(&Order::any())
    }

    fn to_batch_with_order_required(&self, required_order: &Order) -> Result<BatchPlanRef> {
        let input_order = self
            .o2i_col_mapping()
            .rewrite_provided_order(required_order);
        let new_input = self.input().to_batch_with_order_required(&input_order)?;
        let project = self.core.clone_with_input(new_input);
        let batch_project = BatchProject::new(project);
        required_order.enforce_if_not_satisfies(batch_project.into())
    }
}

impl LogicalProject {
    /// `streaming_distributed_union`: the distribution required from the input of this projection
    /// for the projection to be distributed as `required`, through its column mapping. Only when
    /// every required column is a distinct column of the input, and the projection of the input
    /// distributed as required (`HashShard`) satisfies `required` itself, so that no exchange is
    /// added above the projection; otherwise `Any`.
    pub(crate) fn input_required_dist_for_union(&self, required: &RequiredDist) -> RequiredDist {
        let input_required = self
            .o2i_col_mapping()
            .rewrite_required_distribution(required);
        if let (RequiredDist::ShardByKey(cols), RequiredDist::ShardByKey(input_cols)) =
            (required, &input_required)
            && input_cols.count_ones(..) != cols.count_ones(..)
        {
            return RequiredDist::Any;
        }
        let provides_required = required_hash_key(&input_required).is_some_and(|key| {
            self.i2o_col_mapping()
                .rewrite_provided_distribution(&Distribution::HashShard(key))
                .satisfies(required)
        });
        if provides_required {
            input_required
        } else {
            RequiredDist::Any
        }
    }
}

impl ToStream for LogicalProject {
    fn to_stream_with_dist_required(
        &self,
        required_dist: &RequiredDist,
        ctx: &mut ToStreamContext,
    ) -> Result<StreamPlanRef> {
        let input_required = if union_takes_required_dist(
            &self.input(),
            &self.input_required_dist_for_union(required_dist),
        ) {
            // `streaming_distributed_union`: the union below distributes its inputs as required.
            self.input_required_dist_for_union(required_dist)
        } else if required_dist.satisfies(&RequiredDist::AnyShard) {
            RequiredDist::Any
        } else {
            let input_required = self
                .o2i_col_mapping()
                .rewrite_required_distribution(required_dist);
            match input_required {
                RequiredDist::PhysicalDist(dist) => match dist {
                    Distribution::Single => RequiredDist::Any,
                    _ => RequiredDist::PhysicalDist(dist),
                },
                _ => input_required,
            }
        };
        let new_input = self
            .input()
            .to_stream_with_dist_required(&input_required, ctx)?;

        let unsafe_allow_unmaterialized_impure_expr = current::config()
            .map(|c| c.read().streaming_unsafe_allow_unmaterialized_impure_expr())
            .unwrap_or_else(|| {
                self.base
                    .ctx()
                    .session_ctx()
                    .config()
                    .streaming_unsafe_allow_unmaterialized_impure_expr()
            });
        let should_materialize_expr = match new_input.stream_kind() {
            StreamKind::AppendOnly => None,
            StreamKind::Upsert => {
                // A project propagates its input stream key only through direct `InputRef`s.
                // `logical_rewrite_for_stream` appends any missing key columns as hidden direct
                // references, so a computed impure expression cannot itself be a stream-key
                // column. Therefore, we can safely leave impure expressions in `StreamProject`
                // on upsert streams.
                None
            }
            StreamKind::Retract if unsafe_allow_unmaterialized_impure_expr => {
                // This deliberately leaves impure expressions in `StreamProject` on retract
                // streams. The behavior is unsafe and only enabled by the explicit session option.
                None
            }
            StreamKind::Retract => {
                // Extract expressions that need materialization to `MaterializedExprs` operator
                let mut materialized_field_names = BTreeMap::new();
                let mut materialized_expr_indices = HashSet::new();
                let materialized_exprs: Vec<_> = self
                    .exprs()
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, expr)| {
                        if expr.needs_materialization() {
                            materialized_expr_indices.insert(idx);
                            if let Some(name) = self.core.field_names.get(&idx) {
                                materialized_field_names.insert(idx, name.clone());
                            }
                            Some(expr.clone())
                        } else {
                            None
                        }
                    })
                    .collect();
                if materialized_exprs.is_empty() {
                    None
                } else {
                    Some((
                        materialized_field_names,
                        materialized_expr_indices,
                        materialized_exprs,
                    ))
                }
            }
        };

        let stream_plan = if let Some((
            materialized_field_names,
            materialized_expr_indices,
            materialized_exprs,
        )) = should_materialize_expr
        {
            {
                let new_input = new_input.enforce_concrete_distribution();

                // Create `MaterializedExprs` for the extracted expressions
                let mat_exprs_plan: StreamPlanRef = StreamMaterializedExprs::new(
                    new_input.clone(),
                    materialized_exprs,
                    materialized_field_names,
                )?
                .into();

                let input_len = new_input.schema().len();
                let mut materialized_pos = 0;

                // Create final expressions list with materialized expressions replaced by `InputRef`s
                let final_exprs = self
                    .exprs()
                    .iter()
                    .enumerate()
                    .map(|(idx, expr)| {
                        if materialized_expr_indices.contains(&idx) {
                            let output_idx = input_len + materialized_pos;
                            materialized_pos += 1;
                            InputRef::new(output_idx, expr.return_type()).into()
                        } else {
                            expr.clone()
                        }
                    })
                    .collect();

                let mut core = generic::Project::new(final_exprs, mat_exprs_plan);
                core.reduced_stream_key = self.core.reduced_stream_key.clone();
                StreamProject::new(core).into()
            }
        } else {
            // No expressions to materialize or the feature is not enabled, create a regular `StreamProject`
            let mut core = generic::Project::new(self.exprs().clone(), new_input);
            core.reduced_stream_key = self.core.reduced_stream_key.clone();
            StreamProject::new(core).into()
        };

        required_dist.streaming_enforce_if_not_satisfies(stream_plan)
    }

    fn to_stream(&self, ctx: &mut ToStreamContext) -> Result<StreamPlanRef> {
        self.to_stream_with_dist_required(&RequiredDist::Any, ctx)
    }

    fn logical_rewrite_for_stream(
        &self,
        ctx: &mut RewriteStreamContext,
    ) -> Result<(PlanRef, ColIndexMapping)> {
        let (input, input_col_change) = self.input().logical_rewrite_for_stream(ctx)?;
        let (proj, out_col_change) = self.rewrite_with_input(input.clone(), input_col_change);

        // Add missing columns of `input_pk` into the select list.
        let input_pk = input.expect_stream_key();
        let i2o = proj.i2o_col_mapping();
        let col_need_to_add = input_pk
            .iter()
            .cloned()
            .filter(|i| i2o.try_map(*i).is_none());
        let input_schema = input.schema();
        let exprs =
            proj.exprs()
                .iter()
                .cloned()
                .chain(col_need_to_add.map(|idx| {
                    InputRef::new(idx, input_schema.fields[idx].data_type.clone()).into()
                }))
                .collect();
        let proj = Self::new(input, exprs);
        // The added columns is at the end, so it will not change existing column indices.
        // But the target size of `out_col_change` should be the same as the length of the new
        // schema.
        let (map, _) = out_col_change.into_parts();
        let out_col_change = ColIndexMapping::new(map, proj.base.schema().len());
        Ok((proj.into(), out_col_change))
    }

    fn try_better_locality(&self, columns: &[usize]) -> Option<PlanRef> {
        if columns.is_empty() {
            return None;
        }
        // A column computed from constants only holds the same value in every row (a constant
        // tag of the branches of a union, the constant key of a cross join written as a join on
        // `1 = 1`...): it does not split the rows into groups, and is left out.
        let columns = columns
            .iter()
            .copied()
            .filter(|&col| !self.exprs()[col].is_const())
            .collect_vec();
        if columns.is_empty() {
            // All the rows fall into one group.
            return Some(self.clone().into());
        }

        let ctx = self.ctx();
        let config = ctx.session_ctx().config();
        let expressions = config.locality_backfill_through_expressions();
        // `order_preserving`: the weakest monotonicity accepted.
        let min_monotonicity = if config.locality_backfill_through_monotone_expressions() {
            Monotonicity::Monotone
        } else {
            Monotonicity::Strict
        };
        let map_column = |col: usize| {
            // First try the original o2i mapping for direct InputRef
            if let Some(input_col) = self.o2i_col_mapping().try_map(col) {
                return Some(input_col);
            }

            // If not a direct InputRef, check if it's a pure function with single InputRef
            // (`locality_backfill_through_expressions`).
            let expr = &self.exprs()[col];
            let keeps_locality = match expressions {
                LocalityBackfillExpressions::SingleColumn => expr.is_pure(),
                LocalityBackfillExpressions::OrderPreserving => {
                    expr.is_pure()
                        && monotonicity_in_one_column(expr)
                            .is_some_and(|monotonicity| monotonicity >= min_monotonicity)
                }
                LocalityBackfillExpressions::None => false,
            };
            if keeps_locality {
                let input_refs = expr.collect_input_refs(self.input().schema().len());
                // Check if expression references exactly one input column
                if input_refs.count_ones(..) == 1 {
                    return input_refs.ones().next();
                }
            }

            None
        };
        // The input columns of the longest prefix of `columns` that maps to the input.
        let input_columns = columns
            .iter()
            .map_while(|&col| map_column(col))
            .collect_vec();
        // With `order_preserving`, a non-empty prefix is enough when the other columns do not map
        // to the input. Each prefix column is a monotone function of its input column, so the
        // input values that give one value of the prefix form one interval of the input order:
        // input rows that arrive in runs of one input value of the prefix, in that order, bring
        // the rows of one value of `columns` in the runs of that interval, next to each other (in
        // one run when the prefix columns are strictly monotone). The consumer, whose state is
        // keyed by `columns`, then writes it in the order of the prefix. The other modes keep the
        // upstream rule (every column must map).
        let prefix_is_enough = expressions == LocalityBackfillExpressions::OrderPreserving;
        if input_columns.is_empty() || (input_columns.len() < columns.len() && !prefix_is_enough) {
            return None;
        }

        let new_input = self.input().try_better_locality(&input_columns)?;
        Some(self.clone_with_input(new_input).into())
    }
}

/// How an expression of one column orders its values, for
/// `locality_backfill_through_expressions = order_preserving` (weakest first).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Monotonicity {
    /// Monotone (non-decreasing or non-increasing) but not strictly: values of the column that
    /// are next to each other in its order may give the same value (`left(s, 3)`, `date_trunc`,
    /// `k / 10`). The rows of one value of the expression are the rows of an interval of values
    /// of the column. Accepted when `locality_backfill_through_monotone_expressions` is true: the
    /// input is distributed by the hash of the column, so the values of that interval are spread
    /// over many vnodes, and a locality provider (or a join fed by providers), which emits its
    /// rows vnode after vnode, gives the rows of one value of the expression in up to one run per
    /// vnode instead of one.
    Monotone,
    /// Strictly monotone: different values of the column give different values, in the same order
    /// (or the reverse order). The rows of one value of the expression are the rows of one value
    /// of the column, and they arrive in the order of the expression.
    Strict,
}

/// Whether `expr`, an expression of one column, is monotone in that column, and how
/// ([`Monotonicity`]); `None` when the planner can not prove it. A composition of monotone
/// functions is monotone, strictly when all of them are.
///
/// Strictly monotone: a column reference, a cast of an integer to a wider integer or to
/// `numeric`, of a `date` to a timestamp, adding or subtracting a constant to an integer,
/// multiplying one by a non-zero constant, negating one, and a constant prefix of a string
/// (`'p' || s`, the order of strings being the order of their bytes).
///
/// The arguments other than the column must be constant (literals, or casts of literals, which
/// are folded only later).
///
/// Monotone, not strictly:
/// - `left(s, n)` with a constant `n > 0`, `substr(s, start, count)` (and `substring(s from start
///   for count)`) with constants `start <= 1` and `count >= 0`: a leading part of the characters of
///   the string (or of the bytes of a `bytea`). Strings are ordered by their UTF-8 bytes, which is
///   the order of their characters, and cutting two strings after the same number of characters
///   keeps their order or makes them equal. `substr(s, start)` with `start <= 1` is `s` itself.
/// - `date_trunc(unit, ts)` of a `timestamp` with a constant unit; of a `timestamptz` with a
///   constant unit and the session time zone (constant in a plan): below a day, it truncates the
///   local time and keeps the UTC offset of the instant, which is monotone; from a day up, it
///   truncates the local date, which only goes back when a daylight saving change sets the clocks
///   back across midnight (a few zones), where one value may come back once.
/// - a `timestamp` cast to a `date`, and a `timestamptz` cast to a `date` (its local date in the
///   session time zone, `(ts AT TIME ZONE zone)::date` once the zone is written in the plan), with
///   the same exception.
/// - `floor`, `ceil`, `round`, `trunc` of a `numeric` or a float, `round(x, digits)` with constant
///   digits: rounding to a grid is monotone.
/// - an integer divided by a positive constant (truncated towards zero, monotone).
/// - `numeric` and float arithmetic with a finite constant: `x + c`, `c + x`, `x - c`, `x * c`,
///   `c * x` and `x / c` with `c > 0`. The exact result is monotone in `x` and rounding it to the
///   nearest representable value is monotone; `NaN` and infinities stay at their end of the order.
///   Not `c - x`, a negative factor or a negation: they reverse the order, except for `NaN`, which
///   stays the greatest value.
///
/// Not monotone: casts to strings (`'10' < '9'`), a constant suffix of a string (`'a' || 'x' > 'ab'
/// || 'x'`), hashes, `%`, `extract`, `abs`, `lower`, user functions... A value that fails (an
/// overflow) is NULL in a streaming job; such values only break the order at the ends of the range
/// of the type. Whatever the answer, results do not depend on it: it only places locality
/// providers (pass-through operators) and chooses between a table and its index.
fn monotonicity_in_one_column(expr: &ExprImpl) -> Option<Monotonicity> {
    use risingwave_common::types::{DataType, Decimal, Int256, ScalarImpl};

    use crate::expr::ExprType;

    // Integers fail on overflow instead of rounding: their arithmetic is exact.
    fn integer(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Int256
        )
    }
    // Rounded arithmetic.
    fn inexact(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Decimal | DataType::Float32 | DataType::Float64
        )
    }
    fn integer_sign(constant: &ScalarImpl) -> Option<std::cmp::Ordering> {
        match constant {
            ScalarImpl::Int16(v) => Some(v.cmp(&0)),
            ScalarImpl::Int32(v) => Some(v.cmp(&0)),
            ScalarImpl::Int64(v) => Some(v.cmp(&0)),
            ScalarImpl::Int256(v) => Some(v.cmp(&Int256::default())),
            _ => None,
        }
    }
    // The sign of a finite constant (not NaN or an infinity).
    fn finite_sign(constant: &ScalarImpl) -> Option<std::cmp::Ordering> {
        match constant {
            ScalarImpl::Decimal(Decimal::Normalized(v)) => Some(v.cmp(&Default::default())),
            ScalarImpl::Float32(v) if v.0.is_finite() => v.0.partial_cmp(&0.0),
            ScalarImpl::Float64(v) if v.0.is_finite() => v.0.partial_cmp(&0.0),
            _ => integer_sign(constant),
        }
    }
    fn integer_width(data_type: &DataType) -> Option<u8> {
        match data_type {
            DataType::Int16 => Some(1),
            DataType::Int32 => Some(2),
            DataType::Int64 | DataType::Serial => Some(3),
            DataType::Int256 => Some(4),
            _ => None,
        }
    }
    // The value of a constant expression (a literal, or a cast of one, which is folded only
    // later), when it is not NULL.
    fn non_null_constant(expr: &ExprImpl) -> Option<ScalarImpl> {
        expr.try_fold_const()?.ok()?
    }
    fn constant_int32(expr: &ExprImpl) -> Option<i32> {
        match non_null_constant(expr)? {
            ScalarImpl::Int32(v) => Some(v),
            _ => None,
        }
    }
    // `ts AT TIME ZONE zone` of a `timestamptz` and a constant zone: its `timestamptz` input.
    fn timestamptz_at_constant_zone(expr: &ExprImpl) -> Option<&ExprImpl> {
        let ExprImpl::FunctionCall(call) = expr else {
            return None;
        };
        match (call.func_type(), call.inputs()) {
            (ExprType::AtTimeZone, [input, zone])
                if input.return_type() == DataType::Timestamptz
                    && non_null_constant(zone).is_some() =>
            {
                Some(input)
            }
            _ => None,
        }
    }

    use std::cmp::Ordering::{Equal, Greater};

    use Monotonicity::{Monotone, Strict};

    let call = match expr {
        ExprImpl::InputRef(_) => return Some(Strict),
        ExprImpl::FunctionCall(call) => call,
        _ => return None,
    };
    let inputs = call.inputs();
    let return_type = call.return_type();
    // The monotonicity of `call` in its operand, and that operand.
    let (own, operand) = match (call.func_type(), inputs) {
        (ExprType::Cast, [input]) => {
            let from = input.return_type();
            match (integer_width(&from), &return_type) {
                (Some(_), DataType::Decimal) => (Strict, input),
                (Some(from_width), to)
                    if integer_width(to).is_some_and(|to_width| to_width > from_width) =>
                {
                    (Strict, input)
                }
                (None, DataType::Timestamp | DataType::Timestamptz) if from == DataType::Date => {
                    (Strict, input)
                }
                (None, DataType::Date) if from == DataType::Timestamp => {
                    // Once the session time zone is written in the plan, `timestamptz::date`
                    // becomes `(timestamptz AT TIME ZONE zone)::date`.
                    (
                        Monotone,
                        timestamptz_at_constant_zone(input).unwrap_or(input),
                    )
                }
                // The local date in the session time zone (constant in a plan).
                (None, DataType::Date) if from == DataType::Timestamptz => (Monotone, input),
                _ => return None,
            }
        }
        (ExprType::Neg, [input]) if integer(&return_type) => (Strict, input),
        (
            ExprType::Add | ExprType::Subtract | ExprType::Multiply | ExprType::Divide,
            [lhs, rhs],
        ) => {
            let (column, constant, constant_first) =
                match (non_null_constant(lhs), non_null_constant(rhs)) {
                    (None, Some(constant)) => (lhs, constant, false),
                    (Some(constant), None) => (rhs, constant, true),
                    _ => return None,
                };
            let func_type = call.func_type();
            if integer(&return_type) {
                let sign = integer_sign(&constant)?;
                match func_type {
                    ExprType::Add | ExprType::Subtract => (Strict, column),
                    ExprType::Multiply if sign != Equal => (Strict, column),
                    // Truncated towards zero.
                    ExprType::Divide if !constant_first && sign == Greater => (Monotone, column),
                    _ => return None,
                }
            } else if inexact(&return_type) {
                let sign = finite_sign(&constant)?;
                let keeps_order = match func_type {
                    ExprType::Add => true,
                    ExprType::Subtract => !constant_first,
                    ExprType::Multiply => sign == Greater,
                    ExprType::Divide => !constant_first && sign == Greater,
                    _ => false,
                };
                if !keeps_order {
                    return None;
                }
                (Monotone, column)
            } else {
                return None;
            }
        }
        (ExprType::ConcatOp, [lhs, rhs]) => {
            // Only a constant prefix: `'p' || s` keeps the order of `s`.
            if return_type == DataType::Varchar
                && rhs.return_type() == DataType::Varchar
                && non_null_constant(lhs).is_some()
                && non_null_constant(rhs).is_none()
            {
                (Strict, rhs)
            } else {
                return None;
            }
        }
        (ExprType::Left, [string, n]) if constant_int32(n).is_some_and(|n| n > 0) => {
            (Monotone, string)
        }
        (ExprType::Substr, [string, start]) if constant_int32(start).is_some_and(|s| s <= 1) => {
            // The whole string.
            (Strict, string)
        }
        (ExprType::Substr, [string, start, count])
            if constant_int32(start).is_some_and(|s| s <= 1)
                && constant_int32(count).is_some_and(|c| c >= 0) =>
        {
            (Monotone, string)
        }
        // Of a `timestamp`, or of a `timestamptz` in the session time zone (constant in a plan),
        // which becomes the third argument once it is written in the plan.
        (ExprType::DateTrunc, [unit, input])
            if non_null_constant(unit).is_some()
                && matches!(
                    input.return_type(),
                    DataType::Timestamp | DataType::Timestamptz
                ) =>
        {
            (Monotone, input)
        }
        (ExprType::DateTrunc, [unit, input, zone])
            if non_null_constant(unit).is_some()
                && non_null_constant(zone).is_some()
                && input.return_type() == DataType::Timestamptz =>
        {
            (Monotone, input)
        }
        (ExprType::Floor | ExprType::Ceil | ExprType::Round | ExprType::Trunc, [input])
            if inexact(&return_type) =>
        {
            (Monotone, input)
        }
        (ExprType::RoundDigit, [input, digits]) if non_null_constant(digits).is_some() => {
            (Monotone, input)
        }
        _ => return None,
    };
    Some(own.min(monotonicity_in_one_column(operand)?))
}

#[cfg(test)]
mod tests {

    use risingwave_common::catalog::{Field, Schema};
    use risingwave_common::types::DataType;
    use risingwave_pb::expr::expr_node::Type;

    use super::*;
    use crate::expr::{FunctionCall, Literal, assert_eq_input_ref};
    use crate::optimizer::optimizer_context::OptimizerContext;
    use crate::optimizer::plan_node::LogicalValues;

    #[tokio::test]
    /// Pruning
    /// ```text
    /// Project(1, input_ref(2), input_ref(0)<5)
    ///   TableScan(v1, v2, v3)
    /// ```
    /// with required columns `[1, 2]` will result in
    /// ```text
    /// Project(input_ref(1), input_ref(0)<5)
    ///   TableScan(v1, v3)
    /// ```
    async fn test_prune_project() {
        let ty = DataType::Int32;
        let ctx = OptimizerContext::mock();
        let fields: Vec<Field> = vec![
            Field::with_name(ty.clone(), "v1"),
            Field::with_name(ty.clone(), "v2"),
            Field::with_name(ty.clone(), "v3"),
        ];
        let values = LogicalValues::new(
            vec![],
            Schema {
                fields: fields.clone(),
            },
            ctx,
        );
        let project: PlanRef = LogicalProject::new(
            values.into(),
            vec![
                ExprImpl::Literal(Box::new(Literal::new(None, ty.clone()))),
                InputRef::new(2, ty.clone()).into(),
                ExprImpl::FunctionCall(Box::new(
                    FunctionCall::new(
                        Type::LessThan,
                        vec![
                            ExprImpl::InputRef(Box::new(InputRef::new(0, ty.clone()))),
                            ExprImpl::Literal(Box::new(Literal::new(None, ty))),
                        ],
                    )
                    .unwrap(),
                )),
            ],
        )
        .into();

        // Perform the prune
        let required_cols = vec![1, 2];
        let plan = project.prune_col(
            &required_cols,
            &mut ColumnPruningContext::new(project.clone()),
        );

        // Check the result
        let project = plan.as_logical_project().unwrap();
        assert_eq!(project.exprs().len(), 2);
        assert_eq_input_ref!(&project.exprs()[0], 1);

        let expr = project.exprs()[1].clone();
        let call = expr.as_function_call().unwrap();
        assert_eq_input_ref!(&call.inputs()[0], 0);

        let values = project.input();
        let values = values.as_logical_values().unwrap();
        assert_eq!(values.schema().fields().len(), 2);
        assert_eq!(values.schema().fields()[0], fields[0]);
        assert_eq!(values.schema().fields()[1], fields[2]);
    }
}
