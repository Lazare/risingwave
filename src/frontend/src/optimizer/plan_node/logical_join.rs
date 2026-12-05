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

use std::collections::HashMap;
use std::ops::Deref;

use fixedbitset::FixedBitSet;
use itertools::{EitherOrBoth, Itertools};
use pretty_xmlish::{Pretty, XmlNode};
use risingwave_common::types::DataType;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_expr::bail;
use risingwave_pb::expr::expr_node::PbType;
use risingwave_pb::plan_common::{AsOfJoinDesc, JoinType, PbAsOfJoinInequalityType};
use risingwave_sqlparser::ast::AsOf;

use super::generic::{
    GenericPlanNode, GenericPlanRef, push_down_into_join, push_down_join_condition,
};
use super::utils::{Distill, childless_record};
use super::{
    BackfillType, BatchPlanRef, ColPrunable, ExprRewritable, Logical, LogicalPlanRef as PlanRef,
    PlanBase, PlanTreeNodeBinary, PredicatePushdown, StreamHashJoin, StreamPlanRef, StreamProject,
    ToBatch, ToStream, generic, try_enforce_locality_requirement,
};
use crate::error::{ErrorCode, Result, RwError};
use crate::expr::{CollectInputRef, Expr, ExprImpl, ExprRewriter, ExprType, ExprVisitor, InputRef};
use crate::optimizer::plan_node::expr_visitable::ExprVisitable;
use crate::optimizer::plan_node::generic::DynamicFilter;
use crate::optimizer::plan_node::stream_asof_join::StreamAsOfJoin;
use crate::optimizer::plan_node::utils::IndicesDisplay;
use crate::optimizer::plan_node::{
    BatchHashJoin, BatchLookupJoin, BatchNestedLoopJoin, ColumnPruningContext, EqJoinPredicate,
    LogicalFilter, LogicalScan, PlanTreeNodeUnary, PredicatePushdownContext, RewriteStreamContext,
    StreamDynamicFilter, StreamFilter, StreamTableScan, StreamTemporalJoin, ToStreamContext,
};
use crate::optimizer::plan_visitor::LogicalCardinalityExt;
use crate::optimizer::property::{Distribution, RequiredDist};
use crate::optimizer::rule::{full_outer_join_pair_key, with_stream_key_without_constants};
use crate::utils::{ColIndexMapping, ColIndexMappingRewriteExt, Condition, ConditionDisplay};

/// `LogicalJoin` combines two relations according to some condition.
///
/// Each output row has fields from the left and right inputs. The set of output rows is a subset
/// of the cartesian product of the two inputs; precisely which subset depends on the join
/// condition. In addition, the output columns are a subset of the columns of the left and
/// right columns, dependent on the output indices provided. A repeat output index is illegal.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LogicalJoin {
    pub base: PlanBase<Logical>,
    core: generic::Join<PlanRef>,
}

impl Distill for LogicalJoin {
    fn distill<'a>(&self) -> XmlNode<'a> {
        let verbose = self.base.ctx().is_explain_verbose();
        let mut vec = Vec::with_capacity(if verbose { 3 } else { 2 });
        vec.push(("type", Pretty::debug(&self.join_type())));

        let concat_schema = self.core.concat_schema();
        let cond = Pretty::debug(&ConditionDisplay {
            condition: self.on(),
            input_schema: &concat_schema,
        });
        vec.push(("on", cond));

        if verbose {
            let data = IndicesDisplay::from_join(&self.core, &concat_schema);
            vec.push(("output", data));
        }

        childless_record("LogicalJoin", vec)
    }
}

impl LogicalJoin {
    pub(crate) fn new(left: PlanRef, right: PlanRef, join_type: JoinType, on: Condition) -> Self {
        let core = generic::Join::with_full_output(left, right, join_type, on);
        Self::with_core(core)
    }

    pub(crate) fn with_output_indices(
        left: PlanRef,
        right: PlanRef,
        join_type: JoinType,
        on: Condition,
        output_indices: Vec<usize>,
    ) -> Self {
        let core = generic::Join::new(left, right, on, join_type, output_indices);
        Self::with_core(core)
    }

    pub fn with_core(core: generic::Join<PlanRef>) -> Self {
        // Fork: the compared columns of both sides of a full outer join whose sides are unique
        // on them determine every column (see `full_outer_join_pair_key`).
        let key = (core.join_type == JoinType::FullOuter)
            .then(|| {
                full_outer_join_pair_key(
                    &core.left,
                    &core.right,
                    &core.on.as_condition(),
                    &core.output_indices,
                )
            })
            .flatten();
        let base = match key {
            Some(key) => {
                let mut fd = core.functional_dependency();
                fd.add_key(&key);
                PlanBase::new_logical(core.ctx(), core.schema(), core.stream_key(), fd)
            }
            None => PlanBase::new_logical_with_core(&core),
        };
        LogicalJoin { base, core }
    }

    pub fn create(
        left: PlanRef,
        right: PlanRef,
        join_type: JoinType,
        on_clause: ExprImpl,
    ) -> PlanRef {
        Self::new(left, right, join_type, Condition::with_expr(on_clause)).into()
    }

    pub fn internal_column_num(&self) -> usize {
        self.core.internal_column_num()
    }

    pub fn i2l_col_mapping_ignore_join_type(&self) -> ColIndexMapping {
        self.core.i2l_col_mapping_ignore_join_type()
    }

    pub fn i2r_col_mapping_ignore_join_type(&self) -> ColIndexMapping {
        self.core.i2r_col_mapping_ignore_join_type()
    }

    /// Get a reference to the logical join's on.
    pub fn on(&self) -> &Condition {
        self.core
            .on
            .as_condition_ref()
            .expect("logical join should store predicate as Condition")
    }

    pub fn core(&self) -> &generic::Join<PlanRef> {
        &self.core
    }

    /// Collect all input ref in the on condition. And separate them into left and right.
    pub fn input_idx_on_condition(&self) -> (Vec<usize>, Vec<usize>) {
        let input_refs = self
            .core
            .on
            .as_condition_ref()
            .expect("logical join should store predicate as Condition")
            .collect_input_refs(self.core.left.schema().len() + self.core.right.schema().len());
        let index_group = input_refs
            .ones()
            .chunk_by(|i| *i < self.core.left.schema().len());
        let left_index = index_group
            .into_iter()
            .next()
            .map_or(vec![], |group| group.1.collect_vec());
        let right_index = index_group.into_iter().next().map_or(vec![], |group| {
            group
                .1
                .map(|i| i - self.core.left.schema().len())
                .collect_vec()
        });
        (left_index, right_index)
    }

    /// Get the join type of the logical join.
    pub fn join_type(&self) -> JoinType {
        self.core.join_type
    }

    /// Get the eq join key of the logical join.
    pub fn eq_indexes(&self) -> Vec<(usize, usize)> {
        self.core.eq_indexes()
    }

    /// Get the output indices of the logical join.
    pub fn output_indices(&self) -> &Vec<usize> {
        &self.core.output_indices
    }

    /// Clone with new output indices
    pub fn clone_with_output_indices(&self, output_indices: Vec<usize>) -> Self {
        Self::with_core(generic::Join {
            output_indices,
            ..self.core.clone()
        })
    }

    /// Clone with new `on` condition
    pub fn clone_with_cond(&self, on: Condition) -> Self {
        Self::with_core(generic::Join {
            on: generic::JoinOn::Condition(on),
            ..self.core.clone()
        })
    }

    pub fn is_left_join(&self) -> bool {
        matches!(self.join_type(), JoinType::LeftSemi | JoinType::LeftAnti)
    }

    pub fn is_right_join(&self) -> bool {
        matches!(self.join_type(), JoinType::RightSemi | JoinType::RightAnti)
    }

    pub fn is_full_out(&self) -> bool {
        self.core.is_full_out()
    }

    pub fn is_asof_join(&self) -> bool {
        self.join_type() == JoinType::AsofInner || self.join_type() == JoinType::AsofLeftOuter
    }

    pub fn output_indices_are_trivial(&self) -> bool {
        itertools::equal(
            self.output_indices().iter().cloned(),
            0..self.internal_column_num(),
        )
    }

    /// Try to simplify the outer join with the predicate on the top of the join
    ///
    /// now it is just a naive implementation for comparison expression, we can give a more general
    /// implementation with constant folding in future
    fn simplify_outer(predicate: &Condition, left_col_num: usize, join_type: JoinType) -> JoinType {
        let (mut gen_null_in_left, mut gen_null_in_right) = match join_type {
            JoinType::LeftOuter => (false, true),
            JoinType::RightOuter => (true, false),
            JoinType::FullOuter => (true, true),
            _ => return join_type,
        };

        for expr in &predicate.conjunctions {
            if let ExprImpl::FunctionCall(func) = expr {
                match func.func_type() {
                    ExprType::Equal
                    | ExprType::NotEqual
                    | ExprType::LessThan
                    | ExprType::LessThanOrEqual
                    | ExprType::GreaterThan
                    | ExprType::GreaterThanOrEqual => {
                        for input in func.inputs() {
                            if let ExprImpl::InputRef(input) = input {
                                let idx = input.index;
                                if idx < left_col_num {
                                    gen_null_in_left = false;
                                } else {
                                    gen_null_in_right = false;
                                }
                            }
                        }
                    }
                    _ => {}
                };
            }
        }

        match (gen_null_in_left, gen_null_in_right) {
            (true, true) => JoinType::FullOuter,
            (true, false) => JoinType::RightOuter,
            (false, true) => JoinType::LeftOuter,
            (false, false) => JoinType::Inner,
        }
    }

    /// Index Join:
    /// Try to convert logical join into batch lookup join and meanwhile it will do
    /// the index selection for the lookup table so that we can benefit from indexes.
    fn to_batch_lookup_join_with_index_selection(
        &self,
        predicate: EqJoinPredicate,
        batch_join: generic::Join<BatchPlanRef>,
    ) -> Result<Option<BatchLookupJoin>> {
        match batch_join.join_type {
            JoinType::Inner
            | JoinType::LeftOuter
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::AsofInner
            | JoinType::AsofLeftOuter => {}
            _ => return Ok(None),
        };

        // Index selection for index join.
        let right = self.right();
        // Lookup Join only supports basic tables on the join's right side.
        let logical_scan: &LogicalScan = if let Some(logical_scan) = right.as_logical_scan() {
            logical_scan
        } else {
            return Ok(None);
        };

        let mut result_plan = None;
        // Lookup primary table.
        if let Some(lookup_join) =
            self.to_batch_lookup_join(predicate.clone(), batch_join.clone())?
        {
            result_plan = Some(lookup_join);
        }

        if self
            .core
            .ctx()
            .session_ctx()
            .config()
            .enable_index_selection()
        {
            let indexes = logical_scan.table_indexes();
            for index in indexes {
                if let Some(index_scan) = logical_scan.to_index_scan_if_index_covered(index) {
                    let index_scan: PlanRef = index_scan.into();
                    let that = self.clone_with_left_right(self.left(), index_scan.clone());
                    let mut new_batch_join = batch_join.clone();
                    new_batch_join.right =
                        index_scan.to_batch().expect("index scan failed to batch");

                    // Lookup covered index.
                    if let Some(lookup_join) =
                        that.to_batch_lookup_join(predicate.clone(), new_batch_join)?
                    {
                        match &result_plan {
                            None => result_plan = Some(lookup_join),
                            Some(prev_lookup_join) => {
                                // Prefer to choose lookup join with longer lookup prefix len.
                                if prev_lookup_join.lookup_prefix_len()
                                    < lookup_join.lookup_prefix_len()
                                {
                                    result_plan = Some(lookup_join)
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(result_plan)
    }

    /// Try to convert logical join into batch lookup join.
    fn to_batch_lookup_join(
        &self,
        predicate: EqJoinPredicate,
        logical_join: generic::Join<BatchPlanRef>,
    ) -> Result<Option<BatchLookupJoin>> {
        let logical_scan: &LogicalScan =
            if let Some(logical_scan) = self.core.right.as_logical_scan() {
                logical_scan
            } else {
                return Ok(None);
            };
        Self::gen_batch_lookup_join(logical_scan, predicate, logical_join, self.is_asof_join())
    }

    pub fn gen_batch_lookup_join(
        logical_scan: &LogicalScan,
        predicate: EqJoinPredicate,
        logical_join: generic::Join<BatchPlanRef>,
        is_as_of: bool,
    ) -> Result<Option<BatchLookupJoin>> {
        match logical_join.join_type {
            JoinType::Inner
            | JoinType::LeftOuter
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::AsofInner
            | JoinType::AsofLeftOuter => {}
            _ => return Ok(None),
        };

        let table = logical_scan.table();
        let output_column_ids = logical_scan.output_column_ids();

        // Verify that the right join key columns are the the prefix of the primary key and
        // also contain the distribution key.
        let order_col_ids = table.order_column_ids();
        let dist_key = table.distribution_key.clone();
        // The at least prefix of order key that contains distribution key.
        let mut dist_key_in_order_key_pos = vec![];
        for d in dist_key {
            let pos = table
                .order_column_indices()
                .position(|x| x == d)
                .expect("dist_key must in order_key");
            dist_key_in_order_key_pos.push(pos);
        }
        // The shortest prefix of order key that contains distribution key.
        //
        // If the lookup table has a singleton distribution (i.e. an empty distribution key),
        // any non-empty prefix of the order key can be used for the lookup, so we require a
        // prefix of length at least 1.
        let shortest_prefix_len = dist_key_in_order_key_pos
            .iter()
            .max()
            .map_or(1, |pos| pos + 1);

        // Reorder the join equal predicate to match the order key.
        let mut reorder_idx = Vec::with_capacity(shortest_prefix_len);
        for order_col_id in order_col_ids {
            let mut found = false;
            for (i, eq_idx) in predicate.right_eq_indexes().into_iter().enumerate() {
                if order_col_id == output_column_ids[eq_idx] {
                    reorder_idx.push(i);
                    found = true;
                    break;
                }
            }
            if !found {
                break;
            }
        }
        if reorder_idx.len() < shortest_prefix_len {
            return Ok(None);
        }
        let lookup_prefix_len = reorder_idx.len();
        let predicate = predicate.reorder(&reorder_idx);

        // Extract the predicate from logical scan. Only pure scan is supported.
        let (new_scan, scan_predicate, project_expr) = logical_scan.predicate_pull_up();
        // Construct output column to require column mapping
        let o2r = if let Some(project_expr) = project_expr {
            project_expr
                .into_iter()
                .map(|x| x.as_input_ref().unwrap().index)
                .collect_vec()
        } else {
            (0..logical_scan.output_col_idx().len()).collect_vec()
        };
        let left_schema_len = logical_join.left.schema().len();

        let mut join_predicate_rewriter = LookupJoinPredicateRewriter {
            offset: left_schema_len,
            mapping: o2r.clone(),
        };

        let new_eq_cond = predicate
            .eq_cond()
            .rewrite_expr(&mut join_predicate_rewriter);

        let mut scan_predicate_rewriter = LookupJoinScanPredicateRewriter {
            offset: left_schema_len,
        };

        let new_other_cond = predicate
            .other_cond()
            .clone()
            .rewrite_expr(&mut join_predicate_rewriter)
            .and(scan_predicate.rewrite_expr(&mut scan_predicate_rewriter));

        let new_join_on = new_eq_cond.and(new_other_cond);
        let new_predicate =
            EqJoinPredicate::create(left_schema_len, new_scan.schema().len(), new_join_on);

        // We discovered that we cannot use a lookup join after pulling up the predicate
        // from one side and simplifying the condition. Let's use some other join instead.
        if !new_predicate.has_eq() {
            return Ok(None);
        }

        // Rewrite the join output indices and all output indices referred to the old scan need to
        // rewrite.
        let new_join_output_indices = logical_join
            .output_indices
            .iter()
            .map(|&x| {
                if x < left_schema_len {
                    x
                } else {
                    o2r[x - left_schema_len] + left_schema_len
                }
            })
            .collect_vec();

        let new_scan_output_column_ids = new_scan.output_column_ids();
        let as_of = new_scan.as_of.clone();
        let new_logical_scan: LogicalScan = new_scan.into();

        // Construct a new logical join, because we have change its RHS.
        let new_logical_join = generic::Join::new_with_eq_predicate(
            logical_join.left,
            new_logical_scan.to_batch()?,
            new_predicate,
            logical_join.join_type,
            new_join_output_indices,
        );

        let asof_desc = is_as_of
            .then(|| {
                Self::get_inequality_desc_from_predicate(
                    predicate.other_cond().clone(),
                    left_schema_len,
                )
            })
            .transpose()?;

        Ok(Some(BatchLookupJoin::new(
            new_logical_join,
            table.clone(),
            new_scan_output_column_ids,
            lookup_prefix_len,
            false,
            as_of,
            asof_desc,
        )))
    }

    pub fn decompose(self) -> (PlanRef, PlanRef, Condition, JoinType, Vec<usize>) {
        self.core.decompose()
    }

    /// Fork (`streaming_broadcast_small_join_side`): whether this join of a streaming job is a
    /// cross join (its equalities between the sides all compare the same constant, see
    /// `remove_constant_equalities`) whose small side may be copied to every actor, and which side
    /// that is (`true` for the right side). Only the side whose unmatched rows the join does not
    /// output may be copied: the right side of an inner, left outer, left semi or left anti join,
    /// the left side of an inner, right outer, right semi or right anti join. Never a full outer
    /// join. The side must be small (`is_small_join_side`).
    fn broadcast_small_side(&self) -> Option<bool> {
        let ctx = self.ctx();
        let config = ctx.session_ctx().config();
        if !config.streaming_broadcast_small_join_side()
            || ctx.is_stream_prune_baseline()
            || self.should_be_temporal_join()
        {
            return None;
        }
        let max_proven_rows = config.streaming_broadcast_small_join_side_max_proven_rows();
        let max_estimated_rows = config.streaming_broadcast_small_join_side_max_estimated_rows();
        drop(config);
        let without_constants = crate::optimizer::rule::remove_constant_equalities(self)?;
        if !without_constants.eq_indexes().is_empty() {
            return None;
        }
        let small = |side: &PlanRef| {
            crate::optimizer::rule::is_small_join_side(side, max_proven_rows, max_estimated_rows)
        };
        match self.join_type() {
            JoinType::Inner => {
                if small(&self.right()) {
                    Some(true)
                } else if small(&self.left()) {
                    Some(false)
                } else {
                    None
                }
            }
            JoinType::LeftOuter | JoinType::LeftSemi | JoinType::LeftAnti => {
                small(&self.right()).then_some(true)
            }
            JoinType::RightOuter | JoinType::RightSemi | JoinType::RightAnti => {
                small(&self.left()).then_some(false)
            }
            JoinType::FullOuter
            | JoinType::AsofInner
            | JoinType::AsofLeftOuter
            | JoinType::Unspecified => None,
        }
    }

    /// Fork (`streaming_allow_cross_join`): this join of a streaming job, which has no equality
    /// between its sides and would be refused (it is neither a dynamic filter nor a temporal
    /// join), with a constant column `1` appended to each side and joined on their equality: the
    /// plan of the same join written `ON 1 = 1`. The equality is `TRUE` for every pair of rows, so
    /// the join is the same for every join type; its other conditions are kept. Sends a notice:
    /// the state of the join keeps both inputs, and it runs in one actor unless its small side is
    /// copied to every actor (`streaming_broadcast_small_join_side`).
    fn with_constant_join_key_for_stream(&self) -> Option<Self> {
        self.with_constant_join_key_for_stream_unless(true)
    }

    /// See [`Self::with_constant_join_key_for_stream`]; with `keep_dynamic_filter` false, also a
    /// join that looks like a dynamic filter before the rewrite of its inputs (see the end of
    /// `logical_rewrite_for_stream`).
    fn with_constant_join_key_for_stream_unless(&self, keep_dynamic_filter: bool) -> Option<Self> {
        use crate::optimizer::plan_node::LogicalProject;

        let ctx = self.ctx();
        if !ctx.session_ctx().config().streaming_allow_cross_join()
            || !self.eq_indexes().is_empty()
            || self.should_be_temporal_join()
            || matches!(
                self.join_type(),
                JoinType::AsofInner | JoinType::AsofLeftOuter | JoinType::Unspecified
            )
            || self
                .on()
                .conjunctions
                .iter()
                .any(|cond| cond.count_nows() > 0)
            || (keep_dynamic_filter && self.dynamic_filter_candidate(self.on()).is_some())
        {
            return None;
        }
        let (left, right, on, join_type, output_indices) = self.clone().decompose();
        let left_len = left.schema().len();
        let right_len = right.schema().len();
        // An uncorrelated semi or anti join (its condition reads no column of the side it tests):
        // that side is replaced by a gate of at most one row, which tells whether it has rows.
        if let Some(gated) = self.with_existence_gate_if_uncorrelated() {
            gated.warn_cross_join(true);
            return Some(gated);
        }
        let with_one = |side: PlanRef| -> PlanRef {
            let mut exprs: Vec<ExprImpl> = (0..side.schema().len())
                .map(|column| InputRef::new(column, side.schema()[column].data_type()).into())
                .collect();
            exprs.push(ExprImpl::literal_int(1));
            LogicalProject::new(side, exprs).into()
        };
        let (mut on, output_indices) =
            shift_for_appended_columns(on, output_indices, join_type, left_len, right_len);
        on.conjunctions.push(
            crate::expr::FunctionCall::new(
                ExprType::Equal,
                vec![
                    InputRef::new(left_len, DataType::Int32).into(),
                    InputRef::new(left_len + 1 + right_len, DataType::Int32).into(),
                ],
            )
            .ok()?
            .into(),
        );
        let keyed = Self::with_output_indices(
            with_one(left),
            with_one(right),
            join_type,
            on,
            output_indices,
        );
        keyed.warn_cross_join(false);
        Some(keyed)
    }

    /// Fork (`streaming_broadcast_small_join_side`): this semi or anti join of a streaming job with
    /// an existence gate (see [`Self::with_existence_gate_if_uncorrelated`]) when its equalities
    /// all compare the same constant on both sides (`WHERE EXISTS (SELECT 1 FROM t WHERE t.v =
    /// o.one)` with `1 AS one` on the outer side and `t.v = 1` below), the rest of its condition
    /// reads the outer side only, and the gate is copied to every actor. Planned as it is, such a
    /// join is a hash join on the constant: every outer row goes to one actor, and its state holds
    /// every row of `t`. A semi or anti join without any equality is the case of
    /// `streaming_allow_cross_join` (see [`Self::with_constant_join_key_for_stream`]).
    fn with_existence_gate_for_broadcast(&self) -> Option<Self> {
        let ctx = self.ctx();
        if !ctx
            .session_ctx()
            .config()
            .streaming_broadcast_small_join_side()
            || ctx.is_stream_prune_baseline()
            || self.eq_indexes().is_empty()
            || self.should_be_temporal_join()
            || self
                .on()
                .conjunctions
                .iter()
                .any(|cond| cond.count_nows() > 0)
        {
            return None;
        }
        let gated = self.with_existence_gate_if_uncorrelated()?;
        gated.broadcast_small_side().is_some().then_some(gated)
    }

    /// Fork (`streaming_allow_cross_join`): the notice sent when a join without equality is
    /// planned on a constant key (`self`, the keyed join): its state and the actors it runs in.
    fn warn_cross_join(&self, gated: bool) {
        let join_type = self.join_type();
        let how = match self.broadcast_small_side() {
            Some(true) => "its right side, small, is copied to every actor",
            Some(false) => "its left side, small, is copied to every actor",
            None => {
                "it runs in a single actor (no side may be copied to every actor with \
                 streaming_broadcast_small_join_side)"
            }
        };
        let message = if gated {
            format!(
                "The streaming job contains an uncorrelated {join_type:?} join (EXISTS or NOT \
                 EXISTS without reference to the outer row), planned as a join on a constant key \
                 with a one-row gate that tells whether the subquery has rows: its state keeps \
                 the outer rows, and {how}."
            )
        } else {
            format!(
                "The streaming job contains a {join_type:?} join without equality between its \
                 sides (a cross join), planned as a join on a constant key: its state keeps both \
                 inputs, and {how}."
            )
        };
        self.ctx().warn_to_user(message);
    }

    /// Fork (`streaming_allow_cross_join`, `streaming_broadcast_small_join_side`,
    /// `batch_broadcast_cross_join`): this join with an existence gate (see
    /// [`Self::with_existence_gate`]) when it is a semi or anti join without equality whose
    /// condition reads no column of the side it tests, else `None`.
    ///
    /// The equalities whose operands hold the same non-`NULL` constant in every row of their sides
    /// (see `remove_constant_equalities`) are `TRUE` for every pair of rows and are removed first:
    /// `l.one = t.v` with `1 AS one` on the outer side and `t` filtered by `t.v = 1` (an `EXISTS`
    /// whose correlation is fixed to a constant on both sides) is uncorrelated too. Any other
    /// equality keeps the join as it is.
    pub(crate) fn with_existence_gate_if_uncorrelated(&self) -> Option<Self> {
        let tested_right = match self.join_type() {
            JoinType::LeftSemi | JoinType::LeftAnti => true,
            JoinType::RightSemi | JoinType::RightAnti => false,
            _ => return None,
        };
        let without_constants;
        let join = if self.eq_indexes().is_empty() {
            self
        } else {
            without_constants = crate::optimizer::rule::remove_constant_equalities(self)?;
            if !without_constants.eq_indexes().is_empty() {
                return None;
            }
            &without_constants
        };
        let left_len = join.left().schema().len();
        let right_len = join.right().schema().len();
        let tested = if tested_right {
            left_len..left_len + right_len
        } else {
            0..left_len
        };
        let uncorrelated = join
            .on()
            .collect_input_refs(left_len + right_len)
            .ones()
            .all(|column| !tested.contains(&column));
        if !uncorrelated {
            return None;
        }
        // A side of at most one row (a gate among others) is its own gate: none is added, which
        // also keeps the rewrite from applying to its own result.
        let tested_side = if tested_right {
            join.right()
        } else {
            join.left()
        };
        if crate::optimizer::rule::row_bound::row_count_upper_bound(&tested_side)
            .is_some_and(|rows| rows <= 1)
        {
            return None;
        }
        let (left, right, on, join_type, output_indices) = join.clone().decompose();
        Some(Self::with_existence_gate(
            left,
            right,
            on,
            join_type,
            output_indices,
            tested_right,
        ))
    }

    /// Fork (`streaming_allow_cross_join`): an uncorrelated semi or anti join, whose condition
    /// reads no column of the side it tests (`WHERE [NOT] EXISTS (SELECT ... FROM t)`), joined
    /// with a gate instead of that side: the gate is `SELECT 1 FROM (SELECT count(*) AS c FROM t)
    /// WHERE c > 0`, one row when `t` has rows, none when it is empty. The other side gets a
    /// constant column `1` and the join is on the equality of the two constants, with its
    /// condition unchanged. The join keeps the same rows: a row of the other side has a match in
    /// `t` (its condition holds and `t` has rows) exactly when it has one in the gate.
    ///
    /// The gate holds no row of `t` (the count is a value), changes only when `t` becomes empty or
    /// non-empty (the projection of the constant drops the updates of the count, see
    /// `Project::likely_produces_noop_updates`), and has at most one row and an empty stream key:
    /// `streaming_broadcast_small_join_side` copies it to every actor and keys the join by the
    /// other side alone. The join still keeps the rows of the other side, which it emits or
    /// retracts when the gate changes.
    fn with_existence_gate(
        left: PlanRef,
        right: PlanRef,
        on: Condition,
        join_type: JoinType,
        output_indices: Vec<usize>,
        tested_right: bool,
    ) -> Self {
        use crate::optimizer::plan_node::LogicalProject;
        use crate::optimizer::plan_node::generic::{Agg, PlanAggCall};

        let gate = |tested: PlanRef| -> PlanRef {
            let count: PlanRef =
                Agg::new(vec![PlanAggCall::count_star()], Vec::new().into(), tested).into();
            let non_empty = LogicalFilter::create_with_expr(
                count,
                crate::expr::FunctionCall::new_unchecked(
                    ExprType::GreaterThan,
                    vec![
                        InputRef::new(0, DataType::Int64).into(),
                        ExprImpl::literal_bigint(0),
                    ],
                    DataType::Boolean,
                )
                .into(),
            );
            LogicalProject::new(non_empty, vec![ExprImpl::literal_int(1)]).into()
        };
        let with_one = |side: PlanRef| -> PlanRef {
            let mut exprs: Vec<ExprImpl> = (0..side.schema().len())
                .map(|column| InputRef::new(column, side.schema()[column].data_type()).into())
                .collect();
            exprs.push(ExprImpl::literal_int(1));
            LogicalProject::new(side, exprs).into()
        };
        let left_len = left.schema().len();
        let right_len = right.schema().len();
        let (new_left, new_right, mut on) = if tested_right {
            // The condition reads the left side only, whose columns keep their index.
            (with_one(left), gate(right), on)
        } else {
            // The condition reads the right side only, whose columns move to after the gate.
            let mut mapping = ColIndexMapping::new(
                (0..left_len + right_len)
                    .map(|column| (column >= left_len).then(|| column - left_len + 1))
                    .collect(),
                1 + right_len + 1,
            );
            (gate(left), with_one(right), on.rewrite_expr(&mut mapping))
        };
        let (gate_index, one_index) = if tested_right {
            (left_len + 1, left_len)
        } else {
            (0, 1 + right_len)
        };
        on.conjunctions.push(
            crate::expr::FunctionCall::new_unchecked(
                ExprType::Equal,
                vec![
                    InputRef::new(one_index, DataType::Int32).into(),
                    InputRef::new(gate_index, DataType::Int32).into(),
                ],
                DataType::Boolean,
            )
            .into(),
        );
        // The output of a semi or anti join holds the columns of its kept side, at their index.
        Self::with_output_indices(new_left, new_right, join_type, on, output_indices)
    }

    /// Fork (`streaming_broadcast_small_join_side`): this cross join, whose inputs are rewritten
    /// for streaming, joined on a salt instead of its equalities on a constant (see
    /// [`generic::BroadcastSalt`]):
    ///
    /// - the large side gets a last column `rw_vnode(n, <its stream key>)::bigint`, with `n` the
    ///   number of virtual nodes of the job (`streaming_max_parallelism`);
    /// - the small side is copied `n` times (`ProjectSet` of `generate_series(0, n - 1)`) and gets
    ///   the `projected_row_id` of the copy, `0..n`, as its last column;
    /// - the condition is the one of the join without its equalities on a constant (always `TRUE`)
    ///   and with `salt = projected_row_id`.
    ///
    /// `None` if the join is not a cross join any more, or the large side has an empty stream key
    /// (at most one row: nothing to spread).
    fn with_broadcast_salt(&self, small_side_is_right: bool) -> Option<Self> {
        use crate::expr::{FunctionCall, TableFunction, TableFunctionType};
        use crate::optimizer::plan_node::{LogicalProject, LogicalProjectSet};

        let without_constants = crate::optimizer::rule::remove_constant_equalities(self)?;
        if !without_constants.eq_indexes().is_empty() {
            return None;
        }
        let (left, right, on, join_type, output_indices) = without_constants.decompose();
        let left_len = left.schema().len();
        let right_len = right.schema().len();
        let (large, small) = if small_side_is_right {
            (left, right)
        } else {
            (right, left)
        };
        let large_key = large.stream_key()?.to_vec();
        if large_key.is_empty() {
            return None;
        }
        let copies = self
            .ctx()
            .session_ctx()
            .config()
            .streaming_max_parallelism();
        let copies = i32::try_from(copies).ok()?;

        // The large side and its salt.
        let large_len = large.schema().len();
        let mut salt_args = vec![ExprImpl::literal_int(copies)];
        salt_args.extend(
            large_key
                .iter()
                .map(|&column| InputRef::new(column, large.schema()[column].data_type()).into()),
        );
        let salt: ExprImpl = FunctionCall::new(ExprType::VnodeUser, salt_args)
            .ok()?
            .into();
        let salt = salt.cast_implicit(&DataType::Int64).ok()?;
        let mut exprs: Vec<ExprImpl> = (0..large_len)
            .map(|column| InputRef::new(column, large.schema()[column].data_type()).into())
            .collect();
        exprs.push(salt);
        let large_salted: PlanRef = LogicalProject::new(large, exprs).into();

        // The copies of the small side, with the `projected_row_id` of the copy last.
        let small_len = small.schema().len();
        let single_key = crate::optimizer::rule::has_single_stream_key(&small);
        let mut select_list: Vec<ExprImpl> = (0..small_len)
            .map(|column| InputRef::new(column, small.schema()[column].data_type()).into())
            .collect();
        let series = TableFunction::new(
            TableFunctionType::GenerateSeries,
            vec![
                ExprImpl::literal_bigint(0),
                ExprImpl::literal_bigint(i64::from(copies) - 1),
            ],
        )
        .ok()?;
        select_list.push(series.into());
        let project_set: PlanRef = LogicalProjectSet::new(small.clone(), select_list).into();
        // The first column of a `ProjectSet` is its `projected_row_id`.
        let mut exprs: Vec<ExprImpl> = (0..small_len)
            .map(|column| InputRef::new(column + 1, small.schema()[column].data_type()).into())
            .collect();
        exprs.push(InputRef::new(0, DataType::Int64).into());
        let small_copied: PlanRef = LogicalProject::new(project_set, exprs).into();

        let (mut on, output_indices) =
            shift_for_appended_columns(on, output_indices, join_type, left_len, right_len);
        let (salt_index, copy_index) = if small_side_is_right {
            (left_len, left_len + 1 + right_len)
        } else {
            (left_len + 1 + right_len, left_len)
        };
        on.conjunctions.push(
            FunctionCall::new(
                ExprType::Equal,
                vec![
                    InputRef::new(salt_index, DataType::Int64).into(),
                    InputRef::new(copy_index, DataType::Int64).into(),
                ],
            )
            .ok()?
            .into(),
        );
        let (new_left, new_right) = if small_side_is_right {
            (large_salted, small_copied)
        } else {
            (small_copied, large_salted)
        };
        let mut core = generic::Join::new(new_left, new_right, on, join_type, output_indices);
        core.broadcast_salt = Some(generic::BroadcastSalt {
            small_side_is_right,
            small_side_single_key: single_key,
        });
        Some(Self::with_core(core))
    }

    fn dynamic_filter_candidate(&self, predicate: &Condition) -> Option<(usize, PbType)> {
        // Dynamic filter only supports `Inner`/`LeftSemi`.
        if !matches!(self.join_type(), JoinType::Inner | JoinType::LeftSemi) {
            return None;
        }

        // Dynamic filter requires right side to be a scalar with one column.
        if !self.right().max_one_row() || self.right().schema().len() != 1 {
            return None;
        }

        // Dynamic filter only supports a single comparison predicate.
        if predicate.conjunctions.len() > 1 {
            return None;
        }
        let expr: ExprImpl = predicate.clone().into();
        let (left_ref, comparator, right_ref) = expr.as_comparison_cond()?;

        // Comparison must cross inputs: left input ref vs right scalar input ref.
        let left_len = self.left().schema().len();
        let condition_cross_inputs = left_ref.index < left_len && right_ref.index == left_len;
        if !condition_cross_inputs {
            return None;
        }

        // Comparison keys must be type aligned.
        if self.left().schema().fields()[left_ref.index].data_type
            != self.right().schema().fields()[0].data_type
        {
            return None;
        }

        // Dynamic filter output can only come from the left side.
        if !self.output_indices().iter().all(|i| *i < left_len) {
            return None;
        }

        Some((left_ref.index, comparator))
    }

    /// Check whether this join can be treated as a temporal filter for locality optimization.
    ///
    /// This is intentionally stricter than dynamic filter:
    /// - right side must be a `LogicalNow`,
    /// - and all dynamic filter preconditions must hold.
    fn temporal_filter_candidate(&self) -> bool {
        self.right().as_logical_now().is_some()
            && self.dynamic_filter_candidate(self.on()).is_some()
    }

    /// `locality_backfill_through_joins`: whether the output of this join has the locality of the
    /// output `columns` once `logical_rewrite_for_stream` has enforced the locality of the join
    /// key on its inputs (on the left input only for a temporal join, whose right side is looked
    /// up and never drives the output).
    ///
    /// The inputs are distributed by the whole join key and deliver their rows vnode by vnode in
    /// the order of the join key, so the join emits its rows in that order too: when the left rows
    /// of a key value arrive, and when the right ones do. The consumer that asks for `columns`
    /// keeps its state in the order of `columns`: the join gives it the same locality as a
    /// locality provider when `columns` start with the join key, column by column in the order of
    /// the key. Columns after the key only refine the groups inside a run of one key value. A
    /// strict part of a multi-column key is not enough (the rows of one of its values are spread
    /// over every vnode), nor are columns that only determine the key (a unique key of a side):
    /// their groups are contiguous but arrive in the order of the join key, not in their own
    /// order, and the consumer then writes its state at random (measured slower than with a
    /// provider).
    ///
    /// A column gives a key column when it is that column, the key column of the other side (both
    /// are equal on the matched rows), or a column of the same side equal to it (each determines
    /// the other, e.g. made equal by a join below). A row whose side is padded with `NULL`s is
    /// ordered by the columns of its other side alone: they must start with the key, or be absent
    /// from `columns` (all the padded rows then fall into one group).
    fn provides_join_key_locality(&self, columns: &[usize]) -> bool {
        #[derive(Clone, Copy)]
        enum Side {
            Left(usize),
            Right(usize),
        }

        let eq_indexes = self.eq_indexes();
        if columns.is_empty() || eq_indexes.is_empty() {
            return false;
        }
        let o2i = self.core.o2i_col_mapping();
        let i2l = self.core.i2l_col_mapping();
        let i2r = self.core.i2r_col_mapping();
        let mut cols = vec![];
        for &col in columns {
            let Some(internal) = o2i.try_map(col) else {
                return false;
            };
            if let Some(left_col) = i2l.try_map(internal) {
                cols.push(Side::Left(left_col));
            } else if let Some(right_col) = i2r.try_map(internal) {
                cols.push(Side::Right(right_col));
            } else {
                return false;
            }
        }

        // Whether two columns of one side are equal: the same column, two constant columns, or
        // columns made equal below (see `columns_equal`). Two columns that only determine each
        // other are not equal (a key and an injective function of it, two unique keys).
        let equal_in = |side: &PlanRef| {
            let len = side.schema().len();
            let side = side.clone();
            let fd = side.functional_dependency().clone();
            move |a: usize, b: usize| {
                let mut both = FixedBitSet::with_capacity(len);
                both.insert(a);
                both.insert(b);
                a == b
                    || fd.is_determined_by(&FixedBitSet::with_capacity(len), &both)
                    || columns_equal(&side, a, b)
            }
        };
        let left_equal = equal_in(&self.left());
        let right_equal = equal_in(&self.right());
        // Whether `cols` start with the join key, taking key columns from the allowed sides.
        let starts_with_key = |cols: &[Side], use_left: bool, use_right: bool| {
            cols.len() >= eq_indexes.len()
                && eq_indexes
                    .iter()
                    .zip_eq_fast(&cols[..eq_indexes.len()])
                    .all(|(&(l, r), col)| match *col {
                        Side::Left(c) => use_left && left_equal(c, l),
                        Side::Right(c) => use_right && right_equal(c, r),
                    })
        };
        let left_only = cols
            .iter()
            .filter(|col| matches!(col, Side::Left(_)))
            .copied()
            .collect_vec();
        let right_only = cols
            .iter()
            .filter(|col| matches!(col, Side::Right(_)))
            .copied()
            .collect_vec();
        let matched_rows = starts_with_key(&cols, true, true);
        // Rows whose right side is padded with `NULL`s, and those whose left side is.
        let right_padded_rows = left_only.is_empty() || starts_with_key(&left_only, true, false);
        let left_padded_rows = right_only.is_empty() || starts_with_key(&right_only, false, true);
        match self.join_type() {
            JoinType::Inner | JoinType::AsofInner => matched_rows,
            JoinType::LeftOuter | JoinType::AsofLeftOuter => matched_rows && right_padded_rows,
            JoinType::RightOuter => matched_rows && left_padded_rows,
            JoinType::FullOuter => matched_rows && right_padded_rows && left_padded_rows,
            JoinType::LeftSemi | JoinType::LeftAnti => starts_with_key(&cols, true, false),
            JoinType::RightSemi | JoinType::RightAnti => starts_with_key(&cols, false, true),
            JoinType::Unspecified => false,
        }
    }
}

/// Whether two output columns of a logical plan hold the same value in every row: the same column
/// through projections, shares, filters, top-n, dedup, over windows and the group key of an
/// aggregation; an equality of a filter, or of the condition of an inner join between its sides;
/// equal in every branch of a union.
fn columns_equal(plan: &PlanRef, a: usize, b: usize) -> bool {
    if a == b {
        return true;
    }
    let is_eq = |expr: &ExprImpl, a: usize, b: usize| {
        expr.as_eq_cond().is_some_and(|(x, y)| {
            (x.index() == a && y.index() == b) || (x.index() == b && y.index() == a)
        })
    };
    if let Some(project) = plan.as_logical_project() {
        let exprs = project.exprs();
        return match (exprs[a].as_input_ref(), exprs[b].as_input_ref()) {
            (Some(x), Some(y)) => columns_equal(&project.input(), x.index(), y.index()),
            _ => false,
        };
    }
    if let Some(filter) = plan.as_logical_filter() {
        return filter
            .predicate()
            .conjunctions
            .iter()
            .any(|conjunct| is_eq(conjunct, a, b))
            || columns_equal(&filter.input(), a, b);
    }
    if let Some(agg) = plan.as_logical_agg() {
        let group_key: Vec<usize> = agg.group_key().indices().collect();
        return match (group_key.get(a), group_key.get(b)) {
            (Some(&x), Some(&y)) => columns_equal(&agg.input(), x, y),
            _ => false,
        };
    }
    if let Some(join) = plan.as_logical_join() {
        let core = join.core();
        let o2i = core.o2i_col_mapping();
        let (Some(x), Some(y)) = (o2i.try_map(a), o2i.try_map(b)) else {
            return false;
        };
        let (i2l, i2r) = (core.i2l_col_mapping(), core.i2r_col_mapping());
        let inner = join.join_type() == JoinType::Inner;
        let left_kept = matches!(
            join.join_type(),
            JoinType::Inner | JoinType::LeftOuter | JoinType::LeftSemi | JoinType::LeftAnti
        );
        let right_kept = matches!(
            join.join_type(),
            JoinType::Inner | JoinType::RightOuter | JoinType::RightSemi | JoinType::RightAnti
        );
        if inner && join.on().conjunctions.iter().any(|c| is_eq(c, x, y)) {
            return true;
        }
        if left_kept && let (Some(l1), Some(l2)) = (i2l.try_map(x), i2l.try_map(y)) {
            return columns_equal(&join.left(), l1, l2);
        }
        if right_kept && let (Some(r1), Some(r2)) = (i2r.try_map(x), i2r.try_map(y)) {
            return columns_equal(&join.right(), r1, r2);
        }
        return false;
    }
    if plan.as_logical_union().is_some() {
        return plan.inputs().iter().all(|input| columns_equal(input, a, b));
    }
    if plan.as_logical_share().is_some()
        || plan.as_logical_top_n().is_some()
        || plan.as_logical_limit().is_some()
        || plan.as_logical_dedup().is_some()
        || plan.as_logical_locality_provider().is_some()
        || (plan.as_logical_over_window().is_some() && a.max(b) < plan.inputs()[0].schema().len())
    {
        return columns_equal(&plan.inputs()[0], a, b);
    }
    false
}

/// Fork: the condition and the output indices of a join once one column is appended to each of its
/// sides (a column of the right side moves by one). The output of a semi or anti join only holds
/// the columns of one side, at their index: it does not move.
fn shift_for_appended_columns(
    on: Condition,
    output_indices: Vec<usize>,
    join_type: JoinType,
    left_len: usize,
    right_len: usize,
) -> (Condition, Vec<usize>) {
    let shift = |column: usize| {
        if column < left_len {
            column
        } else {
            column + 1
        }
    };
    let mut mapping = ColIndexMapping::new(
        (0..left_len + right_len)
            .map(|column| Some(shift(column)))
            .collect(),
        left_len + right_len + 2,
    );
    let on = on.rewrite_expr(&mut mapping);
    let output_indices = match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightSemi | JoinType::RightAnti => {
            output_indices
        }
        _ => output_indices.into_iter().map(shift).collect(),
    };
    (on, output_indices)
}

impl PlanTreeNodeBinary<Logical> for LogicalJoin {
    fn left(&self) -> PlanRef {
        self.core.left.clone()
    }

    fn right(&self) -> PlanRef {
        self.core.right.clone()
    }

    fn clone_with_left_right(&self, left: PlanRef, right: PlanRef) -> Self {
        Self::with_core(generic::Join {
            left,
            right,
            ..self.core.clone()
        })
    }

    fn rewrite_with_left_right(
        &self,
        left: PlanRef,
        left_col_change: ColIndexMapping,
        right: PlanRef,
        right_col_change: ColIndexMapping,
    ) -> (Self, ColIndexMapping) {
        let (new_on, new_output_indices) = {
            let (mut map, _) = left_col_change.clone().into_parts();
            let (mut right_map, _) = right_col_change.clone().into_parts();
            for i in right_map.iter_mut().flatten() {
                *i += left.schema().len();
            }
            map.append(&mut right_map);
            let mut mapping = ColIndexMapping::new(map, left.schema().len() + right.schema().len());

            let new_output_indices = self
                .output_indices()
                .iter()
                .map(|&i| mapping.map(i))
                .collect::<Vec<_>>();
            let new_on = self.on().clone().rewrite_expr(&mut mapping);
            (new_on, new_output_indices)
        };

        let join = Self::with_output_indices(
            left,
            right,
            self.join_type(),
            new_on,
            new_output_indices.clone(),
        );

        let new_i2o = ColIndexMapping::with_remaining_columns(
            &new_output_indices,
            join.internal_column_num(),
        );

        let old_o2i = self.core.o2i_col_mapping();

        let old_o2l = old_o2i
            .composite(&self.core.i2l_col_mapping())
            .composite(&left_col_change);
        let old_o2r = old_o2i
            .composite(&self.core.i2r_col_mapping())
            .composite(&right_col_change);
        let new_l2o = join.core.l2i_col_mapping().composite(&new_i2o);
        let new_r2o = join.core.r2i_col_mapping().composite(&new_i2o);

        let out_col_change = old_o2l
            .composite(&new_l2o)
            .union(&old_o2r.composite(&new_r2o));
        (join, out_col_change)
    }
}

impl_plan_tree_node_for_binary! { Logical, LogicalJoin }

impl ColPrunable for LogicalJoin {
    fn prune_col(&self, required_cols: &[usize], ctx: &mut ColumnPruningContext) -> PlanRef {
        // make `required_cols` point to internal table instead of output schema.
        let required_cols = required_cols
            .iter()
            .map(|i| self.output_indices()[*i])
            .collect_vec();
        let left_len = self.left().schema().fields.len();

        let total_len = self.left().schema().len() + self.right().schema().len();
        let mut resized_required_cols = FixedBitSet::with_capacity(total_len);

        required_cols.iter().for_each(|&i| {
            if self.is_right_join() {
                resized_required_cols.insert(left_len + i);
            } else {
                resized_required_cols.insert(i);
            }
        });

        // add those columns which are required in the join condition to
        // to those that are required in the output
        let mut visitor = CollectInputRef::new(resized_required_cols);
        self.on().visit_expr(&mut visitor);
        let left_right_required_cols = FixedBitSet::from(visitor).ones().collect_vec();

        let mut left_required_cols = Vec::new();
        let mut right_required_cols = Vec::new();
        left_right_required_cols.iter().for_each(|&i| {
            if i < left_len {
                left_required_cols.push(i);
            } else {
                right_required_cols.push(i - left_len);
            }
        });

        let mut on = self.on().clone();
        let mut mapping =
            ColIndexMapping::with_remaining_columns(&left_right_required_cols, total_len);
        on = on.rewrite_expr(&mut mapping);

        let new_output_indices = {
            let required_inputs_in_output = if self.is_left_join() {
                &left_required_cols
            } else if self.is_right_join() {
                &right_required_cols
            } else {
                &left_right_required_cols
            };

            let mapping =
                ColIndexMapping::with_remaining_columns(required_inputs_in_output, total_len);
            required_cols.iter().map(|&i| mapping.map(i)).collect_vec()
        };

        LogicalJoin::with_output_indices(
            self.left().prune_col(&left_required_cols, ctx),
            self.right().prune_col(&right_required_cols, ctx),
            self.join_type(),
            on,
            new_output_indices,
        )
        .into()
    }
}

impl ExprRewritable<Logical> for LogicalJoin {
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

impl ExprVisitable for LogicalJoin {
    fn visit_exprs(&self, v: &mut dyn ExprVisitor) {
        self.core.visit_exprs(v);
    }
}

/// We are trying to derive a predicate to apply to the other side of a join if all
/// the `InputRef`s in the predicate are eq condition columns, and can hence be substituted
/// with the corresponding eq condition columns of the other side.
///
/// Strategy:
/// 1. If the function is pure except for any `InputRef` (which may refer to impure computation),
///    then we proceed. Else abort.
/// 2. Then, we collect `InputRef`s in the conjunction.
/// 3. If they are all columns in the given side of join eq condition, then we proceed. Else abort.
/// 4. We then rewrite the `ExprImpl`, by replacing `InputRef` column indices with the equivalent in
///    the other side.
///
/// Two equal values are not always indistinguishable: `1.0 = 1.00` for `numeric` but their texts
/// differ, `-0.0 = 0.0` for floats, `'1 day' = '24 hours'` for intervals. The predicate must give
/// the same result on both sides of the equalities, see [`respects_column_equality`].
///
/// # Arguments
///
/// Suppose we derive a predicate from the left side to be pushed to the right side.
/// * `expr`: An expr from the left side.
/// * `col_num`: The number of columns in the left side.
fn derive_predicate_from_eq_condition(
    expr: &ExprImpl,
    eq_condition: &EqJoinPredicate,
    col_num: usize,
    expr_is_left: bool,
) -> Option<ExprImpl> {
    if expr.is_impure() || !respects_column_equality(expr) {
        return None;
    }
    let eq_indices = eq_condition
        .eq_indexes_typed()
        .iter()
        .filter_map(|(l, r)| {
            if l.return_type() != r.return_type() {
                None
            } else if expr_is_left {
                Some(l.index())
            } else {
                Some(r.index())
            }
        })
        .collect_vec();
    if expr
        .collect_input_refs(col_num)
        .ones()
        .any(|index| !eq_indices.contains(&index))
    {
        // expr contains an InputRef not in eq_condition
        return None;
    }
    // The function is pure except for `InputRef` and all `InputRef`s are `eq_condition` indices.
    // Hence, we can substitute those `InputRef`s with indices from the other side.
    let other_side_mapping = if expr_is_left {
        eq_condition.eq_indexes_typed().into_iter().collect()
    } else {
        eq_condition
            .eq_indexes_typed()
            .into_iter()
            .map(|(x, y)| (y, x))
            .collect()
    };
    struct InputRefsRewriter {
        mapping: HashMap<InputRef, InputRef>,
    }
    impl ExprRewriter for InputRefsRewriter {
        fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
            self.mapping[&input_ref].clone().into()
        }
    }
    Some(
        InputRefsRewriter {
            mapping: other_side_mapping,
        }
        .rewrite_expr(expr.clone()),
    )
}

/// Whether two equal values of this type are indistinguishable: any expression gives the same
/// result for both. Integers, booleans, strings and byte strings (compared byte by byte), dates,
/// times and timestamps (one representation per instant, the time zone of `timestamptz` only
/// changes its text, the same way for both). Not `numeric` (`1.0 = 1.00`), floats (`-0.0 = 0.0`),
/// `interval` (`'1 day' = '24 hours'`), `jsonb` (the numbers `1` and `1.0`), nor the composite
/// types, whose fields may be of these types.
fn equal_values_are_identical(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int256
            | DataType::Serial
            | DataType::Varchar
            | DataType::Bytea
            | DataType::Date
            | DataType::Time
            | DataType::Timestamp
            | DataType::Timestamptz
    )
}

/// Whether the order of this type agrees with its equality, so that two equal values compare the
/// same way with any value, though they may differ otherwise: `numeric`, floats (`NaN` equals
/// `NaN` and is greater than any number) and `interval` (compared by their length).
fn order_agrees_with_equality(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal | DataType::Float32 | DataType::Float64 | DataType::Interval
    )
}

/// Whether `expr` gives the same result for any two rows whose columns are pairwise equal, so that
/// a predicate on one side of the equalities of a join holds on the other side too. A column of a
/// type whose equal values are identical can be used in any way; any column can be tested for
/// `NULL`; a column of a type whose order agrees with its equality can be compared with values
/// that do not depend on any column. Anything else, such as `x::varchar = '1.0'` on a `numeric`,
/// does not respect the equality. Shared with `TransitivePredicateRule`.
pub(crate) fn respects_column_equality(expr: &ExprImpl) -> bool {
    let ordered_column = |expr: &ExprImpl| {
        expr.as_input_ref()
            .is_some_and(|input_ref| order_agrees_with_equality(&input_ref.return_type()))
    };
    match expr {
        ExprImpl::InputRef(input_ref) => equal_values_are_identical(&input_ref.return_type()),
        ExprImpl::FunctionCall(call) => {
            let inputs = call.inputs();
            let compared = match call.func_type() {
                ExprType::IsNull | ExprType::IsNotNull => {
                    inputs.len() == 1 && inputs[0].as_input_ref().is_some()
                }
                ExprType::Equal
                | ExprType::NotEqual
                | ExprType::LessThan
                | ExprType::LessThanOrEqual
                | ExprType::GreaterThan
                | ExprType::GreaterThanOrEqual
                | ExprType::IsDistinctFrom
                | ExprType::IsNotDistinctFrom => {
                    inputs.len() == 2
                        && ((ordered_column(&inputs[0]) && !inputs[1].has_input_ref())
                            || (ordered_column(&inputs[1]) && !inputs[0].has_input_ref()))
                }
                ExprType::In => {
                    !inputs.is_empty()
                        && ordered_column(&inputs[0])
                        && inputs[1..].iter().all(|input| !input.has_input_ref())
                }
                _ => false,
            };
            compared || inputs.iter().all(respects_column_equality)
        }
        _ => {
            struct AllIdentical(bool);
            impl ExprVisitor for AllIdentical {
                fn visit_input_ref(&mut self, input_ref: &InputRef) {
                    self.0 &= equal_values_are_identical(&input_ref.return_type());
                }
            }
            let mut visitor = AllIdentical(true);
            visitor.visit_expr(expr);
            visitor.0
        }
    }
}

/// Rewrite the join predicate and all columns referred to the scan side need to rewrite.
struct LookupJoinPredicateRewriter {
    offset: usize,
    mapping: Vec<usize>,
}
impl ExprRewriter for LookupJoinPredicateRewriter {
    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        if input_ref.index() < self.offset {
            input_ref.into()
        } else {
            InputRef::new(
                self.mapping[input_ref.index() - self.offset] + self.offset,
                input_ref.return_type(),
            )
            .into()
        }
    }
}

/// Rewrite the scan predicate so we can add it to the join predicate.
struct LookupJoinScanPredicateRewriter {
    offset: usize,
}
impl ExprRewriter for LookupJoinScanPredicateRewriter {
    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        InputRef::new(input_ref.index() + self.offset, input_ref.return_type()).into()
    }
}

impl PredicatePushdown for LogicalJoin {
    /// Pushes predicates above and within a join node into the join node and/or its children nodes.
    ///
    /// # Which predicates can be pushed
    ///
    /// For inner join, we can do all kinds of pushdown.
    ///
    /// For left/right semi join, we can push filter to left/right and on-clause,
    /// and push on-clause to left/right.
    ///
    /// For left/right anti join, we can push filter to left/right, but on-clause can not be pushed
    ///
    /// ## Outer Join
    ///
    /// Preserved Row table
    /// : The table in an Outer Join that must return all rows.
    ///
    /// Null Supplying table
    /// : This is the table that has nulls filled in for its columns in unmatched rows.
    ///
    /// |                          | Preserved Row table | Null Supplying table |
    /// |--------------------------|---------------------|----------------------|
    /// | Join predicate (on)      | Not Pushed          | Pushed               |
    /// | Where predicate (filter) | Pushed              | Not Pushed           |
    fn predicate_pushdown(
        &self,
        predicate: Condition,
        ctx: &mut PredicatePushdownContext,
    ) -> PlanRef {
        let left_col_num = self.left().schema().len();
        let right_col_num = self.right().schema().len();
        // The internal columns of a right semi or anti join are its right columns alone, numbered
        // from 0, while the functions below split a predicate over the left columns followed by
        // the right ones: shift its columns after the left ones (and back at the end).
        let right_only_offset = match self.join_type() {
            JoinType::RightSemi | JoinType::RightAnti => left_col_num,
            _ => 0,
        };

        // rewrite output col referencing indices as internal cols
        let mut predicate = {
            let mut mapping = ColIndexMapping::new(
                self.output_indices()
                    .iter()
                    .map(|i| Some(i + right_only_offset))
                    .collect(),
                self.core.internal_column_num() + right_only_offset,
            );
            predicate.rewrite_expr(&mut mapping)
        };
        let join_type = LogicalJoin::simplify_outer(&predicate, left_col_num, self.join_type());

        let push_down_temporal_predicate = self.temporal_join_on().is_none();

        let (left_from_filter, right_from_filter, on) = push_down_into_join(
            &mut predicate,
            left_col_num,
            right_col_num,
            join_type,
            push_down_temporal_predicate,
        );

        let mut new_on = self.on().clone().and(on);
        let (left_from_on, right_from_on) = push_down_join_condition(
            &mut new_on,
            left_col_num,
            right_col_num,
            join_type,
            push_down_temporal_predicate,
        );

        let left_predicate = left_from_filter.and(left_from_on);
        let right_predicate = right_from_filter.and(right_from_on);

        // Derive conditions to push to the other side based on eq condition columns
        let eq_condition = EqJoinPredicate::create(left_col_num, right_col_num, new_on.clone());

        // Only push to RHS if RHS is inner side of a join (RHS requires match on LHS)
        let right_from_left = if matches!(
            join_type,
            JoinType::Inner | JoinType::LeftOuter | JoinType::RightSemi | JoinType::LeftSemi
        ) {
            Condition {
                conjunctions: left_predicate
                    .conjunctions
                    .iter()
                    .filter_map(|expr| {
                        derive_predicate_from_eq_condition(expr, &eq_condition, left_col_num, true)
                    })
                    .collect(),
            }
        } else {
            Condition::true_cond()
        };

        // Only push to LHS if LHS is inner side of a join (LHS requires match on RHS)
        let left_from_right = if matches!(
            join_type,
            JoinType::Inner | JoinType::RightOuter | JoinType::LeftSemi | JoinType::RightSemi
        ) {
            Condition {
                conjunctions: right_predicate
                    .conjunctions
                    .iter()
                    .filter_map(|expr| {
                        derive_predicate_from_eq_condition(
                            expr,
                            &eq_condition,
                            right_col_num,
                            false,
                        )
                    })
                    .collect(),
            }
        } else {
            Condition::true_cond()
        };

        let left_predicate = left_predicate.and(left_from_right);
        let right_predicate = right_predicate.and(right_from_left);

        let new_left = self.left().predicate_pushdown(left_predicate, ctx);
        let new_right = self.right().predicate_pushdown(right_predicate, ctx);
        let new_join = LogicalJoin::with_output_indices(
            new_left,
            new_right,
            join_type,
            new_on,
            self.output_indices().clone(),
        );

        if right_only_offset > 0 {
            let mut mapping = ColIndexMapping::with_shift_offset(
                left_col_num + right_col_num,
                -(right_only_offset as isize),
            );
            predicate = predicate.rewrite_expr(&mut mapping);
        }
        let mut mapping = self.core.i2o_col_mapping();
        predicate = predicate.rewrite_expr(&mut mapping);
        LogicalFilter::create(new_join.into(), predicate)
    }
}

#[derive(Clone, Copy)]
struct TemporalJoinScan<'a>(&'a LogicalScan);

impl<'a> Deref for TemporalJoinScan<'a> {
    type Target = LogicalScan;

    fn deref(&self) -> &Self::Target {
        self.0
    }
}

impl LogicalJoin {
    fn get_stream_input_for_hash_join(
        &self,
        predicate: &EqJoinPredicate,
        ctx: &mut ToStreamContext,
    ) -> Result<(StreamPlanRef, StreamPlanRef)> {
        use super::stream::prelude::*;

        let mut right = self.right().to_stream_with_dist_required(
            &RequiredDist::shard_by_key(self.right().schema().len(), &predicate.right_eq_indexes()),
            ctx,
        )?;
        let r2l =
            predicate.r2l_eq_columns_mapping(self.left().schema().len(), right.schema().len());
        let l2r =
            predicate.l2r_eq_columns_mapping(self.left().schema().len(), right.schema().len());
        let mut left;
        let right_dist = right.distribution();
        match right_dist {
            Distribution::HashShard(_) => {
                let left_dist = r2l
                    .rewrite_required_distribution(&RequiredDist::PhysicalDist(right_dist.clone()));
                left = self.left().to_stream_with_dist_required(&left_dist, ctx)?;
            }
            Distribution::UpstreamHashShard(_, _) => {
                left = self.left().to_stream_with_dist_required(
                    &RequiredDist::shard_by_key(
                        self.left().schema().len(),
                        &predicate.left_eq_indexes(),
                    ),
                    ctx,
                )?;
                let left_dist = left.distribution();
                match left_dist {
                    Distribution::HashShard(_) => {
                        let right_dist = l2r.rewrite_required_distribution(
                            &RequiredDist::PhysicalDist(left_dist.clone()),
                        );
                        right = right_dist.streaming_enforce_if_not_satisfies(right)?
                    }
                    Distribution::UpstreamHashShard(_, _) => {
                        left = RequiredDist::hash_shard(&predicate.left_eq_indexes())
                            .streaming_enforce_if_not_satisfies(left)?;
                        right = RequiredDist::hash_shard(&predicate.right_eq_indexes())
                            .streaming_enforce_if_not_satisfies(right)?;
                    }
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
        Ok((left, right))
    }

    fn to_stream_hash_join(
        &self,
        predicate: EqJoinPredicate,
        ctx: &mut ToStreamContext,
    ) -> Result<StreamPlanRef> {
        use super::stream::prelude::*;

        assert!(predicate.has_eq());
        let (left, right) = self.get_stream_input_for_hash_join(&predicate, ctx)?;

        let mut core = self.core.clone_with_inputs(left, right);
        core.on = generic::JoinOn::EqPredicate(predicate);

        // Convert to Hash Join for equal joins
        // For inner joins, pull non-equal conditions to a filter operator on top of it by default.
        // We do so as the filter operator can apply the non-equal condition batch-wise (vectorized)
        // as opposed to the HashJoin, which applies the condition row-wise.
        // However, the default behavior of pulling up non-equal conditions can be overridden by the
        // session variable `streaming_force_filter_inside_join` as it can save unnecessary
        // materialization of rows only to be filtered later.

        let stream_hash_join = StreamHashJoin::new(core.clone())?;
        let predicate = stream_hash_join.eq_join_predicate().clone();

        let force_filter_inside_join = self
            .base
            .ctx()
            .session_ctx()
            .config()
            .streaming_force_filter_inside_join();

        let pull_filter = self.join_type() == JoinType::Inner
            && stream_hash_join.eq_join_predicate().has_non_eq()
            && stream_hash_join.inequality_pairs().is_empty()
            && (!force_filter_inside_join);
        if pull_filter {
            let default_indices = (0..self.internal_column_num()).collect::<Vec<_>>();

            let mut core = core;
            core.output_indices = default_indices.clone();
            // Temporarily remove output indices.
            let eq_cond = EqJoinPredicate::new(
                Condition::true_cond(),
                predicate.eq_keys().to_vec(),
                self.left().schema().len(),
                self.right().schema().len(),
            );
            core.on = generic::JoinOn::EqPredicate(eq_cond);
            let hash_join = StreamHashJoin::new(core)?.into();
            let logical_filter = generic::Filter::new(predicate.non_eq_cond(), hash_join);
            let plan = StreamFilter::new(logical_filter).into();
            if self.output_indices() != &default_indices {
                let logical_project = generic::Project::with_mapping(
                    plan,
                    ColIndexMapping::with_remaining_columns(
                        self.output_indices(),
                        self.internal_column_num(),
                    ),
                );
                Ok(StreamProject::new(logical_project).into())
            } else {
                Ok(plan)
            }
        } else {
            Ok(stream_hash_join.into())
        }
    }

    pub fn should_be_temporal_join(&self) -> bool {
        self.temporal_join_on().is_some()
    }

    fn temporal_join_on(&self) -> Option<TemporalJoinScan<'_>> {
        if let Some(logical_scan) = self.core.right.as_logical_scan() {
            matches!(
                logical_scan.as_of(),
                Some(AsOf::ProcessTime | AsOf::ProcessTimeBroadcast)
            )
            .then_some(TemporalJoinScan(logical_scan))
        } else {
            None
        }
    }

    fn should_be_stream_temporal_join<'a>(
        &'a self,
        ctx: &ToStreamContext,
    ) -> Result<Option<TemporalJoinScan<'a>>> {
        Ok(if let Some(scan) = self.temporal_join_on() {
            if !matches!(self.join_type(), JoinType::Inner | JoinType::LeftOuter) {
                return Err(RwError::from(ErrorCode::NotSupported(
                    format!("temporal join with {:?} join type", self.join_type()),
                    "Temporal join only supports inner join and left outer join".into(),
                )));
            }
            if ctx.backfill_type().is_snapshot_backfill() {
                return Err(RwError::from(ErrorCode::NotSupported(
                    "Temporal join with snapshot backfill not supported".into(),
                    "Please use arrangement backfill".into(),
                )));
            }
            if scan.cross_database() {
                return Err(RwError::from(ErrorCode::NotSupported(
                        "Temporal join requires the lookup table to be in the same database as the stream source table".into(),
                        "Please ensure both tables are in the same database".into(),
                    )));
            }
            Some(scan)
        } else {
            None
        })
    }

    fn to_stream_temporal_join_with_index_selection(
        &self,
        logical_scan: TemporalJoinScan<'_>,
        predicate: EqJoinPredicate,
        ctx: &mut ToStreamContext,
    ) -> Result<StreamPlanRef> {
        // Use primary table.
        let mut result_plan: Result<StreamTemporalJoin> =
            self.to_stream_temporal_join(logical_scan, predicate.clone(), ctx);
        // Return directly if this temporal join can match the pk of its right table.
        if let Ok(temporal_join) = &result_plan
            && temporal_join.eq_join_predicate().eq_indexes().len()
                == logical_scan.primary_key().len()
        {
            return result_plan.map(|x| x.into());
        }
        if self
            .core
            .ctx()
            .session_ctx()
            .config()
            .enable_index_selection()
        {
            let indexes = logical_scan.table_indexes();
            for index in indexes {
                // Use index table
                if let Some(index_scan) = logical_scan.to_index_scan_if_index_covered(index) {
                    let index_scan: PlanRef = index_scan.into();
                    let that = self.clone_with_left_right(self.left(), index_scan.clone());
                    if let Ok(temporal_join) = that.to_stream_temporal_join(
                        that.temporal_join_on().expect(
                            "index scan created from temporal join scan must also be temporal join",
                        ),
                        predicate.clone(),
                        ctx,
                    ) {
                        match &result_plan {
                            Err(_) => result_plan = Ok(temporal_join),
                            Ok(prev_temporal_join) => {
                                // Prefer to the temporal join with a longer lookup prefix len.
                                if prev_temporal_join.eq_join_predicate().eq_indexes().len()
                                    < temporal_join.eq_join_predicate().eq_indexes().len()
                                {
                                    result_plan = Ok(temporal_join)
                                }
                            }
                        }
                    }
                }
            }
        }

        result_plan.map(|x| x.into())
    }

    fn temporal_join_scan_predicate_pull_up(
        logical_scan: TemporalJoinScan<'_>,
        predicate: EqJoinPredicate,
        output_indices: &[usize],
        left_schema_len: usize,
    ) -> Result<(StreamTableScan, EqJoinPredicate, Condition, Vec<usize>)> {
        // Extract the predicate from logical scan. Only pure scan is supported.
        let (new_scan, scan_predicate, project_expr) = logical_scan.predicate_pull_up();
        // Construct output column to require column mapping
        let o2r = if let Some(project_expr) = project_expr {
            project_expr
                .into_iter()
                .map(|x| x.as_input_ref().unwrap().index)
                .collect_vec()
        } else {
            (0..logical_scan.output_col_idx().len()).collect_vec()
        };
        let mut join_predicate_rewriter = LookupJoinPredicateRewriter {
            offset: left_schema_len,
            mapping: o2r.clone(),
        };

        let new_eq_cond = predicate
            .eq_cond()
            .rewrite_expr(&mut join_predicate_rewriter);

        let mut scan_predicate_rewriter = LookupJoinScanPredicateRewriter {
            offset: left_schema_len,
        };

        let new_other_cond = predicate
            .other_cond()
            .clone()
            .rewrite_expr(&mut join_predicate_rewriter)
            .and(scan_predicate.rewrite_expr(&mut scan_predicate_rewriter));

        let new_join_on = new_eq_cond.and(new_other_cond);

        let new_predicate = EqJoinPredicate::create(
            left_schema_len,
            new_scan.schema().len(),
            new_join_on.clone(),
        );

        // Rewrite the join output indices and all output indices referred to the old scan need to
        // rewrite.
        let new_join_output_indices = output_indices
            .iter()
            .map(|&x| {
                if x < left_schema_len {
                    x
                } else {
                    o2r[x - left_schema_len] + left_schema_len
                }
            })
            .collect_vec();

        let new_stream_table_scan =
            StreamTableScan::new_with_backfill_type(new_scan, BackfillType::Replicated);
        Ok((
            new_stream_table_scan,
            new_predicate,
            new_join_on,
            new_join_output_indices,
        ))
    }

    fn to_stream_temporal_join(
        &self,
        logical_scan: TemporalJoinScan<'_>,
        predicate: EqJoinPredicate,
        ctx: &mut ToStreamContext,
    ) -> Result<StreamTemporalJoin> {
        use super::stream::prelude::*;

        assert!(predicate.has_eq());

        let is_broadcast = matches!(logical_scan.as_of(), Some(AsOf::ProcessTimeBroadcast));

        let table = logical_scan.table();
        let output_column_ids = logical_scan.output_column_ids();

        // Verify that the right join key columns are the the prefix of the primary key and
        // also contain the distribution key.
        let order_col_ids = table.order_column_ids();
        let dist_key = table.distribution_key.clone();

        let mut dist_key_in_order_key_pos = vec![];
        for d in dist_key {
            let pos = table
                .order_column_indices()
                .position(|x| x == d)
                .expect("dist_key must in order_key");
            dist_key_in_order_key_pos.push(pos);
        }
        // The shortest prefix of order key that contains distribution key.
        let shortest_prefix_len = dist_key_in_order_key_pos
            .iter()
            .max()
            .map_or(0, |pos| pos + 1);

        // Reorder the join equal predicate to match the order key.
        let mut reorder_idx = Vec::with_capacity(shortest_prefix_len);
        for order_col_id in order_col_ids {
            let mut found = false;
            for (i, eq_idx) in predicate.right_eq_indexes().into_iter().enumerate() {
                if order_col_id == output_column_ids[eq_idx] {
                    reorder_idx.push(i);
                    found = true;
                    break;
                }
            }
            if !found {
                break;
            }
        }
        if reorder_idx.len() < shortest_prefix_len {
            return Err(RwError::from(ErrorCode::NotSupported(
                "Temporal join requires the equivalence join condition includes the key columns that form the distribution key of the lookup table".into(),
                concat!(
                    "Use DESCRIBE <table_name> to view the table's key information.\n",
                    "You can create an index on the lookup table to facilitate the temporal join if necessary."
                ).into(),
            )));
        }
        let lookup_prefix_len = reorder_idx.len();
        let predicate = predicate.reorder(&reorder_idx);

        let required_dist = if dist_key_in_order_key_pos.is_empty() {
            RequiredDist::single()
        } else {
            let left_eq_indexes = predicate.left_eq_indexes();
            let left_dist_key = dist_key_in_order_key_pos
                .iter()
                .map(|pos| left_eq_indexes[*pos])
                .collect_vec();

            RequiredDist::hash_shard(&left_dist_key)
        };

        let left = self.left().to_stream(ctx)?;
        let left = if is_broadcast {
            // Always shuffle the LHS by its stream key. The point of a broadcast temporal join is
            // to make the join fragment independent: without an exchange here, the join would be
            // fused into the upstream fragment whenever the LHS already declares a concrete
            // distribution (e.g. a source with `HashShard(_row_id)` or a table scan with
            // `UpstreamHashShard`), which ties the join parallelism to the upstream and inherits
            // its key skew. One extra hash exchange buys an independently scalable join fragment
            // and evenly spread rows. A singleton LHS cannot be sharded, so keep it as is.
            match left.distribution() {
                Distribution::Single => left,
                _ => RequiredDist::shard_by_key(left.schema().len(), left.expect_stream_key())
                    .stream_enforce(left),
            }
        } else {
            // Enforce a shuffle for the temporal join LHS to let the scheduler be able to schedule
            // the join fragment together with the RHS with a `no_shuffle` exchange.
            required_dist.stream_enforce(left)
        };

        let (new_stream_table_scan, new_predicate, new_join_on, new_join_output_indices) =
            Self::temporal_join_scan_predicate_pull_up(
                logical_scan,
                predicate,
                self.output_indices(),
                self.left().schema().len(),
            )?;

        let right = if is_broadcast {
            RequiredDist::PhysicalDist(Distribution::Broadcast)
                .streaming_enforce_if_not_satisfies(new_stream_table_scan.into())?
        } else {
            RequiredDist::no_shuffle(new_stream_table_scan.into())
        };
        if !new_predicate.has_eq() {
            return Err(RwError::from(ErrorCode::NotSupported(
                "Temporal join requires a non trivial join condition".into(),
                "Please remove the false condition of the join".into(),
            )));
        }

        // Construct a new logical join, because we have change its RHS.
        let new_logical_join = generic::Join::new(
            left,
            right,
            new_join_on,
            self.join_type(),
            new_join_output_indices,
        );

        let new_predicate = new_predicate.retain_prefix_eq_key(lookup_prefix_len);

        let mut new_logical_join = new_logical_join;
        new_logical_join.on = generic::JoinOn::EqPredicate(new_predicate);
        StreamTemporalJoin::new(new_logical_join, false)
    }

    fn to_stream_nested_loop_temporal_join(
        &self,
        logical_scan: TemporalJoinScan<'_>,
        predicate: EqJoinPredicate,
        ctx: &mut ToStreamContext,
    ) -> Result<StreamPlanRef> {
        use super::stream::prelude::*;
        assert!(!predicate.has_eq());

        if matches!(logical_scan.as_of(), Some(AsOf::ProcessTimeBroadcast)) {
            return Err(RwError::from(ErrorCode::NotSupported(
                "Broadcast temporal join requires an equality condition".into(),
                "Please add an equality condition over a lookup-table key".into(),
            )));
        }

        let left = self.left().to_stream_with_dist_required(
            &RequiredDist::PhysicalDist(Distribution::Broadcast),
            ctx,
        )?;
        assert!(left.as_stream_exchange().is_some());

        if self.join_type() != JoinType::Inner {
            return Err(RwError::from(ErrorCode::NotSupported(
                "Temporal join requires an inner join".into(),
                "Please use an inner join".into(),
            )));
        }

        if !left.append_only() {
            return Err(RwError::from(ErrorCode::NotSupported(
                "Nested-loop Temporal join requires the left hash side to be append only".into(),
                "Please ensure the left hash side is append only".into(),
            )));
        }

        let (new_stream_table_scan, new_predicate, new_join_on, new_join_output_indices) =
            Self::temporal_join_scan_predicate_pull_up(
                logical_scan,
                predicate,
                self.output_indices(),
                self.left().schema().len(),
            )?;

        let right = RequiredDist::no_shuffle(new_stream_table_scan.into());

        // Construct a new logical join, because we have change its RHS.
        let new_logical_join = generic::Join::new(
            left,
            right,
            new_join_on,
            self.join_type(),
            new_join_output_indices,
        );

        let mut new_logical_join = new_logical_join;
        new_logical_join.on = generic::JoinOn::EqPredicate(new_predicate);
        Ok(StreamTemporalJoin::new(new_logical_join, true)?.into())
    }

    fn to_stream_dynamic_filter(
        &self,
        predicate: Condition,
        ctx: &mut ToStreamContext,
    ) -> Result<Option<StreamPlanRef>> {
        use super::stream::prelude::*;

        // If there is exactly one predicate, it is a comparison (<, <=, >, >=), and the
        // join is a `Inner` or `LeftSemi` join, we can convert the scalar subquery into a
        // `StreamDynamicFilter`
        let Some((left_key_idx, comparator)) = self.dynamic_filter_candidate(&predicate) else {
            return Ok(None);
        };

        let left = self.left().to_stream(ctx)?.enforce_concrete_distribution();
        let right = self.right().to_stream_with_dist_required(
            &RequiredDist::PhysicalDist(Distribution::Broadcast),
            ctx,
        )?;

        assert!(right.as_stream_exchange().is_some());
        assert_eq!(
            *Itertools::exactly_one(right.inputs().iter())
                .unwrap()
                .distribution(),
            Distribution::Single
        );

        let core = DynamicFilter::new(comparator, left_key_idx, left, right);
        let plan = StreamDynamicFilter::new(core)?.into();
        // TODO: `DynamicFilterExecutor` should support `output_indices` in `ChunkBuilder`
        if self
            .output_indices()
            .iter()
            .copied()
            .ne(0..self.left().schema().len())
        {
            // The schema of dynamic filter is always the same as the left side now, and we have
            // checked that all output columns are from the left side before.
            let logical_project = generic::Project::with_mapping(
                plan,
                ColIndexMapping::with_remaining_columns(
                    self.output_indices(),
                    self.left().schema().len(),
                ),
            );
            Ok(Some(StreamProject::new(logical_project).into()))
        } else {
            Ok(Some(plan))
        }
    }

    pub fn index_lookup_join_to_batch_lookup_join(&self) -> Result<Option<BatchPlanRef>> {
        let predicate = EqJoinPredicate::create(
            self.left().schema().len(),
            self.right().schema().len(),
            self.on().clone(),
        );
        assert!(predicate.has_eq());

        let join = self
            .core
            .clone_with_inputs(self.core.left.to_batch()?, self.core.right.to_batch()?);

        Ok(self.to_batch_lookup_join(predicate, join)?.map(Into::into))
    }

    fn to_stream_asof_join(
        &self,
        predicate: EqJoinPredicate,
        ctx: &mut ToStreamContext,
    ) -> Result<StreamPlanRef> {
        use super::stream::prelude::*;

        if predicate.eq_keys().is_empty() {
            return Err(ErrorCode::InvalidInputSyntax(
                "AsOf join requires at least 1 equal condition".to_owned(),
            )
            .into());
        }

        let (left, right) = self.get_stream_input_for_hash_join(&predicate, ctx)?;
        let left_len = left.schema().len();
        let mut core = self.core.clone_with_inputs(left, right);
        core.on = generic::JoinOn::EqPredicate(predicate);

        let inequality_desc = Self::get_inequality_desc_from_predicate(
            core.on
                .as_eq_predicate_ref()
                .expect("core predicate must exist")
                .other_cond()
                .clone(),
            left_len,
        )?;

        Ok(StreamAsOfJoin::new(core, inequality_desc)?.into())
    }

    /// Convert the logical join to a Hash join.
    fn to_batch_hash_join(
        &self,
        logical_join: generic::Join<BatchPlanRef>,
        predicate: EqJoinPredicate,
    ) -> Result<BatchPlanRef> {
        use super::batch::prelude::*;

        let left_schema_len = logical_join.left.schema().len();
        let asof_desc = self
            .is_asof_join()
            .then(|| {
                Self::get_inequality_desc_from_predicate(
                    predicate.other_cond().clone(),
                    left_schema_len,
                )
            })
            .transpose()?;

        let logical_join = generic::Join {
            on: generic::JoinOn::EqPredicate(predicate),
            ..logical_join
        };
        let batch_join = BatchHashJoin::new(logical_join, asof_desc);
        Ok(batch_join.into())
    }

    pub fn get_inequality_desc_from_predicate(
        predicate: Condition,
        left_input_len: usize,
    ) -> Result<AsOfJoinDesc> {
        let expr: ExprImpl = predicate.into();
        if let Some((left_input_ref, expr_type, right_input_ref)) = expr.as_comparison_cond() {
            if left_input_ref.index() < left_input_len && right_input_ref.index() >= left_input_len
            {
                Ok(AsOfJoinDesc {
                    left_idx: left_input_ref.index() as u32,
                    right_idx: (right_input_ref.index() - left_input_len) as u32,
                    inequality_type: Self::expr_type_to_comparison_type(expr_type)?.into(),
                })
            } else {
                bail!("inequal condition from the same side should be push down in optimizer");
            }
        } else {
            Err(ErrorCode::InvalidInputSyntax(
                "AsOf join requires exactly 1 ineuquality condition".to_owned(),
            )
            .into())
        }
    }

    fn expr_type_to_comparison_type(expr_type: PbType) -> Result<PbAsOfJoinInequalityType> {
        match expr_type {
            PbType::LessThan => Ok(PbAsOfJoinInequalityType::AsOfInequalityTypeLt),
            PbType::LessThanOrEqual => Ok(PbAsOfJoinInequalityType::AsOfInequalityTypeLe),
            PbType::GreaterThan => Ok(PbAsOfJoinInequalityType::AsOfInequalityTypeGt),
            PbType::GreaterThanOrEqual => Ok(PbAsOfJoinInequalityType::AsOfInequalityTypeGe),
            _ => Err(ErrorCode::InvalidInputSyntax(format!(
                "Invalid comparison type: {}",
                expr_type.as_str_name()
            ))
            .into()),
        }
    }
}

impl ToBatch for LogicalJoin {
    fn to_batch(&self) -> Result<crate::optimizer::plan_node::BatchPlanRef> {
        let predicate = EqJoinPredicate::create(
            self.left().schema().len(),
            self.right().schema().len(),
            self.on().clone(),
        );

        let batch_join = self
            .core
            .clone_with_inputs(self.core.left.to_batch()?, self.core.right.to_batch()?);

        let ctx = self.base.ctx();
        let config = ctx.session_ctx().config();

        if predicate.has_eq() {
            if !predicate.eq_keys_are_type_aligned() {
                return Err(ErrorCode::InternalError(format!(
                    "Join eq keys are not aligned for predicate: {predicate:?}"
                ))
                .into());
            }
            if config.batch_enable_lookup_join()
                && let Some(lookup_join) = self.to_batch_lookup_join_with_index_selection(
                    predicate.clone(),
                    batch_join.clone(),
                )?
            {
                return Ok(lookup_join.into());
            }
            self.to_batch_hash_join(batch_join, predicate)
        } else if self.is_asof_join() {
            Err(ErrorCode::InvalidInputSyntax(
                "AsOf join requires at least 1 equal condition".to_owned(),
            )
            .into())
        } else {
            // `batch_broadcast_cross_join`: whether the left side is small enough to be copied
            // to every task of the right side.
            let broadcast_left = config.batch_broadcast_cross_join()
                && crate::optimizer::rule::may_broadcast_side(&self.left());
            // Convert to Nested-loop Join for non-equal joins
            Ok(BatchNestedLoopJoin::new(batch_join)
                .with_broadcast_left(broadcast_left)
                .into())
        }
    }
}

impl ToStream for LogicalJoin {
    fn to_stream(
        &self,
        ctx: &mut ToStreamContext,
    ) -> Result<crate::optimizer::plan_node::StreamPlanRef> {
        if self
            .on()
            .conjunctions
            .iter()
            .any(|cond| cond.count_nows() > 0)
        {
            return Err(ErrorCode::NotSupported(
                "optimizer has tried to separate the temporal predicate(with now() expression) from the on condition, but it still reminded in on join's condition. Considering move it into WHERE clause?".to_owned(),
                 "please refer to https://docs.risingwave.com/processing/sql/temporal-filters for more information".to_owned()).into());
        }

        let predicate = EqJoinPredicate::create(
            self.left().schema().len(),
            self.right().schema().len(),
            self.on().clone(),
        );

        if self.join_type() == JoinType::AsofInner || self.join_type() == JoinType::AsofLeftOuter {
            self.to_stream_asof_join(predicate, ctx)
        } else if predicate.has_eq() {
            if !predicate.eq_keys_are_type_aligned() {
                return Err(ErrorCode::InternalError(format!(
                    "Join eq keys are not aligned for predicate: {predicate:?}"
                ))
                .into());
            }

            if let Some(scan) = self.should_be_stream_temporal_join(ctx)? {
                self.to_stream_temporal_join_with_index_selection(scan, predicate, ctx)
            } else {
                self.to_stream_hash_join(predicate, ctx)
            }
        } else if let Some(scan) = self.should_be_stream_temporal_join(ctx)? {
            self.to_stream_nested_loop_temporal_join(scan, predicate, ctx)
        } else if let Some(dynamic_filter) =
            self.to_stream_dynamic_filter(self.on().clone(), ctx)?
        {
            Ok(dynamic_filter)
        } else {
            Err(RwError::from(ErrorCode::NotSupported(
                "streaming nested-loop join".to_owned(),
                "The non-equal join in the query requires a nested-loop join executor, which could be very expensive to run. \
                 Consider rewriting the query to use dynamic filter as a substitute if possible.\n\
                 See also: https://docs.risingwave.com/processing/sql/dynamic-filters".to_owned(),
            )))
        }
    }

    fn logical_rewrite_for_stream(
        &self,
        ctx: &mut RewriteStreamContext,
    ) -> Result<(PlanRef, ColIndexMapping)> {
        // Fork (`streaming_allow_cross_join`): a join without equality is planned as the join on a
        // constant key that users write by hand (`ON 1 = 1`).
        if let Some(keyed) = self.with_constant_join_key_for_stream() {
            return keyed.logical_rewrite_for_stream(ctx);
        }
        // Fork (`streaming_broadcast_small_join_side`): a semi or anti join whose equalities all
        // compare the same constant on both sides tests a one-row gate, copied to every actor.
        if let Some(gated) = self.with_existence_gate_for_broadcast() {
            return gated.logical_rewrite_for_stream(ctx);
        }
        // Fork (`streaming_broadcast_small_join_side`): a cross join whose small side is copied
        // to every actor joins on a salt, not on its equalities: no locality on them.
        let broadcast_small_side_is_right = self.broadcast_small_side();
        let eq_indexes = self.eq_indexes();
        let (logical_left, logical_right) =
            if eq_indexes.is_empty() || broadcast_small_side_is_right.is_some() {
                (self.left(), self.right())
            } else {
                let lhs_join_key_idx = eq_indexes.iter().map(|(l, _)| *l).collect_vec();
                if self.should_be_temporal_join() {
                    (
                        try_enforce_locality_requirement(
                            self.left(),
                            &lhs_join_key_idx,
                            ctx.locality_backfill_enabled(),
                        ),
                        self.right(),
                    )
                } else {
                    let rhs_join_key_idx = eq_indexes.iter().map(|(_, r)| *r).collect_vec();
                    (
                        try_enforce_locality_requirement(
                            self.left(),
                            &lhs_join_key_idx,
                            ctx.locality_backfill_enabled(),
                        ),
                        try_enforce_locality_requirement(
                            self.right(),
                            &rhs_join_key_idx,
                            ctx.locality_backfill_enabled(),
                        ),
                    )
                }
            };

        let (left, left_col_change) = logical_left.logical_rewrite_for_stream(ctx)?;
        let left_len = left.schema().len();
        let (right, right_col_change) = logical_right.logical_rewrite_for_stream(ctx)?;
        // Fork (`streaming_reduce_join_stream_key`): a side whose stream key, without the columns
        // that hold a constant, is within its join columns is keyed without them: the join then
        // keeps none of the key columns of that side in its own stream key.
        let (left, right) = if !eq_indexes.is_empty()
            && broadcast_small_side_is_right.is_none()
            && !self.should_be_temporal_join()
        {
            let lhs: Vec<usize> = eq_indexes.iter().map(|(l, _)| *l).collect();
            let rhs: Vec<usize> = eq_indexes.iter().map(|(_, r)| *r).collect();
            (
                with_stream_key_without_constants(left, &lhs),
                with_stream_key_without_constants(right, &rhs),
            )
        } else {
            (left, right)
        };
        let (join, out_col_change) = self.rewrite_with_left_right(
            left.clone(),
            left_col_change,
            right.clone(),
            right_col_change,
        );

        if let Some(small_side_is_right) = broadcast_small_side_is_right
            && let Some(salted) = join.with_broadcast_salt(small_side_is_right)
        {
            // The columns of the stream key of the salted join that it does not output are
            // added at the end of its output, which keeps the index of the other columns.
            let key = salted.core.broadcast_salt_internal_key().unwrap();
            let mut output_indices = salted.output_indices().clone();
            for column in key {
                if !output_indices.contains(&column) {
                    output_indices.push(column);
                }
            }
            return Ok((
                salted.clone_with_output_indices(output_indices).into(),
                out_col_change,
            ));
        }

        let mapping = ColIndexMapping::with_remaining_columns(
            join.output_indices(),
            join.internal_column_num(),
        );

        let l2o = join.core.l2i_col_mapping().composite(&mapping);
        let r2o = join.core.r2i_col_mapping().composite(&mapping);

        // Add missing pk indices to the logical join
        let mut left_to_add = left
            .expect_stream_key()
            .iter()
            .cloned()
            .filter(|i| l2o.try_map(*i).is_none())
            .collect_vec();

        let mut right_to_add = right
            .expect_stream_key()
            .iter()
            .filter(|&&i| r2o.try_map(i).is_none())
            .map(|&i| i + left_len)
            .collect_vec();

        // NOTE(st1page): add join keys in the pk_indices a work around before we really have stream
        // key.
        let right_len = right.schema().len();
        let eq_predicate = EqJoinPredicate::create(left_len, right_len, join.on().clone());

        let either_or_both = self.core.add_which_join_key_to_pk();

        for (lk, rk) in eq_predicate.eq_indexes() {
            match either_or_both {
                EitherOrBoth::Left(_) => {
                    if l2o.try_map(lk).is_none() {
                        left_to_add.push(lk);
                    }
                }
                EitherOrBoth::Right(_) => {
                    if r2o.try_map(rk).is_none() {
                        right_to_add.push(rk + left_len)
                    }
                }
                EitherOrBoth::Both(_, _) => {
                    if l2o.try_map(lk).is_none() {
                        left_to_add.push(lk);
                    }
                    if r2o.try_map(rk).is_none() {
                        right_to_add.push(rk + left_len)
                    }
                }
            };
        }
        let left_to_add = left_to_add.into_iter().unique();
        let right_to_add = right_to_add.into_iter().unique();
        // NOTE(st1page) over

        let mut new_output_indices = join.output_indices().clone();
        if !join.is_right_join() {
            new_output_indices.extend(left_to_add);
        }
        if !join.is_left_join() {
            new_output_indices.extend(right_to_add);
        }

        let join_with_pk = join.clone_with_output_indices(new_output_indices);

        // Fork (`streaming_allow_cross_join`): a join without equality that was kept as it is
        // because it looked like a dynamic filter (a comparison with a one-column side of at most
        // one row) may not be one any more once its inputs are rewritten: the stream key of its
        // right side, now in its output or in the columns of that side (a side read through a
        // shared scan, `streaming_share_union_scans`, keeps the key of the table), makes
        // `to_stream` refuse it as a nested-loop join. It is planned on a constant key instead,
        // as every other join without equality.
        if join_with_pk.eq_indexes().is_empty()
            && join_with_pk
                .dynamic_filter_candidate(join_with_pk.on())
                .is_none()
            && let Some(keyed) = self.with_constant_join_key_for_stream_unless(false)
        {
            return keyed.logical_rewrite_for_stream(ctx);
        }

        let plan = if join_with_pk.join_type() == JoinType::FullOuter {
            // ignore the all NULL to maintain the stream key's uniqueness, see https://github.com/risingwavelabs/risingwave/issues/8084 for more information

            let l2o = join_with_pk
                .core
                .l2i_col_mapping()
                .composite(&join_with_pk.core.i2o_col_mapping());
            let r2o = join_with_pk
                .core
                .r2i_col_mapping()
                .composite(&join_with_pk.core.i2o_col_mapping());
            let mut left_right_keys = join_with_pk
                .left()
                .expect_stream_key()
                .iter()
                .map(|i| l2o.map(*i))
                .collect_vec();
            left_right_keys.extend(
                join_with_pk
                    .right()
                    .expect_stream_key()
                    .iter()
                    .map(|i| r2o.map(*i)),
            );
            left_right_keys.extend(
                eq_predicate
                    .eq_indexes()
                    .iter()
                    .flat_map(|(lk, rk)| [l2o.map(*lk), r2o.map(*rk)]),
            );
            let left_right_keys = left_right_keys.into_iter().unique().collect_vec();
            let plan: PlanRef = join_with_pk.into();
            LogicalFilter::filter_out_all_null_keys(plan, &left_right_keys)
        } else {
            join_with_pk.into()
        };

        // the added columns is at the end, so it will not change the exists column index
        Ok((plan, out_col_change))
    }

    fn try_better_locality(&self, columns: &[usize]) -> Option<PlanRef> {
        if !self.temporal_filter_candidate() {
            // `locality_backfill_through_joins`: like `LogicalAgg`, return the join itself without
            // asking its inputs. `logical_rewrite_for_stream` enforces the locality of the join key
            // on both inputs anyway; asking them now would miss the locality that the join gets
            // from that enforcement, since its inputs do not have it yet at this moment.
            if self
                .ctx()
                .session_ctx()
                .config()
                .locality_backfill_through_joins()
                && self.provides_join_key_locality(columns)
            {
                return Some(self.clone().into());
            }
            return None;
        }

        // Temporal filter only outputs columns from left input, so mapping is safe.
        let o2i_mapping = self.core.o2i_col_mapping();
        let left_input_columns = columns
            .iter()
            .map(|&col| o2i_mapping.try_map(col))
            .collect::<Option<Vec<usize>>>()?;
        if let Some(better_left_plan) = self.left().try_better_locality(&left_input_columns) {
            return Some(
                self.clone_with_left_right(better_left_plan, self.right())
                    .into(),
            );
        }
        None
    }
}

#[cfg(test)]
mod tests {

    use std::collections::HashSet;

    use risingwave_common::catalog::{Field, Schema};
    use risingwave_common::types::{DataType, Datum};
    use risingwave_pb::expr::expr_node::Type;

    use super::*;
    use crate::expr::{FunctionCall, Literal, assert_eq_input_ref};
    use crate::optimizer::optimizer_context::OptimizerContext;
    use crate::optimizer::plan_node::LogicalValues;
    use crate::optimizer::property::FunctionalDependency;

    /// Pruning
    /// ```text
    /// Join(on: input_ref(1)=input_ref(3))
    ///   TableScan(v1, v2, v3)
    ///   TableScan(v4, v5, v6)
    /// ```
    /// with required columns [2,3] will result in
    /// ```text
    /// Project(input_ref(1), input_ref(2))
    ///   Join(on: input_ref(0)=input_ref(2))
    ///     TableScan(v2, v3)
    ///     TableScan(v4)
    /// ```
    #[tokio::test]
    async fn test_prune_join() {
        let ty = DataType::Int32;
        let ctx = OptimizerContext::mock();
        let fields: Vec<Field> = (1..7)
            .map(|i| Field::with_name(ty.clone(), format!("v{}", i)))
            .collect();
        let left = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[0..3].to_vec(),
            },
            ctx.clone(),
        );
        let right = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[3..6].to_vec(),
            },
            ctx,
        );
        let on: ExprImpl = ExprImpl::FunctionCall(Box::new(
            FunctionCall::new(
                Type::Equal,
                vec![
                    ExprImpl::InputRef(Box::new(InputRef::new(1, ty.clone()))),
                    ExprImpl::InputRef(Box::new(InputRef::new(3, ty))),
                ],
            )
            .unwrap(),
        ));
        let join_type = JoinType::Inner;
        let join: PlanRef = LogicalJoin::new(
            left.into(),
            right.into(),
            join_type,
            Condition::with_expr(on),
        )
        .into();

        // Perform the prune
        let required_cols = vec![2, 3];
        let plan = join.prune_col(&required_cols, &mut ColumnPruningContext::new(join.clone()));

        // Check the result
        let join = plan.as_logical_join().unwrap();
        assert_eq!(join.schema().fields().len(), 2);
        assert_eq!(join.schema().fields()[0], fields[2]);
        assert_eq!(join.schema().fields()[1], fields[3]);

        let expr: ExprImpl = join.on().clone().into();
        let call = expr.as_function_call().unwrap();
        assert_eq_input_ref!(&call.inputs()[0], 0);
        assert_eq_input_ref!(&call.inputs()[1], 2);

        let left = join.left();
        let left = left.as_logical_values().unwrap();
        assert_eq!(left.schema().fields(), &fields[1..3]);
        let right = join.right();
        let right = right.as_logical_values().unwrap();
        assert_eq!(right.schema().fields(), &fields[3..4]);
    }

    /// Semi join panicked previously at `prune_col`. Add test to prevent regression.
    #[tokio::test]
    async fn test_prune_semi_join() {
        let ty = DataType::Int32;
        let ctx = OptimizerContext::mock();
        let fields: Vec<Field> = (1..7)
            .map(|i| Field::with_name(ty.clone(), format!("v{}", i)))
            .collect();
        let left = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[0..3].to_vec(),
            },
            ctx.clone(),
        );
        let right = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[3..6].to_vec(),
            },
            ctx,
        );
        let on: ExprImpl = ExprImpl::FunctionCall(Box::new(
            FunctionCall::new(
                Type::Equal,
                vec![
                    ExprImpl::InputRef(Box::new(InputRef::new(1, ty.clone()))),
                    ExprImpl::InputRef(Box::new(InputRef::new(4, ty))),
                ],
            )
            .unwrap(),
        ));
        for join_type in [
            JoinType::LeftSemi,
            JoinType::RightSemi,
            JoinType::LeftAnti,
            JoinType::RightAnti,
        ] {
            let join = LogicalJoin::new(
                left.clone().into(),
                right.clone().into(),
                join_type,
                Condition::with_expr(on.clone()),
            );

            let offset = if join.is_right_join() { 3 } else { 0 };
            let join: PlanRef = join.into();
            // Perform the prune
            let required_cols = vec![0];
            // key 0 is never used in the join (always key 1)
            let plan = join.prune_col(&required_cols, &mut ColumnPruningContext::new(join.clone()));
            let as_plan = plan.as_logical_join().unwrap();
            // Check the result
            assert_eq!(as_plan.schema().fields().len(), 1);
            assert_eq!(as_plan.schema().fields()[0], fields[offset]);

            // Perform the prune
            let required_cols = vec![0, 1, 2];
            // should not panic here
            let plan = join.prune_col(&required_cols, &mut ColumnPruningContext::new(join.clone()));
            let as_plan = plan.as_logical_join().unwrap();
            // Check the result
            assert_eq!(as_plan.schema().fields().len(), 3);
            assert_eq!(as_plan.schema().fields()[0], fields[offset]);
            assert_eq!(as_plan.schema().fields()[1], fields[offset + 1]);
            assert_eq!(as_plan.schema().fields()[2], fields[offset + 2]);
        }
    }

    /// A filter above a right semi or anti join reads its right columns, its only output: it is
    /// pushed into the right side, on the same column. A column whose index was below the number
    /// of left columns used to be taken for a left column (here `v6 > 0` for `v3 > 0`).
    #[tokio::test]
    async fn test_predicate_pushdown_right_semi_anti_join() {
        let ty = DataType::Int32;
        let ctx = OptimizerContext::mock();
        let fields: Vec<Field> = (1..7)
            .map(|i| Field::with_name(ty.clone(), format!("v{}", i)))
            .collect();
        let left = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[0..3].to_vec(),
            },
            ctx.clone(),
        );
        let right = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[3..6].to_vec(),
            },
            ctx,
        );
        // v2 = v5
        let on: ExprImpl = FunctionCall::new(
            Type::Equal,
            vec![
                InputRef::new(1, ty.clone()).into(),
                InputRef::new(4, ty.clone()).into(),
            ],
        )
        .unwrap()
        .into();
        for join_type in [JoinType::RightSemi, JoinType::RightAnti] {
            let join: PlanRef = LogicalJoin::new(
                left.clone().into(),
                right.clone().into(),
                join_type,
                Condition::with_expr(on.clone()),
            )
            .into();
            // v6 > 0: the third output column of the join.
            let predicate: ExprImpl = FunctionCall::new(
                Type::GreaterThan,
                vec![
                    InputRef::new(2, ty.clone()).into(),
                    ExprImpl::literal_int(0),
                ],
            )
            .unwrap()
            .into();
            let plan = join.predicate_pushdown(
                Condition::with_expr(predicate),
                &mut PredicatePushdownContext::new(join.clone()),
            );
            let new_join = plan.as_logical_join().unwrap();
            assert_eq!(new_join.join_type(), join_type);
            assert_eq!(new_join.on().conjunctions.len(), 1, "{join_type:?}");
            assert!(
                new_join.left().as_logical_values().is_some(),
                "{join_type:?}"
            );
            let right = new_join.right();
            let filter = right.as_logical_filter().unwrap();
            let pushed: ExprImpl = filter.predicate().clone().into();
            let call = pushed.as_function_call().unwrap();
            assert_eq!(call.func_type(), Type::GreaterThan);
            assert_eq_input_ref!(&call.inputs()[0], 2);
            assert_eq!(plan.schema().fields(), &fields[3..6]);
        }
    }

    /// Pruning
    /// ```text
    /// Join(on: input_ref(1)=input_ref(3))
    ///   TableScan(v1, v2, v3)
    ///   TableScan(v4, v5, v6)
    /// ```
    /// with required columns [1, 3] will result in
    /// ```text
    /// Join(on: input_ref(0)=input_ref(1))
    ///   TableScan(v2)
    ///   TableScan(v4)
    /// ```
    #[tokio::test]
    async fn test_prune_join_no_project() {
        let ty = DataType::Int32;
        let ctx = OptimizerContext::mock();
        let fields: Vec<Field> = (1..7)
            .map(|i| Field::with_name(ty.clone(), format!("v{}", i)))
            .collect();
        let left = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[0..3].to_vec(),
            },
            ctx.clone(),
        );
        let right = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[3..6].to_vec(),
            },
            ctx,
        );
        let on: ExprImpl = ExprImpl::FunctionCall(Box::new(
            FunctionCall::new(
                Type::Equal,
                vec![
                    ExprImpl::InputRef(Box::new(InputRef::new(1, ty.clone()))),
                    ExprImpl::InputRef(Box::new(InputRef::new(3, ty))),
                ],
            )
            .unwrap(),
        ));
        let join_type = JoinType::Inner;
        let join: PlanRef = LogicalJoin::new(
            left.into(),
            right.into(),
            join_type,
            Condition::with_expr(on),
        )
        .into();

        // Perform the prune
        let required_cols = vec![1, 3];
        let plan = join.prune_col(&required_cols, &mut ColumnPruningContext::new(join.clone()));

        // Check the result
        let join = plan.as_logical_join().unwrap();
        assert_eq!(join.schema().fields().len(), 2);
        assert_eq!(join.schema().fields()[0], fields[1]);
        assert_eq!(join.schema().fields()[1], fields[3]);

        let expr: ExprImpl = join.on().clone().into();
        let call = expr.as_function_call().unwrap();
        assert_eq_input_ref!(&call.inputs()[0], 0);
        assert_eq_input_ref!(&call.inputs()[1], 1);

        let left = join.left();
        let left = left.as_logical_values().unwrap();
        assert_eq!(left.schema().fields(), &fields[1..2]);
        let right = join.right();
        let right = right.as_logical_values().unwrap();
        assert_eq!(right.schema().fields(), &fields[3..4]);
    }

    /// Convert
    /// ```text
    /// Join(on: ($1 = $3) AND ($2 == 42))
    ///   TableScan(v1, v2, v3)
    ///   TableScan(v4, v5, v6)
    /// ```
    /// to
    /// ```text
    /// Filter($2 == 42)
    ///   HashJoin(on: $1 = $3)
    ///     TableScan(v1, v2, v3)
    ///     TableScan(v4, v5, v6)
    /// ```
    #[tokio::test]
    async fn test_join_to_batch() {
        let ctx = OptimizerContext::mock();
        let fields: Vec<Field> = (1..7)
            .map(|i| Field::with_name(DataType::Int32, format!("v{}", i)))
            .collect();
        let left = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[0..3].to_vec(),
            },
            ctx.clone(),
        );
        let right = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[3..6].to_vec(),
            },
            ctx,
        );

        fn input_ref(i: usize) -> ExprImpl {
            ExprImpl::InputRef(Box::new(InputRef::new(i, DataType::Int32)))
        }
        let eq_cond = ExprImpl::FunctionCall(Box::new(
            FunctionCall::new(Type::Equal, vec![input_ref(1), input_ref(3)]).unwrap(),
        ));
        let non_eq_cond = ExprImpl::FunctionCall(Box::new(
            FunctionCall::new(
                Type::Equal,
                vec![
                    input_ref(2),
                    ExprImpl::Literal(Box::new(Literal::new(
                        Datum::Some(42_i32.into()),
                        DataType::Int32,
                    ))),
                ],
            )
            .unwrap(),
        ));
        // Condition: ($1 = $3) AND ($2 == 42)
        let on_cond = ExprImpl::FunctionCall(Box::new(
            FunctionCall::new(Type::And, vec![eq_cond.clone(), non_eq_cond.clone()]).unwrap(),
        ));

        let join_type = JoinType::Inner;
        let logical_join = LogicalJoin::new(
            left.into(),
            right.into(),
            join_type,
            Condition::with_expr(on_cond),
        );

        // Perform `to_batch`
        let result = logical_join.to_batch().unwrap();

        // Expected plan:  HashJoin($1 = $3 AND $2 == 42)
        let hash_join = result.as_batch_hash_join().unwrap();
        assert_eq!(
            ExprImpl::from(hash_join.eq_join_predicate().eq_cond()),
            eq_cond
        );
        assert_eq!(
            *hash_join
                .eq_join_predicate()
                .non_eq_cond()
                .conjunctions
                .first()
                .unwrap(),
            non_eq_cond
        );
    }

    /// Pruning
    /// ```text
    /// Join(on: input_ref(1)=input_ref(3))
    ///   TableScan(v1, v2, v3)
    ///   TableScan(v4, v5, v6)
    /// ```
    /// with required columns [3, 2] will result in
    /// ```text
    /// Project(input_ref(2), input_ref(1))
    ///   Join(on: input_ref(0)=input_ref(2))
    ///     TableScan(v2, v3)
    ///     TableScan(v4)
    /// ```
    #[tokio::test]
    async fn test_join_column_prune_with_order_required() {
        let ty = DataType::Int32;
        let ctx = OptimizerContext::mock();
        let fields: Vec<Field> = (1..7)
            .map(|i| Field::with_name(ty.clone(), format!("v{}", i)))
            .collect();
        let left = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[0..3].to_vec(),
            },
            ctx.clone(),
        );
        let right = LogicalValues::new(
            vec![],
            Schema {
                fields: fields[3..6].to_vec(),
            },
            ctx,
        );
        let on: ExprImpl = ExprImpl::FunctionCall(Box::new(
            FunctionCall::new(
                Type::Equal,
                vec![
                    ExprImpl::InputRef(Box::new(InputRef::new(1, ty.clone()))),
                    ExprImpl::InputRef(Box::new(InputRef::new(3, ty))),
                ],
            )
            .unwrap(),
        ));
        let join_type = JoinType::Inner;
        let join: PlanRef = LogicalJoin::new(
            left.into(),
            right.into(),
            join_type,
            Condition::with_expr(on),
        )
        .into();

        // Perform the prune
        let required_cols = vec![3, 2];
        let plan = join.prune_col(&required_cols, &mut ColumnPruningContext::new(join.clone()));

        // Check the result
        let join = plan.as_logical_join().unwrap();
        assert_eq!(join.schema().fields().len(), 2);
        assert_eq!(join.schema().fields()[0], fields[3]);
        assert_eq!(join.schema().fields()[1], fields[2]);

        let expr: ExprImpl = join.on().clone().into();
        let call = expr.as_function_call().unwrap();
        assert_eq_input_ref!(&call.inputs()[0], 0);
        assert_eq_input_ref!(&call.inputs()[1], 2);

        let left = join.left();
        let left = left.as_logical_values().unwrap();
        assert_eq!(left.schema().fields(), &fields[1..3]);
        let right = join.right();
        let right = right.as_logical_values().unwrap();
        assert_eq!(right.schema().fields(), &fields[3..4]);
    }

    #[tokio::test]
    async fn fd_derivation_inner_outer_join() {
        // left: [l0, l1], right: [r0, r1, r2]
        // FD: l0 --> l1, r0 --> { r1, r2 }
        // On: l0 = 0 AND l1 = r1
        //
        // Inner Join:
        //  Schema: [l0, l1, r0, r1, r2]
        //  FD: l0 --> l1, r0 --> { r1, r2 }, {} --> l0, l1 --> r1, r1 --> l1
        // Left Outer Join:
        //  Schema: [l0, l1, r0, r1, r2]
        //  FD: l0 --> l1
        // Right Outer Join:
        //  Schema: [l0, l1, r0, r1, r2]
        //  FD: r0 --> { r1, r2 }
        // Full Outer Join:
        //  Schema: [l0, l1, r0, r1, r2]
        //  FD: empty
        // Left Semi/Anti Join:
        //  Schema: [l0, l1]
        //  FD: l0 --> l1
        // Right Semi/Anti Join:
        //  Schema: [r0, r1, r2]
        //  FD: r0 --> {r1, r2}
        let ctx = OptimizerContext::mock();
        let left = {
            let fields: Vec<Field> = vec![
                Field::with_name(DataType::Int32, "l0"),
                Field::with_name(DataType::Int32, "l1"),
            ];
            let mut values = LogicalValues::new(vec![], Schema { fields }, ctx.clone());
            // 0 --> 1
            values
                .base
                .functional_dependency_mut()
                .add_functional_dependency_by_column_indices(&[0], &[1]);
            values
        };
        let right = {
            let fields: Vec<Field> = vec![
                Field::with_name(DataType::Int32, "r0"),
                Field::with_name(DataType::Int32, "r1"),
                Field::with_name(DataType::Int32, "r2"),
            ];
            let mut values = LogicalValues::new(vec![], Schema { fields }, ctx);
            // 0 --> 1, 2
            values
                .base
                .functional_dependency_mut()
                .add_functional_dependency_by_column_indices(&[0], &[1, 2]);
            values
        };
        // l0 = 0 AND l1 = r1
        let on: ExprImpl = FunctionCall::new(
            Type::And,
            vec![
                FunctionCall::new(
                    Type::Equal,
                    vec![
                        InputRef::new(0, DataType::Int32).into(),
                        ExprImpl::literal_int(0),
                    ],
                )
                .unwrap()
                .into(),
                FunctionCall::new(
                    Type::Equal,
                    vec![
                        InputRef::new(1, DataType::Int32).into(),
                        InputRef::new(3, DataType::Int32).into(),
                    ],
                )
                .unwrap()
                .into(),
            ],
        )
        .unwrap()
        .into();
        let expected_fd_set = [
            (
                JoinType::Inner,
                [
                    // inherit from left
                    FunctionalDependency::with_indices(5, &[0], &[1]),
                    // inherit from right
                    FunctionalDependency::with_indices(5, &[2], &[3, 4]),
                    // constant column in join condition
                    FunctionalDependency::with_indices(5, &[], &[0]),
                    // eq column in join condition
                    FunctionalDependency::with_indices(5, &[1], &[3]),
                    FunctionalDependency::with_indices(5, &[3], &[1]),
                ]
                .into_iter()
                .collect::<HashSet<_>>(),
            ),
            (JoinType::FullOuter, HashSet::new()),
            (
                JoinType::RightOuter,
                [
                    // inherit from right
                    FunctionalDependency::with_indices(5, &[2], &[3, 4]),
                ]
                .into_iter()
                .collect::<HashSet<_>>(),
            ),
            (
                JoinType::LeftOuter,
                [
                    // inherit from left
                    FunctionalDependency::with_indices(5, &[0], &[1]),
                ]
                .into_iter()
                .collect::<HashSet<_>>(),
            ),
            (
                JoinType::LeftSemi,
                [
                    // inherit from left
                    FunctionalDependency::with_indices(2, &[0], &[1]),
                ]
                .into_iter()
                .collect::<HashSet<_>>(),
            ),
            (
                JoinType::LeftAnti,
                [
                    // inherit from left
                    FunctionalDependency::with_indices(2, &[0], &[1]),
                ]
                .into_iter()
                .collect::<HashSet<_>>(),
            ),
            (
                JoinType::RightSemi,
                [
                    // inherit from right
                    FunctionalDependency::with_indices(3, &[0], &[1, 2]),
                ]
                .into_iter()
                .collect::<HashSet<_>>(),
            ),
            (
                JoinType::RightAnti,
                [
                    // inherit from right
                    FunctionalDependency::with_indices(3, &[0], &[1, 2]),
                ]
                .into_iter()
                .collect::<HashSet<_>>(),
            ),
        ];

        for (join_type, expected_res) in expected_fd_set {
            let join = LogicalJoin::new(
                left.clone().into(),
                right.clone().into(),
                join_type,
                Condition::with_expr(on.clone()),
            );
            let fd_set = join
                .functional_dependency()
                .as_dependencies()
                .iter()
                .cloned()
                .collect::<HashSet<_>>();
            assert_eq!(fd_set, expected_res);
        }
    }
}
