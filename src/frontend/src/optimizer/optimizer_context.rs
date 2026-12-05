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

use core::fmt::Formatter;
use std::cell::{Cell, RefCell, RefMut};
use std::collections::HashMap;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

use risingwave_sqlparser::ast::{ExplainFormat, ExplainOptions, ExplainType};

use super::property::WatermarkGroupId;
use crate::expr::{CorrelatedId, SessionTimezone};
use crate::handler::HandlerArgs;
use crate::optimizer::LogicalPlanRef;
use crate::optimizer::plan_node::PlanNodeId;
use crate::session::SessionImpl;
use crate::utils::{OverwriteOptions, WithOptions};
use crate::{Explain, TableCatalog};

const RESERVED_ID_NUM: u16 = 10000;

type PhantomUnsend = PhantomData<Rc<()>>;

pub struct OptimizerContext {
    session_ctx: Arc<SessionImpl>,
    /// The original SQL string, used for debugging.
    sql: Arc<str>,
    /// Normalized SQL string. See [`HandlerArgs::normalize_sql`].
    normalized_sql: String,
    /// Explain options
    explain_options: ExplainOptions,
    /// Store the trace of optimizer
    optimizer_trace: RefCell<Vec<String>>,
    /// Store the optimized logical plan of optimizer
    logical_explain: RefCell<Option<String>>,
    /// Store options or properties from the `with` clause
    with_options: WithOptions,
    /// Store the Session Timezone and whether it was used.
    session_timezone: RefCell<SessionTimezone>,
    /// Total number of optimization rules have been applied.
    total_rule_applied: RefCell<usize>,
    /// Store the configs can be overwritten in with clause
    /// if not specified, use the value from session variable.
    overwrite_options: OverwriteOptions,
    /// Mapping from iceberg table identifier to current snapshot id.
    /// Used to keep same snapshot id when multiple scans from the same iceberg table exist in a query.
    iceberg_snapshot_id_map: RefCell<HashMap<String, Option<i64>>>,
    /// Batch materialized view candidates for exact-match rewriting.
    batch_mview_candidates: RefCell<Vec<MaterializedViewCandidate>>,

    /// Whether this context plans a streaming job again without the pruning of the sub-plans
    /// proven empty, only to report what the pruning saves. The notices to the user are muted.
    stream_prune_baseline: Cell<bool>,
    /// Number of rules applied by the pruning of the sub-plans proven empty of a streaming plan.
    stream_prune_rule_applied: Cell<usize>,
    /// Whether `NarrowValueAggRule` or `NarrowValuePushRule` applied to the plan: the projections
    /// that narrow a value below a join are then kept there.
    values_narrowed: Cell<bool>,
    /// `batch_push_filters_below_group_topn` / `streaming_push_filters_below_group_topn`, set by
    /// the pipeline that plans the query: the predicate pushdown moves the conjuncts that read
    /// only group columns below a top-n per group or a deduplication.
    filters_below_group_topn: Cell<bool>,
    /// `streaming_preserve_mv_key`: the distribution key (names of visible columns) that the
    /// materialized view would have without the plan reductions, kept if still valid.
    preferred_mv_distribution: RefCell<Option<Vec<String>>>,

    /// `streaming_preserve_mv_key` with `streaming_reduce_stream_key`: the primary key (names of
    /// visible columns) that the materialized view would have without the plan reductions, tried
    /// first as its reduced stream key.
    preferred_mv_key: RefCell<Option<Vec<String>>>,

    /// `streaming_reduce_stream_key`: whether the streaming plan being generated is that of a
    /// materialized view, whose stream key may be reduced (not a sink, an index or a table).
    reduce_mv_stream_key: Cell<bool>,

    /// Fork, `streaming_mv_functional_dependencies`: the columns of the last streaming plan
    /// generated that are proven never `NULL`, recorded in the catalog of a materialized view.
    proven_non_null_columns: RefCell<Vec<usize>>,

    /// Fork, `streaming_extended_unique_keys`: the unique keys proven for the output of the last
    /// streaming plan generated, as columns of that plan, recorded in the catalog of a
    /// materialized view.
    proven_unique_keys: RefCell<Vec<Vec<usize>>>,

    /// Fork, `streaming_mv_functional_dependencies`: the functional dependencies (determining
    /// columns, determined columns) proven for the output of the last streaming plan generated,
    /// as columns of that plan, recorded in the catalog of a materialized view.
    proven_functional_dependencies: RefCell<Vec<(Vec<usize>, Vec<usize>)>>,

    /// Last assigned plan node ID.
    last_plan_node_id: Cell<i32>,
    /// Last assigned correlated ID.
    last_correlated_id: Cell<u32>,
    /// Last assigned expr display ID.
    last_expr_display_id: Cell<usize>,
    /// Last assigned watermark group ID.
    last_watermark_group_id: Cell<u32>,

    _phantom: PhantomUnsend,
}

#[derive(Clone, Debug)]
pub struct MaterializedViewCandidate {
    pub plan: LogicalPlanRef,
    pub table: Arc<TableCatalog>,
}

pub(in crate::optimizer) struct LastAssignedIds {
    last_plan_node_id: i32,
    last_correlated_id: u32,
    last_expr_display_id: usize,
    last_watermark_group_id: u32,
}

pub type OptimizerContextRef = Rc<OptimizerContext>;

impl OptimizerContext {
    /// Create a new [`OptimizerContext`] from the given [`HandlerArgs`], with empty
    /// [`ExplainOptions`].
    pub fn from_handler_args(handler_args: HandlerArgs) -> Self {
        Self::new(handler_args, ExplainOptions::default())
    }

    /// Create a new [`OptimizerContext`] from the given [`HandlerArgs`] and [`ExplainOptions`].
    pub fn new(mut handler_args: HandlerArgs, explain_options: ExplainOptions) -> Self {
        let session_timezone = RefCell::new(SessionTimezone::new(
            handler_args.session.config().timezone(),
        ));
        let overwrite_options = OverwriteOptions::new(&mut handler_args);
        Self {
            session_ctx: handler_args.session,
            sql: handler_args.sql,
            normalized_sql: handler_args.normalized_sql,
            explain_options,
            optimizer_trace: RefCell::new(vec![]),
            logical_explain: RefCell::new(None),
            with_options: handler_args.with_options,
            session_timezone,
            total_rule_applied: RefCell::new(0),
            overwrite_options,
            iceberg_snapshot_id_map: RefCell::new(HashMap::new()),
            batch_mview_candidates: RefCell::new(Vec::new()),
            stream_prune_baseline: Cell::new(false),
            stream_prune_rule_applied: Cell::new(0),
            values_narrowed: Cell::new(false),
            filters_below_group_topn: Cell::new(false),
            preferred_mv_distribution: RefCell::new(None),
            preferred_mv_key: RefCell::new(None),
            reduce_mv_stream_key: Cell::new(false),
            proven_non_null_columns: RefCell::new(vec![]),
            proven_unique_keys: RefCell::new(vec![]),
            proven_functional_dependencies: RefCell::new(vec![]),

            last_plan_node_id: Cell::new(RESERVED_ID_NUM.into()),
            last_correlated_id: Cell::new(0),
            last_expr_display_id: Cell::new(RESERVED_ID_NUM.into()),
            last_watermark_group_id: Cell::new(RESERVED_ID_NUM.into()),

            _phantom: Default::default(),
        }
    }

    #[cfg(test)]
    pub fn mock() -> OptimizerContextRef {
        Self {
            session_ctx: Arc::new(SessionImpl::mock()),
            sql: Arc::from(""),
            normalized_sql: "".to_owned(),
            explain_options: ExplainOptions::default(),
            optimizer_trace: RefCell::new(vec![]),
            logical_explain: RefCell::new(None),
            with_options: Default::default(),
            session_timezone: RefCell::new(SessionTimezone::new("UTC".into())),
            total_rule_applied: RefCell::new(0),
            overwrite_options: OverwriteOptions::default(),
            iceberg_snapshot_id_map: RefCell::new(HashMap::new()),
            batch_mview_candidates: RefCell::new(Vec::new()),
            stream_prune_baseline: Cell::new(false),
            stream_prune_rule_applied: Cell::new(0),
            values_narrowed: Cell::new(false),
            filters_below_group_topn: Cell::new(false),
            preferred_mv_distribution: RefCell::new(None),
            preferred_mv_key: RefCell::new(None),
            reduce_mv_stream_key: Cell::new(false),
            proven_non_null_columns: RefCell::new(vec![]),
            proven_unique_keys: RefCell::new(vec![]),
            proven_functional_dependencies: RefCell::new(vec![]),

            last_plan_node_id: Cell::new(0),
            last_correlated_id: Cell::new(0),
            last_expr_display_id: Cell::new(0),
            last_watermark_group_id: Cell::new(0),

            _phantom: Default::default(),
        }
        .into()
    }

    pub fn next_plan_node_id(&self) -> PlanNodeId {
        self.last_plan_node_id.update(|id| id + 1);
        PlanNodeId(self.last_plan_node_id.get())
    }

    pub fn next_correlated_id(&self) -> CorrelatedId {
        self.last_correlated_id.update(|id| id + 1);
        self.last_correlated_id.get()
    }

    pub fn next_expr_display_id(&self) -> usize {
        self.last_expr_display_id.update(|id| id + 1);
        self.last_expr_display_id.get()
    }

    pub fn next_watermark_group_id(&self) -> WatermarkGroupId {
        self.last_watermark_group_id.update(|id| id + 1);
        self.last_watermark_group_id.get()
    }

    pub(in crate::optimizer) fn backup_elem_ids(&self) -> LastAssignedIds {
        LastAssignedIds {
            last_plan_node_id: self.last_plan_node_id.get(),
            last_correlated_id: self.last_correlated_id.get(),
            last_expr_display_id: self.last_expr_display_id.get(),
            last_watermark_group_id: self.last_watermark_group_id.get(),
        }
    }

    /// This should only be called in [`crate::optimizer::plan_node::reorganize_elements_id`].
    pub(in crate::optimizer) fn reset_elem_ids(&self) {
        self.last_plan_node_id.set(0);
        self.last_correlated_id.set(0);
        self.last_expr_display_id.set(0);
        self.last_watermark_group_id.set(0);
    }

    pub(in crate::optimizer) fn restore_elem_ids(&self, backup: LastAssignedIds) {
        self.last_plan_node_id.set(backup.last_plan_node_id);
        self.last_correlated_id.set(backup.last_correlated_id);
        self.last_expr_display_id.set(backup.last_expr_display_id);
        self.last_watermark_group_id
            .set(backup.last_watermark_group_id);
    }

    pub fn add_rule_applied(&self, num: usize) {
        *self.total_rule_applied.borrow_mut() += num;
    }

    pub fn total_rule_applied(&self) -> usize {
        *self.total_rule_applied.borrow()
    }

    /// Plan without the pruning of the sub-plans proven empty, see `stream_prune_baseline`.
    pub fn set_stream_prune_baseline(&self) {
        self.stream_prune_baseline.set(true);
    }

    pub fn is_stream_prune_baseline(&self) -> bool {
        self.stream_prune_baseline.get()
    }

    pub fn add_stream_prune_rule_applied(&self, num: usize) {
        self.stream_prune_rule_applied
            .set(self.stream_prune_rule_applied.get() + num);
    }

    pub fn stream_prune_rule_applied(&self) -> usize {
        self.stream_prune_rule_applied.get()
    }

    /// See `values_narrowed`.
    pub fn set_values_narrowed(&self) {
        self.values_narrowed.set(true);
    }

    pub fn values_narrowed(&self) -> bool {
        self.values_narrowed.get()
    }

    /// See `filters_below_group_topn`.
    pub fn set_filters_below_group_topn(&self, enabled: bool) {
        self.filters_below_group_topn.set(enabled);
    }

    pub fn filters_below_group_topn(&self) -> bool {
        self.filters_below_group_topn.get()
    }

    /// A new context for the same statement, that plans the job again without the plan
    /// reductions (`stream_prune_baseline`), e.g. to find the key it would have without them.
    pub fn new_stream_prune_baseline(&self) -> Self {
        let mut context = Self::new(
            HandlerArgs {
                session: self.session_ctx.clone(),
                sql: self.sql.clone(),
                normalized_sql: self.normalized_sql.clone(),
                with_options: self.with_options.clone(),
            },
            ExplainOptions::default(),
        );
        // The options of the `WITH` clause that `new` would have extracted are already extracted.
        context.overwrite_options = self.overwrite_options.clone();
        context.set_stream_prune_baseline();
        context
    }

    /// See `proven_unique_keys`.
    pub fn set_proven_unique_keys(&self, keys: Vec<Vec<usize>>) {
        *self.proven_unique_keys.borrow_mut() = keys;
    }

    pub fn proven_unique_keys(&self) -> Vec<Vec<usize>> {
        self.proven_unique_keys.borrow().clone()
    }

    /// See `proven_functional_dependencies`.
    pub fn set_proven_functional_dependencies(&self, fds: Vec<(Vec<usize>, Vec<usize>)>) {
        *self.proven_functional_dependencies.borrow_mut() = fds;
    }

    pub fn proven_functional_dependencies(&self) -> Vec<(Vec<usize>, Vec<usize>)> {
        self.proven_functional_dependencies.borrow().clone()
    }

    /// See `preferred_mv_distribution`.
    pub fn set_preferred_mv_distribution(&self, columns: Vec<String>) {
        *self.preferred_mv_distribution.borrow_mut() = Some(columns);
    }

    pub fn preferred_mv_distribution(&self) -> Option<Vec<String>> {
        self.preferred_mv_distribution.borrow().clone()
    }

    /// See `preferred_mv_key`.
    pub fn set_preferred_mv_key(&self, columns: Vec<String>) {
        *self.preferred_mv_key.borrow_mut() = Some(columns);
    }

    pub fn preferred_mv_key(&self) -> Option<Vec<String>> {
        self.preferred_mv_key.borrow().clone()
    }

    /// See `reduce_mv_stream_key`.
    pub fn set_reduce_mv_stream_key(&self, value: bool) {
        self.reduce_mv_stream_key.set(value);
    }

    pub fn reduce_mv_stream_key(&self) -> bool {
        self.reduce_mv_stream_key.get()
    }

    /// See `proven_non_null_columns`.
    pub fn set_proven_non_null_columns(&self, columns: Vec<usize>) {
        *self.proven_non_null_columns.borrow_mut() = columns;
    }

    pub fn proven_non_null_columns(&self) -> Vec<usize> {
        self.proven_non_null_columns.borrow().clone()
    }

    pub fn is_explain_verbose(&self) -> bool {
        self.explain_options.verbose
    }

    pub fn is_explain_trace(&self) -> bool {
        self.explain_options.trace
    }

    fn is_explain_logical(&self) -> bool {
        self.explain_options.explain_type == ExplainType::Logical
    }

    pub fn trace(&self, str: impl Into<String>) {
        // If explain type is logical, do not store the trace for any optimizations beyond logical.
        if self.is_explain_logical() && self.logical_explain.borrow().is_some() {
            return;
        }
        let mut optimizer_trace = self.optimizer_trace.borrow_mut();
        let string = str.into();
        tracing::info!(target: "explain_trace", "\n{}", string);
        optimizer_trace.push(string);
        optimizer_trace.push("\n".to_owned());
    }

    pub fn warn_to_user(&self, str: impl Into<String>) {
        if self.is_stream_prune_baseline() {
            // Already sent while planning the job itself.
            return;
        }
        self.session_ctx().notice_to_user(str);
    }

    fn explain_plan_impl(&self, plan: &impl Explain) -> String {
        match self.explain_options.explain_format {
            ExplainFormat::Text => plan.explain_to_string(),
            ExplainFormat::Json => plan.explain_to_json(),
            ExplainFormat::Xml => plan.explain_to_xml(),
            ExplainFormat::Yaml => plan.explain_to_yaml(),
            ExplainFormat::Dot => plan.explain_to_dot(),
        }
    }

    pub fn may_store_explain_logical(&self, plan: &LogicalPlanRef) {
        if self.is_explain_logical() {
            let str = self.explain_plan_impl(plan);
            *self.logical_explain.borrow_mut() = Some(str);
        }
    }

    pub fn take_logical(&self) -> Option<String> {
        self.logical_explain.borrow_mut().take()
    }

    pub fn take_trace(&self) -> Vec<String> {
        self.optimizer_trace.borrow_mut().drain(..).collect()
    }

    pub fn with_options(&self) -> &WithOptions {
        &self.with_options
    }

    pub fn overwrite_options(&self) -> &OverwriteOptions {
        &self.overwrite_options
    }

    pub fn add_batch_mview_candidate(&self, table: Arc<TableCatalog>, plan: LogicalPlanRef) {
        self.batch_mview_candidates
            .borrow_mut()
            .push(MaterializedViewCandidate { plan, table });
    }

    pub fn batch_mview_candidates(&self) -> std::cell::Ref<'_, Vec<MaterializedViewCandidate>> {
        self.batch_mview_candidates.borrow()
    }

    pub fn session_ctx(&self) -> &Arc<SessionImpl> {
        &self.session_ctx
    }

    pub fn batch_plan_dml_wait_persistence(&self) -> bool {
        let session_config = self.session_ctx.config();
        !session_config.implicit_flush() && session_config.dml_wait_persistence()
    }

    /// Return the original SQL.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Return the normalized SQL.
    pub fn normalized_sql(&self) -> &str {
        &self.normalized_sql
    }

    pub fn session_timezone(&self) -> RefMut<'_, SessionTimezone> {
        self.session_timezone.borrow_mut()
    }

    pub fn get_session_timezone(&self) -> String {
        self.session_timezone.borrow().timezone()
    }

    pub fn iceberg_snapshot_id_map(&self) -> RefMut<'_, HashMap<String, Option<i64>>> {
        self.iceberg_snapshot_id_map.borrow_mut()
    }
}

impl std::fmt::Debug for OptimizerContext {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "QueryContext {{ sql = {}, explain_options = {}, with_options = {:?}, last_plan_node_id = {}, last_correlated_id = {} }}",
            self.sql,
            self.explain_options,
            self.with_options,
            self.last_plan_node_id.get(),
            self.last_correlated_id.get(),
        )
    }
}
