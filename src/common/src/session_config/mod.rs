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

mod iceberg_query_storage_mode;
mod locality_backfill_expressions;
mod locality_backfill_mode;
mod non_zero64;
mod opt;
pub mod parallelism;
mod query_mode;
mod search_path;
pub mod sink_decouple;
mod statement_timeout;
mod transaction_isolation_level;
mod visibility_mode;

use anyhow::Context;
use chrono_tz::Tz;
pub use iceberg_query_storage_mode::IcebergQueryStorageMode;
use itertools::Itertools;
pub use locality_backfill_expressions::LocalityBackfillExpressions;
pub use locality_backfill_mode::LocalityBackfillMode;
pub use opt::OptionConfig;
pub use query_mode::QueryMode;
use risingwave_common_proc_macro::{ConfigDoc, SessionConfig};
pub use search_path::{SearchPath, USER_NAME_WILD_CARD};
use serde::{Deserialize, Serialize};
pub use statement_timeout::StatementTimeout;
use thiserror::Error;

use self::non_zero64::ConfigNonZeroU64;
use crate::config::mutate::TomlTableMutateExt;
use crate::config::streaming::{CacheRefillPolicy, JoinEncodingType, OverWindowCachePolicy};
use crate::config::{ConfigMergeError, StreamingConfig, merge_streaming_config_section};
use crate::hash::VirtualNode;
use crate::session_config::parallelism::{ConfigBackfillParallelism, ConfigParallelism};
use crate::session_config::sink_decouple::SinkDecouple;
use crate::session_config::transaction_isolation_level::IsolationLevel;
pub use crate::session_config::visibility_mode::VisibilityMode;
use crate::{PG_VERSION, SERVER_ENCODING, SERVER_VERSION_NUM, STANDARD_CONFORMING_STRINGS};

pub const SESSION_CONFIG_LIST_SEP: &str = ", ";

#[derive(Error, Debug)]
pub enum SessionConfigError {
    #[error("Invalid value `{value}` for `{entry}`")]
    InvalidValue {
        entry: &'static str,
        value: String,
        source: anyhow::Error,
    },

    #[error("Unrecognized config entry `{0}`")]
    UnrecognizedEntry(String),
}

type SessionConfigResult<T> = std::result::Result<T, SessionConfigError>;

const AUTO_LOCALITY_BACKFILL_MIN_SIZE: u64 = 10 * 1024 * 1024 * 1024;

fn default_auto_locality_backfill_min_size() -> u64 {
    AUTO_LOCALITY_BACKFILL_MIN_SIZE
}

fn default_legacy_locality_backfill_mode() -> LocalityBackfillMode {
    LocalityBackfillMode::Always
}

// NOTE(kwannoel): We declare it separately as a constant,
// otherwise seems like it can't infer the type of -1 when written inline.
const DISABLE_BACKFILL_RATE_LIMIT: i32 = -1;
const DISABLE_SOURCE_RATE_LIMIT: i32 = -1;
const DISABLE_DML_RATE_LIMIT: i32 = -1;
const DISABLE_SINK_RATE_LIMIT: i32 = -1;

/// Default to bypass cluster limits iff in debug mode.
const BYPASS_CLUSTER_LIMITS: bool = cfg!(debug_assertions);

/// This is the Session Config of RisingWave.
///
/// All config entries implement `Display` and `FromStr` for getter and setter, to be read and
/// altered within a session.
///
/// Users can change the default value of a configuration entry using `ALTER SYSTEM SET`. To
/// facilitate this, a `serde` implementation is used as the wire format for retrieving initial
/// configurations and updates from the meta service. It's important to note that the meta
/// service stores the overridden value of each configuration entry per row with `Display` in
/// the meta store, rather than using the `serde` format. However, we still delegate the `serde`
/// impl of all fields to `Display`/`FromStr` to make it consistent.
#[serde_with::apply(_ => #[serde_as(as = "serde_with::DisplayFromStr")] )]
#[serde_with::serde_as]
#[derive(Clone, Debug, Deserialize, Serialize, SessionConfig, ConfigDoc, PartialEq)]
pub struct SessionConfig {
    /// If `RW_IMPLICIT_FLUSH` is on, then every INSERT/UPDATE/DELETE statement will block
    /// until the entire dataflow is refreshed. In other words, every related table & MV will
    /// be able to see the write.
    #[parameter(default = false, alias = "rw_implicit_flush")]
    implicit_flush: bool,

    /// If `DML_WAIT_PERSISTENCE` is on, then every INSERT/UPDATE/DELETE statement waits until
    /// the transaction is included in a checkpoint. This is ignored when `IMPLICIT_FLUSH` is on.
    #[parameter(default = false)]
    dml_wait_persistence: bool,

    /// If `CREATE_COMPACTION_GROUP_FOR_MV` is on, dedicated compaction groups will be created in
    /// MV creation.
    #[parameter(default = false)]
    create_compaction_group_for_mv: bool,

    /// A temporary config variable to force query running in either local or distributed mode.
    /// The default value is auto which means let the system decide to run batch queries in local
    /// or distributed mode automatically.
    #[parameter(default = QueryMode::default())]
    query_mode: QueryMode,

    /// For Iceberg engine tables, which storage to use for batch SELECT: Iceberg (columnar) or
    /// Hummock (row). Only affects batch SELECT on tables with ENGINE = ICEBERG.
    #[parameter(default = IcebergQueryStorageMode::default())]
    iceberg_query_storage_mode: IcebergQueryStorageMode,

    /// Sets the number of digits displayed for floating-point values.
    /// See <https://www.postgresql.org/docs/current/runtime-config-client.html#:~:text=for%20more%20information.-,extra_float_digits,-(integer)>
    #[parameter(default = 1)]
    extra_float_digits: i32,

    /// Sets the application name to be reported in statistics and logs.
    /// See <https://www.postgresql.org/docs/14/runtime-config-logging.html#:~:text=What%20to%20Log-,application_name,-(string)>
    #[parameter(default = "", flags = "REPORT")]
    application_name: String,

    /// It is typically set by an application upon connection to the server.
    /// see <https://www.postgresql.org/docs/current/runtime-config-client.html#GUC-DATESTYLE>
    #[parameter(default = "", rename = "datestyle")]
    date_style: String,

    /// Force the use of lookup join instead of hash join when possible for local batch execution.
    #[parameter(default = true, alias = "rw_batch_enable_lookup_join")]
    batch_enable_lookup_join: bool,

    /// Enable usage of sortAgg instead of hash agg when order property is satisfied in batch
    /// execution
    #[parameter(default = true, alias = "rw_batch_enable_sort_agg")]
    batch_enable_sort_agg: bool,

    /// Enable distributed DML, so an insert, delete, and update statement can be executed in a distributed way (e.g. running in multiple compute nodes).
    /// No atomicity guarantee in this mode. Its goal is to gain the best ingestion performance for initial batch ingestion where users always can drop their table when failure happens.
    #[parameter(default = false, rename = "batch_enable_distributed_dml")]
    batch_enable_distributed_dml: bool,

    /// Evaluate expression in strict mode for batch queries.
    /// If set to false, an expression failure will not cause an error but leave a null value
    /// on the result set.
    #[parameter(default = true)]
    batch_expr_strict_mode: bool,

    /// The max gap allowed to transform small range scan into multi point lookup.
    #[parameter(default = 8)]
    max_split_range_gap: i32,

    /// Sets the order in which schemas are searched when an object (table, data type, function, etc.)
    /// is referenced by a simple name with no schema specified.
    /// See <https://www.postgresql.org/docs/14/runtime-config-client.html#GUC-SEARCH-PATH>
    #[parameter(default = SearchPath::default())]
    search_path: SearchPath,

    /// If `VISIBILITY_MODE` is all, we will support querying data without checkpoint.
    #[parameter(default = VisibilityMode::default())]
    visibility_mode: VisibilityMode,

    /// See <https://www.postgresql.org/docs/current/transaction-iso.html>
    #[parameter(default = IsolationLevel::default())]
    transaction_isolation: IsolationLevel,

    /// Select as of specific epoch.
    /// Sets the historical epoch for querying data. If 0, querying latest data.
    #[parameter(default = ConfigNonZeroU64::default())]
    query_epoch: ConfigNonZeroU64,

    /// Session timezone. Defaults to UTC.
    #[parameter(default = "UTC", check_hook = check_timezone)]
    timezone: String,

    /// The execution parallelism for streaming queries, including tables, materialized views,
    /// indexes, and sinks. Defaults to `default`, which preserves the legacy adaptive
    /// scheduling behavior during effective resolution.
    #[parameter(default = ConfigParallelism::Default, flags = "SESSION_INIT")]
    streaming_parallelism: ConfigParallelism,

    /// Specific parallelism for backfill. Only `default` and a fixed positive integer are
    /// supported here. Adaptive backfill strategies are deferred to a later change.
    #[parameter(
        default = ConfigBackfillParallelism::Default,
        check_hook = check_streaming_parallelism_for_backfill,
        flags = "SESSION_INIT"
    )]
    streaming_parallelism_for_backfill: ConfigBackfillParallelism,

    /// Specific parallelism for table. Defaults to `default`, which preserves the legacy
    /// bounded adaptive behavior only when the global parallelism itself remains `default`.
    /// Otherwise it follows the explicit global parallelism.
    #[parameter(default = ConfigParallelism::Default, flags = "SESSION_INIT")]
    streaming_parallelism_for_table: ConfigParallelism,

    /// Specific parallelism for sink. By default, it will fall back to `STREAMING_PARALLELISM`.
    #[parameter(default = ConfigParallelism::Default, flags = "SESSION_INIT")]
    streaming_parallelism_for_sink: ConfigParallelism,

    /// Specific parallelism for index. By default, it will fall back to `STREAMING_PARALLELISM`.
    #[parameter(default = ConfigParallelism::Default, flags = "SESSION_INIT")]
    streaming_parallelism_for_index: ConfigParallelism,

    /// Specific parallelism for source. Defaults to `default`, which preserves the legacy
    /// bounded adaptive behavior only when the global parallelism itself remains `default`.
    /// Otherwise it follows the explicit global parallelism.
    #[parameter(default = ConfigParallelism::Default, flags = "SESSION_INIT")]
    streaming_parallelism_for_source: ConfigParallelism,

    /// Specific parallelism for materialized view. By default, it will fall back to `STREAMING_PARALLELISM`.
    #[parameter(default = ConfigParallelism::Default, flags = "SESSION_INIT")]
    streaming_parallelism_for_materialized_view: ConfigParallelism,

    /// Enable delta join for streaming queries. Defaults to false.
    #[parameter(default = false, alias = "rw_streaming_enable_delta_join")]
    streaming_enable_delta_join: bool,

    /// Enable bushy join for streaming queries. Defaults to true.
    #[parameter(default = true, alias = "rw_streaming_enable_bushy_join")]
    streaming_enable_bushy_join: bool,

    /// Force filtering to be done inside the join whenever there's a choice between optimizations.
    /// Defaults to false.
    #[parameter(default = false, alias = "rw_streaming_force_filter_inside_join")]
    streaming_force_filter_inside_join: bool,

    /// Plan exactly, in a new streaming job, a `NOT IN` over a correlated subquery whose
    /// correlated conditions have no equality (`x NOT IN (SELECT y FROM t WHERE t.a > outer.b)`)
    /// when `x` or `y` may be `NULL`. That needs a nested-loop anti join, which streaming jobs do
    /// not support: such a job then fails to plan. Off, such a `NOT IN` keeps the anti join on
    /// `x = y`, which keeps the rows whose `x` is `NULL` and ignores the `NULL` values of `y`.
    /// Other `NOT IN` subqueries are always planned exactly. Defaults to false.
    #[parameter(default = false)]
    streaming_exact_not_in_without_equality: bool,

    /// Deprecated. Arrangement backfill is always used as the fallback backfill type for new
    /// streaming jobs, and this setting is ignored.
    #[parameter(
        default = true,
        deprecated = "The session variable STREAMING_USE_ARRANGEMENT_BACKFILL has been deprecated and is ignored. Arrangement backfill is always used as the fallback backfill type for new streaming jobs."
    )]
    streaming_use_arrangement_backfill: bool,

    #[parameter(default = true)]
    streaming_use_snapshot_backfill: bool,

    /// Enable serverless backfill for streaming queries. Defaults to false.
    #[parameter(default = false)]
    enable_serverless_backfill: bool,

    /// Allow `jsonb` in stream key
    #[parameter(default = false, alias = "rw_streaming_allow_jsonb_in_stream_key")]
    streaming_allow_jsonb_in_stream_key: bool,

    /// Unsafe: allow impure expressions on non-append-only streams without materialization.
    ///
    /// This may lead to inconsistent results or panics due to re-evaluation on updates/retracts.
    #[parameter(default = false)]
    streaming_unsafe_allow_unmaterialized_impure_expr: bool,

    /// Unsafe: allow an upsert sink to use downstream primary-key columns that are not part of
    /// the upstream stream key.
    ///
    /// This may leave stale rows in the downstream system if a downstream primary-key column
    /// changes without the upsert stream providing its old value.
    #[parameter(default = false)]
    streaming_unsafe_allow_upsert_sink_pk_mismatch: bool,

    /// Remove from the plan of a new streaming job the sub-plans that are proven to never
    /// produce a row, e.g. below a filter such as `x IS NULL AND x = 1` or `'b' = 'a'`, so that
    /// their fragments, backfills and states are not created. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_prune_empty_relation: bool,

    /// Remove from the plan of a new streaming job the operators that the unique keys of their
    /// inputs make useless: an outer join whose optional side is not used and is unique on the
    /// join columns, an aggregation, top-n or dedup whose groups hold exactly one row. The
    /// result then relies on these keys being exact. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_simplify_on_unique_key: bool,

    /// Remove from the plan of a new streaming job a join that looks up, by its key, a row of a
    /// table that the other side of the join already carries: several joins of the same table on
    /// its key from the same columns become one. The result then relies on the key of the table
    /// being exact. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_merge_repeated_lookups: bool,

    /// In the plan of a new streaming job, remove what only adds duplicates that a consumer above
    /// does not see: the default branch of a top-1 per key over a union, when the other side of
    /// the join that reads the top-1 already carries its row (`TopOneDefaultBranchRule`), and the
    /// left outer joins whose right side is not used below an operator that depends only on the
    /// set of its input rows: `min`, `max`, `bool_and`, `bool_or` or `DISTINCT` aggregations, a
    /// top-1 per group whose tied rows are equal, the right side of a semi or anti join
    /// (`UnusedJoinUnderDedupRule`). Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_merge_lookups_under_dedup: bool,

    /// In the plan of a new streaming job, join once, above a `UNION ALL`, the table that several
    /// of its branches join on the same columns: the table is scanned once and its join state is
    /// kept once. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_factor_union_join: bool,

    /// In the plan of a new streaming job, turn a correlated subquery that aggregates the rows
    /// equal to columns of the outer row (`EXISTS`, `count`, `min`, `ARRAY(...)`, ...) into a left
    /// join with the aggregation grouped by those columns, instead of re-reading the outer side to
    /// build the set of its distinct values. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_simplify_subquery_unnesting: bool,

    // Batch counterparts of `streaming_prune_empty_relation`, `streaming_simplify_on_unique_key`
    // and `streaming_merge_repeated_lookups` (rules `ColumnFactsSimplifyRule`,
    // `UnusedOuterJoinEliminateRule`, `AggOnKeyEliminateRule` and `RepeatedLookupMergeRule`).
    /// In the plan of a batch query, simplify the predicates and projections with what is known
    /// about the columns (constants, columns that are never `NULL`, `NOT NULL` constraints of
    /// tables), and remove the sub-plans whose predicates can never be true. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_simplify_column_facts: bool,

    /// In the plan of a batch query, remove the operators that the unique keys of their inputs
    /// make useless: an outer join whose optional side is not used and is unique on the join
    /// columns, an aggregation, `DISTINCT`, `DISTINCT ON` or dedup whose groups hold exactly one
    /// row. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_simplify_on_unique_key: bool,

    /// In the plan of a batch query, remove a join that looks up, by its key, a row of a table that
    /// the other side of the join already carries: several joins of the same table on its key from
    /// the same columns become one. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_merge_repeated_lookups: bool,

    /// In a batch query, find the duplicates of a column compared with its `lag` over a window
    /// ordered by it (`x = lag(x) OVER (ORDER BY x)`) by counting the rows of each value, grouped
    /// and distributed by the column, instead of sorting each window partition on one node. Only
    /// when nothing else of the rows is read. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_rewrite_lag_duplicates: bool,

    // Batch counterparts of `streaming_simplify_subquery_unnesting`,
    // `streaming_unnest_lateral_functions`, `streaming_factor_union_join` and
    // `streaming_merge_union_scans` (the same rules, in the batch optimizer).
    /// In a batch query, turn a correlated subquery that aggregates the rows equal to columns of
    /// the outer row (`EXISTS`, `count`, `min`, `ARRAY(...)`, ...) into a left join with the
    /// aggregation grouped by those columns, instead of re-reading the outer side to build the
    /// set of its distinct values. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_simplify_subquery_unnesting: bool,

    /// In a batch query, evaluate on each outer row a correlated subquery that reads no table,
    /// only columns of the outer row through set-returning functions, instead of re-reading the
    /// outer side to build the set of its distinct values; and compute on each row of a table an
    /// aggregation of rows derived from it that the table is joined back with on its key.
    /// Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_unnest_lateral_functions: bool,

    /// In a batch query, compute on each row of a relation (a table, or a shared sub-plan with a
    /// proven unique key) an aggregation of rows derived from it, grouped by its key, that the
    /// relation is joined back with on that key: the relation is read once and the join is
    /// removed, also through two stacked aggregations and with `DISTINCT` aggregates. Defaults to
    /// false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_fold_key_self_join: bool,

    /// The same as `streaming_group_key_star_joins`, for batch queries. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_group_key_star_joins: bool,

    /// In a batch query, join once, above a `UNION ALL`, the relation that several of its branches
    /// join on the same columns: the relation is read once. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_factor_union_join: bool,

    /// In a batch query, read once the table that several branches of a `UNION ALL` read, each
    /// with its own filter and projection: one scan, one copy of each row per branch, and the
    /// filter and projection of each branch applied to its copies. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_merge_union_scans: bool,

    /// Order the inner joins of a batch query by the estimated number of rows of the tables (from
    /// the storage statistics) and of the intermediate results, instead of the heuristic order. A
    /// join whose inputs are not all covered by statistics keeps the heuristic order. Defaults to
    /// false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_cost_based_join_ordering: bool,

    /// Cardinality feedback of batch queries: count the rows output by the scans, filters, joins
    /// and aggregations of each batch query, and keep, in the memory of the frontend, how they
    /// compare with the estimates of the planner, by fingerprint of the sub-plan (system view
    /// `rw_catalog.rw_batch_cardinality_feedback`). It only observes: the plans do not change.
    /// Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_cardinality_feedback: bool,

    /// Cardinality feedback learning of batch queries: keep the ratios measured by the
    /// cardinality feedback (filter selectivity, groups per input row of an aggregation, join
    /// output per row of its larger input) by sub-plan, and use them in the estimates of the
    /// cost-based join ordering (`batch_cost_based_join_ordering`) and in the limit of the top-n
    /// per group (`batch_over_window_to_topn`) instead of fixed guesses. Batch queries are observed
    /// as with `batch_cardinality_feedback`. A plan changes only when the learned estimates make
    /// it clearly cheaper. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_cardinality_feedback_learning: bool,

    /// In the plan of a new streaming job, read once the table that several branches of a
    /// `UNION ALL` read, each with its own filter and projection: one scan, one copy of each row
    /// per branch, and the filter and projection of each branch applied to its copies. Defaults to
    /// true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_merge_union_scans: bool,

    /// In the plan of a new streaming job, merge an aggregation over another aggregation into one
    /// aggregation of the input of the inner one, when the outer one groups by inner group key
    /// columns and its aggregates can be computed from the input (`sum` of `sum`, `sum` of
    /// `count`, `min` of `min`, a dedup below a distinct count...). Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_merge_stacked_aggregations: bool,

    /// In the plan of a new streaming job, share again, at the end of the optimization, the
    /// stateful sub-plans that became identical only after predicate pushdown, subquery unnesting
    /// and column pruning: they are computed once instead of once per copy. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_share_identical_subplans: bool,

    /// In the plan of a new streaming job, evaluate on each outer row a correlated subquery that
    /// reads no table, only columns of the outer row through set-returning functions (`LEFT JOIN
    /// LATERAL`, `ARRAY(SELECT srf(..))`, an aggregate or a window over them), instead of
    /// re-reading the outer side to build the set of its distinct values. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_unnest_lateral_functions: bool,

    /// In the plan of a new streaming job, compute on each row of a relation (a table, or a shared
    /// sub-plan with a proven unique key) an aggregation of rows derived from it, grouped by its
    /// key, that the relation is joined back with on that key: the relation is read once and the
    /// join, which kept both copies of the rows in its state, is removed, also through two stacked
    /// aggregations and with `DISTINCT` aggregates. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_fold_key_self_join: bool,

    /// In the plan of a new streaming job, join together on the key, with full outer joins, the
    /// right sides of consecutive left outer joins on the same key column of the preserved side,
    /// then join the preserved side once: its rows are kept in the state of one join instead of
    /// one per join. Only when the preserved side is wider than the right sides. Defaults to
    /// false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_group_key_star_joins: bool,

    /// In the plan of a new streaming job, read once, in a shared scan, a table that several
    /// branches of a union scan below a join, a table function or anything else: each branch
    /// filters and projects the shared scan as its own scan did. Fewer scans and backfills, but
    /// one more fragment per shared scan. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_share_union_scans: bool,

    /// In the plan of a new streaming job, under a "status ladder" (`row_number() OVER (PARTITION
    /// BY key ORDER BY priority) = 1` over a `UNION ALL` of branches that output the key and
    /// literals), replace the branches that filter and project the same relation with one branch
    /// that picks the best of them with a `CASE`, and remove the top-n when nothing else is left
    /// and the relation is unique on the key. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_status_ladder_case: bool,

    /// The same as `streaming_status_ladder_case`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_status_ladder_case: bool,

    // Late reductions of batch plans: the key reductions run again after the stages that create
    // aggregations, and `row_number()` top-n windows become group top-n.
    /// In a batch query, run the simplifications enabled by `batch_simplify_column_facts`,
    /// `batch_simplify_on_unique_key` and `batch_merge_repeated_lookups` a second time, after the
    /// window functions, `UNION` and distinct aggregates are converted (they create aggregations
    /// that the first pass never sees), for at most two rounds. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_reduce_keys_after_conversions: bool,

    /// In a batch query, turn `row_number() OVER (PARTITION BY .. ORDER BY ..) <= n` (or `= 1`)
    /// into a top-n per group instead of sorting all the rows and numbering them. Only for a
    /// small `n` (at most 10 rows per group), because the top-n keeps its groups in memory and
    /// cannot spill, unlike the sort. Not when the query reads an Iceberg table that the DataFusion
    /// engine runs. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_over_window_to_topn: bool,

    // Rule `NullKeyJoinRule`.
    /// In the plan of a new streaming job, remove the join whose condition compares with `=` a
    /// column that a filter below requires to be `NULL` (`c IS NULL`): no row can match. The
    /// join, or its optional side, becomes an empty relation. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_simplify_null_join_keys: bool,

    /// The same as `streaming_simplify_null_join_keys`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_simplify_null_join_keys: bool,

    // Rules `NarrowValueAggRule` and `NarrowValuePushRule`.
    /// In the plan of a new streaming job, when the result of `first_value`, `last_value` or
    /// `internal_last_seen_value` is only read through deterministic functions that cannot fail
    /// (`->>`, `->`, comparisons, `CASE`...), aggregate those functions of the value instead of the
    /// whole value (`f(last_value(x ORDER BY k))` becomes `last_value(f(x) ORDER BY k)`, several of
    /// them packed in one row), and move them into the branches of a `UNION ALL` and into the side
    /// of a join that the value comes from: the states keep the narrow value only. Defaults to
    /// false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_narrow_value_aggregates: bool,

    /// The same as `streaming_narrow_value_aggregates`, for batch queries: the aggregations, joins
    /// and exchanges carry the narrow value only. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_narrow_value_aggregates: bool,

    // `BatchUnion::to_distributed_with_required`.
    /// In a distributed batch query, run a `UNION ALL` in parallel tasks instead of gathering all
    /// its inputs into one task: each input is sent to the tasks by a hash of the columns that the
    /// operator above needs (the group key of an aggregation, the key of a join), or of all the
    /// columns, and the operator above then needs no exchange of its own. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_distributed_union: bool,

    // Revocable memory of batch queries (`query_memory.rs`).
    /// In a distributed batch query, an operator that cannot spill to disk (top-n per group,
    /// lookup join, nested loop join...) and must wait for memory asks the spillable operators of
    /// the same query (hash aggregation, hash join, sort) to spill: they stop growing beyond the
    /// memory reserved for each of them, so the next of them that needs more writes its state to
    /// disk and gives back its memory, which the waiting operator takes. Without it, the operator
    /// only waits for other queries to release memory, and fails when none can. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_spill_on_memory_wait: bool,

    // Memory of batch exchanges (`output_buffer.rs`, `hash_shuffle_channel.rs`).
    /// In a distributed batch query, a hash exchange copies the rows of each consumer into chunks
    /// of their own, sent when full, instead of sending each consumer the whole chunk with the
    /// visibility of its rows. Each consumer then holds only its rows, in full chunks, at the cost
    /// of one copy of each row. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_compact_shuffle_output: bool,

    /// In a distributed batch query, the memory, in MB, that the chunks waiting in the output
    /// channels of a task may use, on top of their number per channel: a task whose consumers are
    /// slow then waits before it sends more. The chunks are counted in the memory of the query
    /// whether or not they are bounded. 0 for no bound. Defaults to 0.
    #[parameter(default = 0u32, flags = "SESSION_INIT")]
    batch_exchange_buffer_max_mb: u32,

    // Memory of the storage reads of batch scans (`scan_memory.rs`).
    /// In a batch query, the memory, in MB, of decoded blocks that the storage iterators of one
    /// table scan may hold before they stop prefetching and read one block at a time. The blocks
    /// are counted in the memory of the query whether or not they are bounded. 0 for no budget.
    /// Defaults to 0.
    #[parameter(default = 0u32, flags = "SESSION_INIT")]
    batch_scan_prefetch_budget_mb: u32,

    /// In a batch query, the storage iterators of a table scan stop prefetching and read one
    /// block at a time while the memory of the query, or the batch memory of the node, is over its
    /// limit. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_scan_prefetch_within_query_limit: bool,

    /// In a batch query, once the consumers of a task have not read its output for this many
    /// milliseconds, the table scans of the task drop the blocks they prefetched and do not
    /// prefetch until the output moves again. 0 for never. Defaults to 0.
    #[parameter(default = 0u32, flags = "SESSION_INIT")]
    batch_scan_release_prefetch_after_ms: u32,

    /// In a batch query, a table scan that does not need the order of the table keeps at most
    /// this many vnode iterators open at once, opening the next vnode when one is exhausted,
    /// instead of opening all the vnodes of the scan at once. 0 for all at once. Defaults to 0.
    #[parameter(default = 0u32, flags = "SESSION_INIT")]
    batch_scan_max_open_vnode_iterators: u32,

    /// In a batch query, a table scan that does not need the order of the table opens its vnode
    /// iterators one after another, and opens the next one only while the memory of the query and
    /// the batch memory of the node are under their limits (always at least one open). Over the
    /// limits, the blocks held by the scan shrink as its open iterators finish, instead of growing
    /// with the number of its vnodes. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_scan_adaptive_vnode_iterators: bool,

    // Batch spool (`share_identical_batch_subplans`).
    /// In a batch query, compute once per task the identical sub-plans of a stage that aggregate
    /// or join, keep their rows in memory (spilled to disk when the memory of the query is
    /// short), and read them again for each other copy. Only deterministic sub-plans that read
    /// tables. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_share_identical_subplans: bool,

    // Rule `LimitUnionJoinPushDownRule`.
    /// In a batch query, put a copy of a `LIMIT` (or of an `ORDER BY .. LIMIT`) into each branch of
    /// a `UNION ALL` below it, and into the side of a left or right join that keeps all its rows
    /// (a top-n only when it is ordered by columns of that side), with `LIMIT n + OFFSET` rows;
    /// the limit itself stays above. Not through `UNION`, inner, semi, anti or full joins, nor
    /// through a filter. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_push_down_limit: bool,

    // Rule `BatchLimitDistinctRule`, operator `BatchLimitDistinct`.
    /// In a batch query, read the distinct rows under a `LIMIT` (`SELECT DISTINCT .. LIMIT n`,
    /// `UNION .. LIMIT n`) with an operator that emits each distinct row the first time it sees it
    /// and stops reading its input after `n + OFFSET` rows, instead of a hash aggregation that
    /// reads its whole input first; the branches of a `UNION` get the same operator. Defaults to
    /// false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_limit_distinct: bool,

    // Rule `NullSafeEqToEqRule`.
    /// In the plan of a new streaming job, turn `a IS NOT DISTINCT FROM b` into `a = b` in a join
    /// condition, a filter or a scan predicate (top-level conjuncts only) when `a` or `b` is never
    /// `NULL` (a constant, a `NOT NULL` column, a column filtered with `IS NOT NULL`...):
    /// both then reject the same rows. Subquery decorrelation writes such conditions, and a join
    /// on `=` keeps no row whose key is `NULL`. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_null_safe_eq_to_eq: bool,

    /// The same as `streaming_null_safe_eq_to_eq`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_null_safe_eq_to_eq: bool,

    // Rule `ExistsSubquerySimplifyRule`.
    /// In the plan of a new streaming job, remove from a correlated `EXISTS` / `NOT EXISTS`
    /// subquery what can not change whether it returns a row: a `LIMIT` of at least one row
    /// without `OFFSET` (with its `ORDER BY`), a `DISTINCT` and a `GROUP BY` without aggregates
    /// and without `HAVING`; from a correlated `IN` / `NOT IN` subquery, only the `DISTINCT` and
    /// such a `GROUP BY`. The subquery is then decorrelated without the per-row top-n or
    /// aggregation. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_simplify_exists_subquery: bool,

    /// The same as `streaming_simplify_exists_subquery`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_simplify_exists_subquery: bool,

    // Rule `OuterJoinReduceRule`.
    /// In the plan of a new streaming job, turn an outer join into an inner (or a full join into
    /// a left or right) join when a filter or a join condition right above it can not be true on
    /// its rows padded with `NULL`s (a function of a padded column, `IS NOT NULL`, `IN`, `OR` of
    /// such conditions...), and `LEFT JOIN r ... WHERE r.c IS NULL` into a left anti join when
    /// `r.c` is never `NULL` in a matched row (a `NOT NULL` column, a column compared with `=` in
    /// the join condition). Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_reduce_outer_joins: bool,

    /// The same as `streaming_reduce_outer_joins`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_reduce_outer_joins: bool,

    // Rule `ValuesJoinInlineRule`.
    /// In the plan of a new streaming job, replace a join with a small relation of constant rows
    /// (`VALUES` of at most 64 rows) with a filter (`IN` list) and a projection (`CASE`) of the
    /// other side: semi and anti joins always; inner and outer joins when a key of the constant
    /// rows, compared with `=`, holds distinct literals (each row matches at most one constant
    /// row). No join state and no fragment for the constant rows. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_inline_values_join: bool,

    /// The same as `streaming_inline_values_join`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_inline_values_join: bool,

    // Rule `OrRestrictionDeriveRule`.
    /// In the plan of a new streaming job, derive from a condition `(a.x = 1 AND b.y = 2) OR
    /// (a.x = 3 AND b.y = 4)` of a join a restriction of each side (`a.x = 1 OR a.x = 3`,
    /// `b.y = 2 OR b.y = 4`), pushed into that side, the original condition being kept: fewer
    /// rows in the join states. Only from parts that are deterministic and can not fail. Defaults
    /// to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_derive_or_restrictions: bool,

    /// The same as `streaming_derive_or_restrictions`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_derive_or_restrictions: bool,

    // Rule `OrJoinToUnionRule`.
    /// In the plan of a new streaming job, split a join whose condition has no equality between
    /// its sides, but an `OR` of 2 to 4 disjuncts that each have one (`a.id = b.id1 OR a.id =
    /// b.id2`), into equi-joins on the disjuncts combined with `UNION ALL` (inner and left outer
    /// joins) or chained (semi and anti joins), each pair of rows matched once. Such a join can
    /// not be planned in streaming otherwise (nested-loop join). Each equi-join keeps its own
    /// state. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_or_join_to_union: bool,

    /// The same as `streaming_or_join_to_union`, for batch queries: hash joins instead of a
    /// nested-loop join. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_or_join_to_union: bool,

    // Rule `TransitivePredicateRule`, and the implied equalities of the cost-based join ordering.
    /// In the plan of a new streaming job, copy to one side of a join the predicates that hold on
    /// every row of its other side (the filter of a view, a constant column, the tags of the
    /// branches of a `UNION ALL`) and only read the columns compared with `=`, rewritten on the
    /// columns they are compared with: the rows that can not match are dropped before the join
    /// state. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_transitive_predicates: bool,

    /// The same as `streaming_transitive_predicates`, for batch queries; with
    /// `batch_cost_based_join_ordering`, the equalities implied by those between the inner joins
    /// (`a.x = b.y` and `b.y = c.z` give `a.x = c.z`) also link their inputs. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_transitive_predicates: bool,

    // Rules `AggJoinTransposeRule` and `AggUnionTransposeRule`.
    /// In the plan of a new streaming job, compute an aggregation over a join on one side of the
    /// join, before the join, when the other side is unique on the join columns and the group key
    /// holds the join columns of the aggregated side (`GROUP BY f.k, d.name` over `f LEFT JOIN d ON
    /// f.k = d.id`, with `d.id` a key): the join keeps one row per group instead of one per row,
    /// and a change of the other side changes one row per group. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_push_agg_below_join: bool,

    /// The same as `streaming_push_agg_below_join`, for batch queries: the aggregation runs on one
    /// side before an outer join, or before an inner join with a whole table. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_push_agg_below_join: bool,

    /// In a batch query, aggregate partially one side of a join (`count`, `sum`, `min`, `max`,
    /// `bool_and`, `bool_or`...) grouped by its group key and join columns, before the join, and
    /// finish the aggregation above it, when the cardinality feedback learning
    /// (`batch_cardinality_feedback_learning`) has seen that this grouping reduces the rows enough.
    /// Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_partial_agg_below_join: bool,

    /// In a batch query, aggregate partially each branch of a `UNION ALL` under an aggregation
    /// (`count`, `sum`, `min`, `max`, `bool_and`, `bool_or`...) and finish the aggregation above the
    /// union: always without group key, otherwise for the branches whose grouping the cardinality
    /// feedback learning (`batch_cardinality_feedback_learning`) has seen reduce the rows enough.
    /// Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_partial_agg_into_union: bool,

    // Rule `SetOperationToCountRule` (`*_set_operation_to_count`).
    /// In the plan of a new streaming job, compute `INTERSECT` and `EXCEPT` with one aggregation
    /// that counts the copies of each distinct row in each input, over a `UNION ALL` of the inputs,
    /// instead of semi or anti joins and a `DISTINCT`: one state keeps each distinct row once. Only
    /// when every column has a type whose equal values are identical. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_set_operation_to_count: bool,

    /// The same as `streaming_set_operation_to_count`, for batch queries. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_set_operation_to_count: bool,

    // Rule `SetOperationFilterMergeRule` (`*_merge_set_operation_filters`).
    /// In the plan of a new streaming job, turn a `UNION`, `INTERSECT` or `EXCEPT` of branches that
    /// filter the same table (or shared sub-plan) and output the same columns into one filter of it
    /// (`OR`, `AND`, `AND .. IS NOT TRUE`) and a `DISTINCT`. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_merge_set_operation_filters: bool,

    /// The same as `streaming_merge_set_operation_filters`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_merge_set_operation_filters: bool,

    // Rule `AggGroupKeyReduceRule` (`*_reduce_group_keys`).
    /// In the plan of a new streaming job, remove from the group key of an aggregation the columns
    /// that the other group key columns determine (a key of a table, a constant), and replace
    /// `min`, `max`, `first_value` and `last_value` of such a column by its value: the state is
    /// keyed by fewer columns and keeps one value per group instead of every value. Not below a
    /// source, `now()` or a table with a watermark. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_reduce_group_keys: bool,

    /// The same as `streaming_reduce_group_keys`, for batch queries. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_reduce_group_keys: bool,

    // Extended unique keys and functional dependencies (`*_extended_unique_keys`).
    /// Derive more unique keys and functional dependencies, for the rules that rely on them
    /// (`streaming_simplify_on_unique_key` turns an aggregation grouped by a unique key into a
    /// projection, `streaming_reduce_group_keys`...): unions whose branches a column tells apart (a
    /// different constant, or a different constant argument of one injective function), outer
    /// joins on a side unique on the join columns, calls of functions declared
    /// `unsafe_assume_injective`, and the unique keys proven for a materialized view when it is
    /// created with this variable on (recorded in its catalog). Plan nodes do not know whether they
    /// are planned for batch or streaming: the derivations are on when this variable or
    /// `batch_extended_unique_keys` is. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_extended_unique_keys: bool,

    /// The same as `streaming_extended_unique_keys`, for batch queries. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_extended_unique_keys: bool,

    // `property::expand_branches` (`*_expand_branch_keys`).
    /// With `streaming_extended_unique_keys`, also derive unique keys and functional dependencies
    /// through an `Expand` (the single read of the branches of a `UNION ALL` over one input that
    /// `streaming_merge_union_scans` makes): its flag tells the copies of a row apart, and a
    /// projection above it gets the keys and dependencies of the `UNION ALL` of its branches (a
    /// column that holds a different constant per flag, or a call of an injective function with a
    /// different constant argument per flag). Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_expand_branch_keys: bool,

    /// The same as `streaming_expand_branch_keys`, for batch queries (with
    /// `batch_extended_unique_keys`). Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_expand_branch_keys: bool,

    // `full_outer_join_columns` (`*_full_outer_join_keys`).
    /// For the rules that rely on unique keys and functional dependencies
    /// (`streaming_simplify_on_unique_key`, `streaming_reduce_group_keys`...): a full outer join
    /// whose two sides are unique on the columns that it compares is unique on these columns of
    /// both sides (when one of them is never `NULL`), and on their `coalesce(l.k, r.k)` when the
    /// condition holds nothing else and no compared pair can be `NULL` on both sides. Defaults to
    /// false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_full_outer_join_keys: bool,

    /// The same as `streaming_full_outer_join_keys`, for batch queries. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_full_outer_join_keys: bool,

    // `StreamMaterialize::with_proven_functional_dependencies`, `TableScan::functional_dependency`
    // (`*_mv_functional_dependencies`).
    /// Record in the catalog of a new materialized view the functional dependencies that the
    /// planner proved for its rows (planning metadata, like its cardinality: its primary key and
    /// its storage do not change), and give them to the scans of such a view in the plan of a new
    /// streaming job, for the rules that rely on functional dependencies
    /// (`streaming_reduce_group_keys`, and with `streaming_extended_unique_keys` the rules that
    /// rely on unique keys). The columns of the view that are never `NULL` are recorded and used
    /// the same way. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_mv_functional_dependencies: bool,

    /// Give the functional dependencies recorded in the catalog of a materialized view (see
    /// `streaming_mv_functional_dependencies`) to the scans of the view in batch queries. Defaults
    /// to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_mv_functional_dependencies: bool,

    // Rule `AggUnionNullBranchRule` (`*_prune_null_union_branches`).
    /// In the plan of a new streaming job, remove the branches of a `UNION ALL` that only feed
    /// `NULL` to the aggregation above (`sum`, `min`, `max`, `count(x)`... ignore them, no
    /// `count(*)`), or with a group key the `GROUP BY` or `DISTINCT` at the top of such a branch.
    /// Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_prune_null_union_branches: bool,

    /// The same as `streaming_prune_null_union_branches`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_prune_null_union_branches: bool,

    // Batch join rules of the survey of Calcite and PostgreSQL rules.
    /// In a batch query, turn an inner join into a semi join when no column of one side is read
    /// above it and that side is unique on the compared columns (a `DISTINCT` subquery, a table
    /// joined on its key), and drop the `DISTINCT` of the side that a semi or anti join only
    /// tests when the estimates say it removes few rows. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_inner_join_to_semi_join: bool,

    /// In a batch query, filter out below a join the rows whose column compared with `=` to the
    /// other side is `NULL` (`c IS NOT NULL`, pushed into the scans), on the sides whose rows
    /// without a match are not output: such rows are then neither read nor shuffled further.
    /// Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_join_keys_not_null: bool,

    /// In a batch query, turn a comparison of `date_trunc(unit, x)`, `x::date`,
    /// `extract(year from x)` or `date_part('year', x)` with a constant into a range of `x`
    /// (`x >= lo AND x < hi`), which a scan reads as a key range when `x` leads the key of the
    /// table. For `date` and `timestamp` values, and `timestamptz` values in the `UTC` time zone.
    /// Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_date_range_predicates: bool,

    /// In a batch query whose inner joins are ordered by cost (`batch_cost_based_join_ordering`),
    /// also place the semi and anti joins above them: push one into the input of the inner joins
    /// whose columns it tests, or join a semi join whose other side is unique on the compared
    /// columns as one more inner join, when the estimates say that it costs less. Defaults to
    /// false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_semi_join_ordering: bool,

    // `LogicalUnion::to_stream_with_dist_required` (`streaming_distributed_union`).
    /// In the plan of a new streaming job, shuffle the inputs of a `UNION ALL` directly by the
    /// columns that the operator above needs (the group key of an aggregation or a top-n, the key
    /// of a join, the partition key of a window), when those columns are part of the stream key of
    /// the union, instead of shuffling them by the whole stream key and then the union by those
    /// columns: one exchange and one fragment fewer per union. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_distributed_union: bool,

    // `optimize_below_key_operator` and `StreamMaterialize` (`streaming_preserve_mv_key`).
    /// In the plan of a new streaming job, keep the key that the job would have without the plan
    /// reductions of the other `streaming_*` variables, when it is still a valid key: the
    /// aggregation, top-1 per group or dedup at the top of the plan is not removed by
    /// `streaming_simplify_on_unique_key` if the key of its input is not within its group key, and
    /// a materialized view keeps the distribution key it would have without the reductions if those
    /// columns are still part of its key. Consumers of the view (batch lookup joins, streaming
    /// joins, the rules that rely on the key of a scanned table) then see the same key. Defaults to
    /// true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_preserve_mv_key: bool,

    // `rule::stream_key_reduction` (`streaming_reduce_stream_key`).
    /// In the plan of a new materialized view, use as the primary key of the view, instead of the
    /// stream key of its plan, visible columns that determine that stream key for every row taken
    /// alone: a call of a function declared `unsafe_assume_injective` on the key columns, a column
    /// that tells the branches of a `UNION ALL` apart instead of the branch number, without the
    /// key columns that hold a constant. The hidden columns that the view no longer needs are not
    /// stored. With `streaming_preserve_mv_key`, an aggregation at the top of the view whose group
    /// key is such a key is no longer kept for the key. Not for sinks. A reduction that would cost
    /// the view one more exchange is not done (see `streaming_reduce_stream_key_with_exchange`).
    /// Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_reduce_stream_key: bool,

    /// With `streaming_reduce_stream_key`, reduce the key of a materialized view also when its
    /// rows are then no longer distributed by columns of the key, so that the view shuffles them
    /// once more than without the reduction (one more exchange). Without this variable, the
    /// columns that the rows are distributed by are kept in the key instead, as hidden columns if
    /// they were, and the key is left as it is when that is no gain. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_reduce_stream_key_with_exchange: bool,

    // `rule::with_stream_key_without_constants` (`streaming_reduce_join_stream_key`).
    /// In the plan of a new streaming job, a side of a join whose stream key holds, besides its
    /// join columns, only columns fixed to a constant (a table read with `id = 'x'` on its key) is
    /// keyed by its join columns: the join, and the jobs that read a view made of it, no longer
    /// carry the key columns of that side in their stream key. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_reduce_join_stream_key: bool,

    // `StreamMaterialize::rewrite_input` (`streaming_mv_distribution_guard`).
    /// In the plan of a new materialized view whose rows keep the hash distribution of a join
    /// through projections, filters and other row-wise operators, shuffle them by the stream key
    /// of the view, as for a view whose input is the join itself, unless the columns of that
    /// distribution are a unique key of the rows: a join key with few values (a constant, a status,
    /// a reference to a small table) would otherwise put the view, and every backfill that reads it,
    /// on a few virtual nodes. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_mv_distribution_guard: bool,

    // Rules `NullContradictionRule` (`*_fold_null_contradictions`) and
    // `InListCoalesceSimplifyRule` (`*_simplify_in_lists_and_coalesce`).
    /// In the plan of a new streaming job, remove the sub-plans whose filter, scan or join
    /// condition holds both `e IS NULL` and a conjunct that can not be true when `e` is `NULL` (a
    /// comparison, `LIKE`, a regular expression match, arithmetic, a cast... of `e`), for any
    /// deterministic expression `e`, such as a `COALESCE` of several columns. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_fold_null_contradictions: bool,

    /// The same as `streaming_fold_null_contradictions`, for batch queries. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_fold_null_contradictions: bool,

    /// In the plan of a new streaming job, intersect the conjuncts of a filter, scan or join
    /// condition that restrict the same expression to lists of constants (`c IN (1, 2) AND c IN
    /// (1, 3)` becomes `c = 1`, an empty intersection removes the sub-plan), and remove the
    /// arguments of `COALESCE` that repeat an earlier argument. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_simplify_in_lists_and_coalesce: bool,

    /// The same as `streaming_simplify_in_lists_and_coalesce`, for batch queries. Defaults to
    /// false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_simplify_in_lists_and_coalesce: bool,

    // Rule `ConstantKeyJoinRule` and `BatchNestedLoopJoin::to_distributed`
    // (`batch_broadcast_cross_join`).
    /// In a batch query, run a cross join (a join without equality between its sides, or whose
    /// equalities compare the same constant on both sides, such as `a.one = b.one` with `1 AS one`
    /// on both sides) as a nested loop join that copies its small side to every task of the other
    /// side, instead of gathering both sides into one task: for inner, left or right outer, semi
    /// and anti joins, the side whose unmatched rows the join does not output (a left join has its
    /// sides swapped). A side is small when it provably has at most
    /// `batch_broadcast_cross_join_max_proven_rows` rows, or when its estimated memory is at most
    /// `batch_broadcast_cross_join_max_bytes`. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_broadcast_cross_join: bool,

    /// With `batch_broadcast_cross_join`, the most rows that a side of a cross join may provably
    /// have (by its structure and the constants that its predicates give its keys, never by
    /// statistics) to be copied to every task. 0 disables this test. Defaults to 10.
    #[parameter(default = 10usize, flags = "SESSION_INIT")]
    batch_broadcast_cross_join_max_proven_rows: usize,

    /// With `batch_broadcast_cross_join`, the most memory, in bytes, that the rows of a side of a
    /// cross join may take by the estimates of the planner (rows times the width of a row) to be
    /// copied to every task. Every task of the other side holds a copy, counted in the memory of
    /// the query when it is built. 0 disables this test. Defaults to 8388608 bytes.
    #[parameter(default = 8388608u64, flags = "SESSION_INIT")]
    batch_broadcast_cross_join_max_bytes: u64,

    // `LogicalJoin::logical_rewrite_for_stream` (`streaming_allow_cross_join`).
    /// In the plan of a new streaming job, plan a join without equality between its sides (`CROSS
    /// JOIN`, a comma join, `ON true`, or only other conditions), which a streaming job otherwise
    /// refuses, as a hash join on a constant key, the plan of the same join written `ON 1 = 1`:
    /// exact for every join type, its state keeps both inputs, and it runs in one actor unless
    /// `streaming_broadcast_small_join_side` copies its small side to every actor. A notice says
    /// which. An uncorrelated semi or anti join (`WHERE [NOT] EXISTS (SELECT ... FROM t)` without
    /// reference to the outer row) is joined with a gate of at most one row that tells whether `t`
    /// has rows (`count(*) > 0`), instead of the rows of `t`. Joins planned as dynamic filters or
    /// temporal joins are not affected. Only turns an error into a plan. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_allow_cross_join: bool,

    // `LogicalJoin::logical_rewrite_for_stream` (`streaming_broadcast_small_join_side`).
    /// In the plan of a new streaming job, run a join whose equalities compare the same constant
    /// on both sides (a cross join written `a.one = b.one` with `1 AS one` on both sides) in every
    /// actor instead of one: the other side is spread over the actors by a hash of its stream key,
    /// and every actor holds a copy of the small side. For inner, left outer, left semi and left
    /// anti joins whose right side is small (and their mirrors): it provably has at most
    /// `streaming_broadcast_small_join_side_max_proven_rows` rows, or it is estimated to have fewer
    /// than `streaming_broadcast_small_join_side_max_estimated_rows`. When the small side's stream
    /// key is fixed (one row), the join is keyed by the stream key of the other side alone. The
    /// small side is stored once per virtual node (`streaming_max_parallelism` copies). Defaults
    /// to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_broadcast_small_join_side: bool,

    /// With `streaming_broadcast_small_join_side`, the most rows that the small side may provably
    /// have (by its structure and the constants that its predicates give its keys: its key fixed
    /// by equalities or an `IN` list, an aggregation without group key, a `LIMIT`, constant
    /// rows..., never by statistics). A proof holds for the life of the job. 0 disables this test.
    /// Defaults to 10.
    #[parameter(default = 10usize, flags = "SESSION_INIT")]
    streaming_broadcast_small_join_side_max_proven_rows: usize,

    /// With `streaming_broadcast_small_join_side`, also copy a small side that the planner
    /// estimates (table statistics), or proves, to have fewer rows than this number. An estimate
    /// holds when the job is created: the table may grow later, and every actor then holds a copy
    /// of all its rows. 0 disables the estimates. Defaults to 0.
    #[parameter(default = 0usize, flags = "SESSION_INIT")]
    streaming_broadcast_small_join_side_max_estimated_rows: usize,

    // Rule `JoinBelowGroupOpRule` (`batch_push_join_below_group_ops`).
    /// In a batch query, compute an inner or semi join on the group columns of a top-n per group
    /// (`DISTINCT ON`), a deduplication, a window partitioned by them or an aggregation below that
    /// operator, when the other side is unique on the compared columns (not needed for a semi
    /// join): the operator then only sees the groups that the join keeps. Through filters, projections
    /// and the branches of a `UNION ALL`, into the operators below on the same columns. When the
    /// estimates say that the join keeps at most a quarter of the rows, or without estimates when
    /// the other side is filtered and the join compares all the group columns. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_push_join_below_group_ops: bool,

    // Batch top-n per group (`group_top_n.rs`, `LogicalTopN::to_batch`).
    /// In a batch query, drop from the order of a top-n per group (`DISTINCT ON`, `row_number() <=
    /// n` per partition) the columns of its group key, which are equal within a group. A top-n per
    /// group left without order, `WITH TIES` and offset emits the first rows of each group as they
    /// arrive and keeps only the group keys in memory, instead of keeping rows until its input
    /// ends. Which row of a group is returned may then change among rows that are equal in the
    /// order. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_streaming_unordered_group_topn: bool,

    /// In a batch query, a top-n per group that has an order spills to disk when the memory of its
    /// query is short: the rows that it keeps and the rest of its input are written to partitions
    /// by a hash of the group key, then the partitions are processed one by one. It is then counted
    /// as a spillable operator of its query (`batch_spill_on_memory_wait` can ask it to spill).
    /// Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_spill_group_topn: bool,

    // Distributed batch scheduler (`QueryRunner`, `phased_stages.rs`).
    /// In a distributed batch query, start the stages that feed the probe side of a hash join only
    /// once the stages of its build side have finished (the join has then read its build side),
    /// instead of starting all the stages at once; and stop the stages whose consumers have all
    /// finished (a satisfied `LIMIT`, a consumer that stopped reading) instead of waiting for
    /// them. Lowers the memory that open scans and full exchange buffers hold, at the cost of less
    /// pipelining. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_phased_stages: bool,

    /// In a distributed batch query, reserve at admission, on top of the memory of the spillable
    /// operators, an estimate of the memory that the exchange buffers and table scans of the query
    /// hold (from its stages, their parallelism and the widths of their rows), so that queries
    /// whose estimates do not fit together on a compute node wait for each other instead of
    /// running together. Small estimates reserve nothing. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_admission_by_estimate: bool,

    // Follow-ups of the per-group operators: `JoinBelowGroupOpRule` (semi join copy), the filters
    // on group columns below a top-n per group, the narrowing through filters.
    /// In a batch query, an inner join on the group columns of a top-n per group (`DISTINCT ON`),
    /// a deduplication, a window partitioned by them or an aggregation, whose other side is not
    /// unique on the compared columns, stays where it is, and a semi join with the other side on
    /// the same equalities is computed below the operator (through filters, projections and the
    /// branches of a `UNION ALL`, into the operators below on the same columns): the operator then
    /// only sees the groups that the join can keep. Under the same conditions of selectivity as
    /// `batch_push_join_below_group_ops`. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_semi_join_below_group_ops: bool,

    /// In a batch query, push the conjuncts of a filter above a top-n per group (`DISTINCT ON`,
    /// `row_number() <= n` per partition) or a deduplication that read only columns of its group
    /// key (of types whose equal values are identical, without impure function or `now()`) below
    /// it: they keep or remove whole groups. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    batch_push_filters_below_group_topn: bool,

    /// The same as `batch_push_filters_below_group_topn`, in the plan of a new streaming job: the
    /// top-n or deduplication keeps the state of the groups that pass the filter only. Defaults to
    /// true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    streaming_push_filters_below_group_topn: bool,

    /// With `batch_narrow_value_aggregates`, also narrow a wide value that a filter right above a
    /// top-n, a deduplication or a window reads through narrowing functions (`->>`, `->`,
    /// comparisons...): the functions are computed below the operator, which then carries the
    /// narrow value when nothing above reads the whole value. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    batch_narrow_values_through_filters: bool,

    /// The same as `batch_narrow_values_through_filters`, in the plan of a new streaming job, with
    /// `streaming_narrow_value_aggregates`. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    streaming_narrow_values_through_filters: bool,

    /// Separate consecutive `StreamHashJoin` by no-shuffle `StreamExchange`
    #[parameter(default = false)]
    streaming_separate_consecutive_join: bool,

    /// Separate `StreamSink` by no-shuffle `StreamExchange`
    #[parameter(default = false)]
    streaming_separate_sink: bool,

    /// Determine which encoding will be used to encode join rows in operator cache.
    ///
    /// This overrides the corresponding entry from the `[streaming.developer]` section in the config file,
    /// taking effect for new streaming jobs created in the current session.
    #[parameter(default = None)]
    streaming_join_encoding: OptionConfig<JoinEncodingType>,

    /// Enable join ordering for streaming and batch queries. Defaults to true.
    #[parameter(default = true, alias = "rw_enable_join_ordering")]
    enable_join_ordering: bool,

    /// Enable two phase agg optimization. Defaults to true.
    /// Setting this to true will always set `FORCE_TWO_PHASE_AGG` to false.
    #[parameter(default = true, flags = "SETTER", alias = "rw_enable_two_phase_agg")]
    enable_two_phase_agg: bool,

    /// Force two phase agg optimization whenever there's a choice between
    /// optimizations. Defaults to false.
    /// Setting this to true will always set `ENABLE_TWO_PHASE_AGG` to false.
    #[parameter(default = false, flags = "SETTER", alias = "rw_force_two_phase_agg")]
    force_two_phase_agg: bool,

    /// Enable sharing of common sub-plans.
    /// This means that DAG structured query plans can be constructed,
    #[parameter(default = true, alias = "rw_enable_share_plan")]
    /// rather than only tree structured query plans.
    enable_share_plan: bool,

    /// Enable split distinct agg
    #[parameter(default = false, alias = "rw_force_split_distinct_agg")]
    force_split_distinct_agg: bool,

    /// See <https://www.postgresql.org/docs/current/runtime-config-client.html#GUC-INTERVALSTYLE>
    #[parameter(default = "", rename = "intervalstyle")]
    interval_style: String,

    /// If `BATCH_PARALLELISM` is non-zero, batch queries will use this parallelism.
    #[parameter(default = ConfigNonZeroU64::default())]
    batch_parallelism: ConfigNonZeroU64,

    /// The version of PostgreSQL that Risingwave claims to be.
    #[parameter(default = PG_VERSION)]
    server_version: String,

    /// The version of PostgreSQL that Risingwave claims to be.
    #[parameter(default = SERVER_VERSION_NUM)]
    server_version_num: i32,

    /// see <https://www.postgresql.org/docs/15/runtime-config-client.html#GUC-CLIENT-MIN-MESSAGES>
    #[parameter(default = "notice")]
    client_min_messages: String,

    /// see <https://www.postgresql.org/docs/15/runtime-config-client.html#GUC-CLIENT-ENCODING>
    #[parameter(default = SERVER_ENCODING, check_hook = check_client_encoding)]
    client_encoding: String,

    /// Enable decoupling sink and internal streaming graph or not
    #[parameter(default = SinkDecouple::default())]
    sink_decouple: SinkDecouple,

    /// See <https://www.postgresql.org/docs/current/runtime-config-compatible.html#RUNTIME-CONFIG-COMPATIBLE-VERSION>
    /// Unused in RisingWave, support for compatibility.
    #[parameter(default = false)]
    synchronize_seqscans: bool,

    /// Abort query statement that takes more than the specified amount of time in sec. If
    /// `log_min_error_statement` is set to ERROR or lower, the statement that timed out will also be
    /// logged. If this value is specified without units, it is taken as milliseconds. A value of
    /// zero (the default) disables the timeout.
    #[parameter(default = StatementTimeout::default())]
    statement_timeout: StatementTimeout,

    /// Terminate any session that has been idle (that is, waiting for a client query) within an open transaction for longer than the specified amount of time in milliseconds.
    #[parameter(default = 60000u32)]
    idle_in_transaction_session_timeout: u32,

    /// See <https://www.postgresql.org/docs/current/runtime-config-client.html#GUC-LOCK-TIMEOUT>
    /// Unused in RisingWave, support for compatibility.
    #[parameter(default = 0)]
    lock_timeout: i32,

    /// For limiting the startup time of a shareable CDC streaming source when the source is being created. Unit: seconds.
    #[parameter(default = 60)]
    cdc_source_wait_streaming_start_timeout: i32,

    /// see <https://www.postgresql.org/docs/current/runtime-config-client.html#GUC-ROW-SECURITY>.
    /// Unused in RisingWave, support for compatibility.
    #[parameter(default = true)]
    row_security: bool,

    /// see <https://www.postgresql.org/docs/current/runtime-config-client.html#GUC-STANDARD-CONFORMING-STRINGS>
    #[parameter(default = STANDARD_CONFORMING_STRINGS)]
    standard_conforming_strings: String,

    /// Set streaming rate limit (rows per second) for each parallelism for mv / source / sink backfilling
    /// If set to -1, disable rate limit.
    /// If set to 0, this pauses the snapshot read / source read.
    #[parameter(default = DISABLE_BACKFILL_RATE_LIMIT)]
    backfill_rate_limit: i32,

    /// Set streaming rate limit (rows per second) for each parallelism for mv / source backfilling, source reads.
    /// If set to -1, disable rate limit.
    /// If set to 0, this pauses the snapshot read / source read.
    #[parameter(default = DISABLE_SOURCE_RATE_LIMIT)]
    source_rate_limit: i32,

    /// Set streaming rate limit (rows per second) for each parallelism for table DML.
    /// If set to -1, disable rate limit.
    /// If set to 0, this pauses the DML.
    #[parameter(default = DISABLE_DML_RATE_LIMIT)]
    dml_rate_limit: i32,

    /// Set sink rate limit (rows per second) for each parallelism for external sink.
    /// If set to -1, disable rate limit.
    /// If set to 0, this pauses the sink.
    #[parameter(default = DISABLE_SINK_RATE_LIMIT)]
    sink_rate_limit: i32,

    /// Cache policy for partition cache in streaming over window.
    /// Can be `full`, `recent`, `recent_first_n` or `recent_last_n`.
    ///
    /// This overrides the corresponding entry from the `[streaming.developer]` section in the config file,
    /// taking effect for new streaming jobs created in the current session.
    #[parameter(default = None, alias = "rw_streaming_over_window_cache_policy")]
    streaming_over_window_cache_policy: OptionConfig<OverWindowCachePolicy>,

    /// Cache refill policy for streaming cache refill feature.
    /// Can be `enabled`, `disabled`, `streaming`, `serving` or `both`.
    ///
    /// This overrides the corresponding entry from the `[streaming.developer]` section in the config file,
    /// taking effect for new streaming jobs created in the current session.
    #[parameter(default = None)]
    streaming_cache_refill_policy: OptionConfig<CacheRefillPolicy>,

    /// Override the asynchronous projection chunk window for new streaming jobs in this session.
    /// Unset inherits the compute-node config (default 1); 0 means unlimited.
    #[parameter(default = None, check_hook = check_projection_concurrency)]
    streaming_project_expr_concurrency: OptionConfig<usize>,

    /// Override the asynchronous projection visible-row budget for new streaming jobs in this
    /// session. Unset inherits the compute-node config (default 0); 0 means unlimited.
    #[parameter(default = None, check_hook = check_projection_concurrency)]
    streaming_project_expr_inflight_request_concurrency: OptionConfig<usize>,

    /// Run DDL statements in background
    #[parameter(default = false)]
    background_ddl: bool,

    /// Enable shared source. Currently only for Kafka.
    ///
    /// When enabled, `CREATE SOURCE` will create a source streaming job, and `CREATE MATERIALIZED VIEWS` from the source
    /// will forward the data from the same source streaming job, and also backfill prior data from the external source.
    #[parameter(default = true)]
    streaming_use_shared_source: bool,

    /// Enable in-memory cache for `AsOf` join executor.
    ///
    /// When enabled (default), `AsOf` join uses the cache-based implementation.
    ///
    /// When disabled, `AsOf` join uses a no-cache implementation that directly queries
    /// the state table on-demand, reducing unnecessary data fetches for cache.
    #[parameter(default = true)]
    streaming_asof_join_use_cache: bool,

    /// Shows the server-side character set encoding. At present, this parameter can be shown but not set, because the encoding is determined at database creation time.
    #[parameter(default = SERVER_ENCODING)]
    server_encoding: String,

    #[parameter(default = "hex", check_hook = check_bytea_output)]
    bytea_output: String,

    /// Bypass checks on cluster limits
    ///
    /// When enabled, `CREATE MATERIALIZED VIEW` will not fail if the cluster limit is hit.
    #[parameter(default = BYPASS_CLUSTER_LIMITS)]
    bypass_cluster_limits: bool,

    /// The maximum number of parallelism a streaming query can use. Defaults to 256.
    ///
    /// Compared to `STREAMING_PARALLELISM`, which configures the initial parallelism, this configures
    /// the maximum parallelism a streaming query can use in the future, if the cluster size changes or
    /// users manually change the parallelism with `ALTER .. SET PARALLELISM`.
    ///
    /// It's not always a good idea to set this to a very large number, as it may cause performance
    /// degradation when performing range scans on the table or the materialized view.
    // a.k.a. vnode count
    #[parameter(default = VirtualNode::COUNT_FOR_COMPAT, check_hook = check_streaming_max_parallelism)]
    streaming_max_parallelism: usize,

    /// Used to provide the connection information for the iceberg engine.
    /// Format: `iceberg_engine_connection` = `schema_name.connection_name`.
    #[parameter(default = "", check_hook = check_iceberg_engine_connection)]
    iceberg_engine_connection: String,

    /// Whether the streaming join should be unaligned or not.
    #[parameter(default = false)]
    streaming_enable_unaligned_join: bool,

    /// The timeout for reading from the buffer of the sync log store on barrier.
    /// Every epoch we will attempt to read the full buffer of the sync log store.
    /// If we hit the timeout, we will stop reading and continue.
    ///
    /// This overrides the corresponding entry from the `[streaming.developer]` section in the config file,
    /// taking effect for new streaming jobs created in the current session.
    #[parameter(default = None)]
    streaming_sync_log_store_pause_duration_ms: OptionConfig<usize>,

    /// The max buffer size for sync logstore, before we start flushing.
    ///
    /// This overrides the corresponding entry from the `[streaming.developer]` section in the config file,
    /// taking effect for new streaming jobs created in the current session.
    #[parameter(default = None)]
    streaming_sync_log_store_buffer_size: OptionConfig<usize>,

    /// Whether to disable purifying the definition of the table or source upon retrieval.
    /// Only set this if encountering issues with functionalities like `SHOW` or `ALTER TABLE/SOURCE`.
    /// This config may be removed in the future.
    #[parameter(default = false, flags = "NO_ALTER_SYS")]
    disable_purify_definition: bool,

    /// The `ef_search` used in querying hnsw vector index
    #[parameter(default = 40_usize)] // default value borrowed from pg_vector
    batch_hnsw_ef_search: usize,

    /// Enable index selection for queries
    #[parameter(default = true)]
    enable_index_selection: bool,

    /// Enable mv selection for queries
    #[parameter(default = false)]
    enable_mv_selection: bool,

    /// Whether to enable locality backfill. When enabled, `locality_backfill_mode` controls
    /// whether it is selected automatically or always used.
    #[parameter(default = true)]
    enable_locality_backfill: bool,

    /// How to apply locality backfill when it is enabled. `auto` uses the estimated backfill size,
    /// while `always` skips the size check. Missing values from older versions mean `always` to
    /// preserve the previous boolean behavior.
    #[serde(default = "default_legacy_locality_backfill_mode")]
    #[parameter(default = LocalityBackfillMode::Auto)]
    locality_backfill_mode: LocalityBackfillMode,

    /// Auto-enable locality backfill when estimated scan backfill data reaches this size in bytes.
    /// Defaults to 10 `GiB` (10737418240 bytes).
    #[serde(default = "default_auto_locality_backfill_min_size")]
    #[parameter(default = AUTO_LOCALITY_BACKFILL_MIN_SIZE)]
    auto_locality_backfill_min_size: u64,

    /// With locality backfill, an operator that needs the locality of columns starting with the
    /// key of a join below it, in the order of the key (an aggregation grouped by the join key, a
    /// join on the same key, ...), uses the locality that the join gets on its key from its
    /// inputs, instead of a locality provider that buffers the whole output of the join. Also
    /// through a `UNION ALL` of such joins, and through a shared sub-plan whose input has the
    /// locality as it is (an aggregation or a join that gets it from its own inputs). Defaults
    /// to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    locality_backfill_through_joins: bool,

    /// With locality backfill, which computed columns of a projection keep the locality of the
    /// columns they are computed from. `single_column` (the upstream behaviour): any deterministic
    /// expression of one column, even one that maps distant values of the column to the same
    /// value (`k % 100`), whose rows then come from many runs of the input, or one that scatters
    /// the order of the column (a hash). `order_preserving`: only the expressions of one column that the planner
    /// proves monotone (casts to wider numbers, adding, subtracting or multiplying an integer by a
    /// constant, negation, a constant prefix of a string; and, unless
    /// `locality_backfill_through_monotone_expressions` is false, the ones that are monotone but
    /// not strictly: a leading part of a string, `date_trunc`, a timestamp to a date, rounding,
    /// an integer divided by a positive constant...), whose rows arrive in their own order; when
    /// only a prefix of the columns keeps it, the prefix is asked from the input. `none`: only
    /// plain column references, a locality provider goes above any other projection. Defaults to
    /// `order_preserving`.
    #[parameter(default = LocalityBackfillExpressions::OrderPreserving, flags = "SESSION_INIT")]
    locality_backfill_through_expressions: LocalityBackfillExpressions,

    /// With locality backfill and `locality_backfill_through_expressions = order_preserving`, a
    /// computed column that is monotone but not strictly monotone in the column it is computed from
    /// also keeps the locality of that column: `left(s, n)`, `substr(s, 1, n)`, `date_trunc`, a
    /// `timestamp` or a `timestamptz` cast to a `date`, `floor`, `ceil`, `round`, `trunc`, an
    /// integer divided by a positive constant, `numeric` and float arithmetic with a constant
    /// (rounded). One value of such a column covers many values of the column it is computed from,
    /// spread over many vnodes, so behind a locality provider the operator may receive the rows of
    /// one value in several runs (up to one per vnode). False: only strictly monotone expressions
    /// keep the locality, the other ones get a locality provider. Defaults to true.
    #[parameter(default = true, flags = "SESSION_INIT")]
    locality_backfill_through_monotone_expressions: bool,

    /// With locality backfill, a hash aggregation with an aggregate call that keeps its input in
    /// a state table (`min` or `max` on an input that may retract rows, `string_agg`,
    /// `array_agg`, `first_value`...) gets no locality provider when the one it would get buffers
    /// anything else than a table scan (a join, a union, an aggregation...): the aggregation
    /// then receives its input as the operators below produce it, at the pace of the barriers,
    /// instead of the sorted re-emission of the whole buffered input in a few huge epochs after
    /// every backfill below is done. The operators below keep their own locality. False: such an
    /// aggregation gets a locality provider like any other. Defaults to false.
    #[parameter(default = false, flags = "SESSION_INIT")]
    locality_backfill_skip_provider_below_materialized_agg: bool,

    /// Duration in seconds before notifying the user that a long-running DDL operation (e.g., DROP TABLE, CANCEL JOBS)
    /// is still running. Set to 0 to disable notifications. Defaults to 30 seconds.
    #[parameter(default = 30u32)]
    slow_ddl_notification_secs: u32,

    /// Unsafe: Enable storage retention for non-append-only tables.
    /// Enabling this can lead to streaming inconsistency and node panic
    /// if there is any row INSERT/UPDATE/DELETE operation corresponding to the ttled primary key.
    #[parameter(default = false)]
    unsafe_enable_storage_retention_for_non_append_only_tables: bool,

    /// Enable DataFusion Engine
    /// When enabled, queries involving Iceberg tables will be executed using the DataFusion engine.
    #[parameter(default = true)]
    enable_datafusion_engine: bool,

    /// Prefer hash join over sort merge join in DataFusion engine
    /// When enabled, the DataFusion engine will prioritize hash joins for query execution plans,
    /// potentially improving performance for certain workloads, but may cause OOM for large datasets.
    #[parameter(default = true)]
    datafusion_prefer_hash_join: bool,

    /// Emit chunks in upsert format for `UPDATE` and `DELETE` DMLs.
    /// May lead to undefined behavior if the table is created with `ON CONFLICT DO NOTHING`.
    ///
    /// When enabled:
    /// - `UPDATE` will only emit `Insert` records for new rows, instead of `Update` records.
    /// - `DELETE` will only include key columns and pad the rest with NULL, instead of emitting complete rows.
    #[parameter(default = false)]
    upsert_dml: bool,
}

fn check_iceberg_engine_connection(val: &str) -> Result<(), String> {
    if val.is_empty() {
        return Ok(());
    }

    let parts: Vec<&str> = val.split('.').collect();
    if parts.len() != 2 {
        return Err("Invalid iceberg engine connection format, Should be set to this format: schema_name.connection_name.".to_owned());
    }

    Ok(())
}

fn check_timezone(val: &str) -> Result<(), String> {
    // Check if the provided string is a valid timezone.
    Tz::from_str_insensitive(val).map_err(|_e| "Not a valid timezone")?;
    Ok(())
}

fn check_client_encoding(val: &str) -> Result<(), String> {
    // https://github.com/postgres/postgres/blob/REL_15_3/src/common/encnames.c#L525
    let clean = val.replace(|c: char| !c.is_ascii_alphanumeric(), "");
    if !clean.eq_ignore_ascii_case("UTF8") {
        Err("Only support 'UTF8' for CLIENT_ENCODING".to_owned())
    } else {
        Ok(())
    }
}

fn check_bytea_output(val: &str) -> Result<(), String> {
    if val == "hex" {
        Ok(())
    } else {
        Err("Only support 'hex' for BYTEA_OUTPUT".to_owned())
    }
}

/// Check if the provided value is a valid max parallelism.
fn check_streaming_max_parallelism(val: &usize) -> Result<(), String> {
    match val {
        // TODO(var-vnode): this is to prevent confusion with singletons, after we distinguish
        // them better, we may allow 1 as the max parallelism (though not much point).
        0 | 1 => Err("STREAMING_MAX_PARALLELISM must be greater than 1".to_owned()),
        2..=VirtualNode::MAX_COUNT => Ok(()),
        _ => Err(format!(
            "STREAMING_MAX_PARALLELISM must be less than or equal to {}",
            VirtualNode::MAX_COUNT
        )),
    }
}

fn check_streaming_parallelism_for_backfill(val: &ConfigBackfillParallelism) -> Result<(), String> {
    match val {
        ConfigBackfillParallelism::Default | ConfigBackfillParallelism::Fixed(_) => Ok(()),
        ConfigBackfillParallelism::Adaptive
        | ConfigBackfillParallelism::Bounded(_)
        | ConfigBackfillParallelism::Ratio(_) => Err(
            "Only `default` or fixed backfill parallelism is supported here; adaptive backfill strategy is deferred to a later change.".to_owned(),
        ),
    }
}

fn check_projection_concurrency(val: &OptionConfig<usize>) -> Result<(), String> {
    // Job overrides are stored as TOML, whose integers are signed 64-bit values.
    if val.as_ref().is_some_and(|v| i64::try_from(*v).is_err()) {
        return Err(format!(
            "must not exceed {} for TOML job overrides",
            i64::MAX
        ));
    }
    Ok(())
}

impl SessionConfig {
    pub fn set_force_two_phase_agg(
        &mut self,
        val: bool,
        reporter: &mut impl ConfigReporter,
    ) -> SessionConfigResult<bool> {
        let set_val = self.set_force_two_phase_agg_inner(val, reporter)?;
        if self.force_two_phase_agg {
            self.set_enable_two_phase_agg(true, reporter)
        } else {
            Ok(set_val)
        }
    }

    pub fn set_enable_two_phase_agg(
        &mut self,
        val: bool,
        reporter: &mut impl ConfigReporter,
    ) -> SessionConfigResult<bool> {
        let set_val = self.set_enable_two_phase_agg_inner(val, reporter)?;
        if !self.force_two_phase_agg {
            self.set_force_two_phase_agg(false, reporter)
        } else {
            Ok(set_val)
        }
    }
}

pub struct VariableInfo {
    pub name: String,
    pub setting: String,
    pub description: String,
}

/// Report status or notice to caller.
pub trait ConfigReporter {
    fn report_status(&mut self, key: &str, new_val: String);
}

// Report nothing.
impl ConfigReporter for () {
    fn report_status(&mut self, _key: &str, _new_val: String) {}
}

def_anyhow_newtype! {
    pub SessionConfigToOverrideError,
    toml::ser::Error => "failed to serialize initial streaming configuration override",
    ConfigMergeError => transparent,
}

impl SessionConfig {
    /// Generate an initial override for the streaming config from the session config.
    pub fn to_initial_streaming_config_override(
        &self,
    ) -> Result<String, SessionConfigToOverrideError> {
        let mut table = toml::Table::new();

        // TODO: make this more type safe.
        // We `unwrap` here to assert the hard-coded keys are correct.
        if let Some(v) = self.streaming_join_encoding.as_ref() {
            table
                .upsert("streaming.developer.join_encoding_type", v)
                .unwrap();
        }
        if let Some(v) = self.streaming_sync_log_store_pause_duration_ms.as_ref() {
            table
                .upsert("streaming.developer.sync_log_store_pause_duration_ms", v)
                .unwrap();
        }
        if let Some(v) = self.streaming_sync_log_store_buffer_size.as_ref() {
            table
                .upsert("streaming.developer.sync_log_store_buffer_size", v)
                .unwrap();
        }
        if let Some(v) = self.streaming_over_window_cache_policy.as_ref() {
            table
                .upsert("streaming.developer.over_window_cache_policy", v)
                .unwrap();
        }
        if let Some(v) = self.streaming_cache_refill_policy.as_ref() {
            table
                .upsert("streaming.developer.cache_refill_policy", v)
                .unwrap();
        }
        for (key, value) in [
            (
                "streaming.developer.project_expr_concurrency",
                self.streaming_project_expr_concurrency.as_ref(),
            ),
            (
                "streaming.developer.project_expr_inflight_request_concurrency",
                self.streaming_project_expr_inflight_request_concurrency
                    .as_ref(),
            ),
        ] {
            if let Some(value) = value {
                table.upsert(key, value).with_context(|| {
                    format!(
                        "failed to build initial streaming configuration override: {key}={value}"
                    )
                })?;
            }
        }

        let res = toml::to_string(&table)?;

        // Validate all fields are valid by trying to merge it to the default config.
        if !res.is_empty() {
            let merged =
                merge_streaming_config_section(&StreamingConfig::default(), res.as_str())?.unwrap();

            let unrecognized_keys = merged.unrecognized_keys().collect_vec();
            if !unrecognized_keys.is_empty() {
                bail!("unrecognized configs: {:?}", unrecognized_keys);
            }
        }

        Ok(res)
    }
}

#[cfg(test)]
mod test {
    use expect_test::expect;

    use super::*;

    #[derive(SessionConfig)]
    struct TestConfig {
        #[parameter(default = 1, flags = "NO_ALTER_SYS", alias = "test_param_alias" | "alias_param_test")]
        test_param: i32,
        #[parameter(default = false, deprecated = "deprecated test notice")]
        deprecated_test_param: bool,
    }

    #[test]
    fn test_session_config_alias() {
        let mut config = TestConfig::default();
        config.set("test_param", "2".to_owned(), &mut ()).unwrap();
        assert_eq!(config.get("test_param_alias").unwrap(), "2");
        config
            .set("alias_param_test", "3".to_owned(), &mut ())
            .unwrap();
        assert_eq!(config.get("test_param_alias").unwrap(), "3");
        assert!(TestConfig::check_no_alter_sys("test_param").unwrap());
        assert_eq!(
            TestConfig::deprecated_notice("deprecated_test_param").unwrap(),
            Some("deprecated test notice")
        );
        assert_eq!(TestConfig::deprecated_notice("test_param").unwrap(), None);
    }

    #[test]
    fn test_initial_streaming_config_override() {
        let mut config = SessionConfig::default();
        config
            .set_streaming_join_encoding(Some(JoinEncodingType::Cpu).into(), &mut ())
            .unwrap();
        config
            .set_streaming_over_window_cache_policy(
                Some(OverWindowCachePolicy::RecentFirstN).into(),
                &mut (),
            )
            .unwrap();
        config
            .set_streaming_cache_refill_policy(Some(CacheRefillPolicy::Both).into(), &mut ())
            .unwrap();

        // Check the converted config override string.
        let override_str = config.to_initial_streaming_config_override().unwrap();
        expect![[r#"
            [streaming.developer]
            cache_refill_policy = "both"
            join_encoding_type = "cpu_optimized"
            over_window_cache_policy = "recent_first_n"
        "#]]
        .assert_eq(&override_str);

        // Try merging it to the default streaming config.
        let merged = merge_streaming_config_section(&StreamingConfig::default(), &override_str)
            .unwrap()
            .unwrap();
        assert_eq!(merged.developer.join_encoding_type, JoinEncodingType::Cpu);
        assert_eq!(
            merged.developer.over_window_cache_policy,
            OverWindowCachePolicy::RecentFirstN
        );
        assert_eq!(
            merged.developer.cache_refill_policy,
            CacheRefillPolicy::Both
        );
    }

    #[test]
    fn test_initial_projection_config_override() {
        let mut config = SessionConfig::default();
        assert_eq!(config.to_initial_streaming_config_override().unwrap(), "");
        config
            .set_streaming_project_expr_concurrency(Some(0).into(), &mut ())
            .unwrap();
        config
            .set_streaming_project_expr_inflight_request_concurrency(Some(13).into(), &mut ())
            .unwrap();
        let merged = merge_streaming_config_section(
            &StreamingConfig::default(),
            &config.to_initial_streaming_config_override().unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(merged.developer.project_expr_concurrency, 0);
        assert_eq!(
            merged.developer.project_expr_inflight_request_concurrency,
            13
        );
        config
            .set_streaming_project_expr_concurrency(None.into(), &mut ())
            .unwrap();
        config
            .set_streaming_project_expr_inflight_request_concurrency(None.into(), &mut ())
            .unwrap();
        assert_eq!(config.to_initial_streaming_config_override().unwrap(), "");
    }

    #[test]
    fn test_projection_config_bounds() {
        let max = usize::try_from(i64::MAX).unwrap_or(usize::MAX);
        for (name, key) in [
            (
                "streaming_project_expr_concurrency",
                "project_expr_concurrency",
            ),
            (
                "streaming_project_expr_inflight_request_concurrency",
                "project_expr_inflight_request_concurrency",
            ),
        ] {
            let mut config = SessionConfig::default();
            for value in [0, 1, max] {
                config.set(name, value.to_string(), &mut ()).unwrap();
                let override_str = config.to_initial_streaming_config_override().unwrap();
                let table: toml::Table = override_str.parse().unwrap();
                assert_eq!(
                    table["streaming"]["developer"][key].as_integer(),
                    Some(i64::try_from(value).unwrap())
                );
            }
            for value in [
                "-1",
                "9223372036854775808",
                "18446744073709551615",
                "18446744073709551616",
            ] {
                let err = config.set(name, value.to_owned(), &mut ()).unwrap_err();
                assert!(
                    matches!(err, SessionConfigError::InvalidValue { entry, .. } if entry == name)
                );
                assert_eq!(config.get(name).unwrap(), max.to_string());
                assert!(config.to_initial_streaming_config_override().is_ok());
            }
            config.set(name, String::new(), &mut ()).unwrap();
            assert_eq!(config.to_initial_streaming_config_override().unwrap(), "");
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn test_projection_config_override_serialization_error() {
        // Deserialization can bypass SET validation, e.g. for persisted session defaults.
        for (name, key) in [
            (
                "streaming_project_expr_concurrency",
                "streaming.developer.project_expr_concurrency",
            ),
            (
                "streaming_project_expr_inflight_request_concurrency",
                "streaming.developer.project_expr_inflight_request_concurrency",
            ),
        ] {
            let mut value = serde_json::to_value(SessionConfig::default()).unwrap();
            value[name] = "9223372036854775808".into();
            let config: SessionConfig = serde_json::from_value(value).unwrap();
            let err = config.to_initial_streaming_config_override().unwrap_err();
            assert_eq!(
                err.to_string(),
                format!(
                    "failed to build initial streaming configuration override: {key}=9223372036854775808"
                )
            );
            assert!(
                err.0
                    .downcast_ref::<crate::config::mutate::ConfigMutateError>()
                    .is_some()
            );
        }
    }

    #[test]
    fn test_streaming_parallelism_defaults() {
        let config = SessionConfig::default();

        assert_eq!(config.streaming_parallelism(), ConfigParallelism::Default);
        assert_eq!(
            config.streaming_parallelism_for_table(),
            ConfigParallelism::Default
        );
        assert_eq!(
            config.streaming_parallelism_for_source(),
            ConfigParallelism::Default
        );
        assert_eq!(
            config.streaming_parallelism_for_sink(),
            ConfigParallelism::Default
        );
        assert_eq!(
            config.streaming_parallelism_for_index(),
            ConfigParallelism::Default
        );
        assert_eq!(
            config.streaming_parallelism_for_materialized_view(),
            ConfigParallelism::Default
        );
        assert!(!config.streaming_unsafe_allow_upsert_sink_pk_mismatch());
    }

    #[test]
    fn test_streaming_parallelism_default_round_trip() {
        let mut config = SessionConfig::default();

        assert_eq!(config.get("streaming_parallelism").unwrap(), "default");
        assert_eq!(
            config.get("streaming_parallelism_for_table").unwrap(),
            "default"
        );
        assert_eq!(
            config.get("streaming_parallelism_for_source").unwrap(),
            "default"
        );

        config
            .set("streaming_parallelism", "default".to_owned(), &mut ())
            .unwrap();
        assert_eq!(config.get("streaming_parallelism").unwrap(), "default");

        config
            .set("streaming_parallelism", "bounded(16)".to_owned(), &mut ())
            .unwrap();
        config
            .set(
                "streaming_parallelism_for_table",
                "bounded(8)".to_owned(),
                &mut (),
            )
            .unwrap();
        config
            .set(
                "streaming_parallelism_for_source",
                "bounded(8)".to_owned(),
                &mut (),
            )
            .unwrap();

        assert_eq!(
            config.reset("streaming_parallelism", &mut ()).unwrap(),
            "default"
        );
        assert_eq!(
            config
                .reset("streaming_parallelism_for_table", &mut ())
                .unwrap(),
            "default"
        );
        assert_eq!(
            config
                .reset("streaming_parallelism_for_source", &mut ())
                .unwrap(),
            "default"
        );
    }
    #[test]
    fn test_streaming_parallelism_for_backfill_accepts_default_and_fixed() {
        let mut config = SessionConfig::default();

        config
            .set(
                "streaming_parallelism_for_backfill",
                "default".to_owned(),
                &mut (),
            )
            .unwrap();
        assert_eq!(
            config.get("streaming_parallelism_for_backfill").unwrap(),
            "default"
        );

        config
            .set(
                "streaming_parallelism_for_backfill",
                "2".to_owned(),
                &mut (),
            )
            .unwrap();
        assert_eq!(config.streaming_parallelism_for_backfill().to_string(), "2");
    }

    #[test]
    fn test_streaming_parallelism_for_backfill_rejects_adaptive_modes() {
        let mut config = SessionConfig::default();
        let expected = "Only `default` or fixed backfill parallelism is supported here; adaptive backfill strategy is deferred to a later change.";

        for value in ["adaptive", "bounded(2)", "ratio(0.5)"] {
            let err = config
                .set(
                    "streaming_parallelism_for_backfill",
                    value.to_owned(),
                    &mut (),
                )
                .unwrap_err();

            match err {
                SessionConfigError::InvalidValue {
                    entry,
                    value: actual_value,
                    source,
                } => {
                    assert_eq!(entry, "streaming_parallelism_for_backfill");
                    assert_eq!(actual_value, value);
                    assert_eq!(source.to_string(), expected);
                }
                other => panic!("unexpected error: {other:?}"),
            }
        }
    }
}
