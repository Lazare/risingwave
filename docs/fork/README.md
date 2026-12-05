# The fork

This repository is a fork of [RisingWave](https://github.com/risingwavelabs/risingwave). Its
upstream base is the tag **`v3.1.2`**. This directory describes every evolution the fork makes on
top of that tag, with its justification:

- [`evolutions/`](evolutions/): one file per feature, engine change, optimizer rule (or tightly
  related rule family), operational change or tool;
- [`corrections/`](corrections/): one file per correctness fix of upstream code (maintained
  separately);
- [`upgrades/`](upgrades/): what an operator must know before upgrading a cluster in place across
  a change of persisted format.

Links to design notes point to `docs/dev/src/design/`. Those notes live on the branches that carry
the corresponding code (the `fork/*` branches and the integration branches), so the links resolve
there, not on a branch that holds only this documentation.

## Organisation

### `fork/*` branches and `integration/v3.1.2`

Every `fork/*` branch starts from the tag `v3.1.2` and holds one theme in one to three commits
(code, tests, docs), so that it can be carried alone to a new upstream version
(`git rebase --onto <new tag> <old tag> fork/<name>`).

`integration/v3.1.2` is the tag plus the 16 `fork/*` branches merged `--no-ff` in the fixed order
of `scripts/fork/rebuild-integration.sh <tag> <integration branch> [remote]` (on
`fork/ci-validation`): fixes of upstream code first (`fork/fix-snapshot-backfill`,
`fork/fix-batch-hash-agg-spill`, `fork/fix-last-seen-value-null`, `fork/fix-webhook-unready-worker`,
`fork/optimizer`), then features (`fork/selective-barriers`, `fork/pg-cdc-native-engine`,
`fork/postgres-sink-group`, `fork/sink-append-only-force-compaction`, `fork/upstream-udf-purity`,
`fork/batch-resource-governance`, `fork/resource-journal-and-nofile-limit`, `fork/license`), then
tooling (`fork/ci-multiarch-image`, `fork/ci-validation`), and this documentation (`fork/docs`)
last. Between two upstream versions, a change is committed on the `fork/*` branch concerned and
merged again into the integration branch.

Two workflows (see [ci-validation](evolutions/ci-validation.md)) check each branch alone
(`fork-branches-check.yml`, push to `check/**`) and validate the integration branch end to end
(`fork-validation.yml`, push to `validate/**`).

### Plan-reduction prototype line

`integration/v3.1.2-plan-reduction` is `integration/v3.1.2` plus a stack of prototype branches
(`proto/*`), mostly optimizer rules, merged through intermediate branches (`proto/plan-reduction-int*`).
Every rule of this line is behind a session variable, except the
[state reads of new hash aggregation groups](evolutions/hash-agg-new-group-state-reads.md) (rc15, no
variable). The [locality backfill rules](evolutions/locality-backfill-rules.md) are on by default
since rc14, and the rules that never change a result and only remove work are on by default since
rc16 (see [Defaults since rc16](#defaults-since-rc16)); every other rule is **off by default**. Images
of this line are built with the [multi-arch workflow](evolutions/ci-multiarch-image.md) and tagged
`integration-v3.1.2-plan-reduction-rc<N>`; **rc8** (commit `ef92fca4cd`) is the current one. The
main design note of the line is `docs/dev/src/design/streaming-plan-reduction.md` (it covers batch
rules too), with `docs/dev/src/design/batch-memory-safety.md` for batch memory.

First release candidate per evolution (rc4 is the earliest image considered here; "rc4" means
"present in rc4 or earlier"):

| Image | Commit | Adds |
|---|---|---|
| rc4 | `b67aee74d2` | all streaming rules of the first rounds; batch overflow wait limit and release of memory on cancellation |
| rc5 | `56616642f3` | batch key reductions, `lag` rewrite, batch unnesting / union rules, status ladder, cost-based join ordering (rows), cardinality feedback step 1 |
| rc6 | `1ba0860346` | a correction only (set operations and column pruning, see [`corrections/`](corrections/)) |
| rc7 | `75208b708d` | null join keys, batch second pass, window top-n |
| rc8 | `ef92fca4cd` | narrow value aggregates, distributed union, spill on memory wait and accounting fixes, cardinality learning, width-aware join cost |
| rc15 | head of `integration/v3.1.2-plan-reduction` at rc15 | locality backfill refinements (prefix, constant columns, shares, monotone expressions), no provider below an aggregation with materialized inputs (opt-in), injective functions and extended unique keys (opt-in), no state reads for new hash aggregation groups |
| rc16 | head of `integration/v3.1.2-plan-reduction` at rc16 | the exact plan reductions on by default (see [Defaults since rc16](#defaults-since-rc16)); an upsert Postgres sink sends only the last operation of a batch on each key |
| rc17 | head of `integration/v3.1.2-plan-reduction` at rc17 | cross joins with a small side copied to every actor or task, cross joins and uncorrelated `EXISTS` in streaming jobs (one-row gate), distribution of materialized views over joins (all opt-in) |
| rc18 | head of `integration/v3.1.2-plan-reduction` at rc18 | semi and anti joins whose correlation is fixed to the same constant on both sides test the one-row gate, column facts through `ProjectSet`, batch copies the proven one-row side of an inner nested loop join (within the rc17 variables); unique keys through `Expand` branches and of full outer joins, functional dependencies of materialized views in the catalog (opt-in); Postgres sink `write_mode = 'batch'` (opt-in); fix: a join without equality over scans shared by `streaming_share_union_scans` is no longer refused as a nested-loop join |

### Enabling a session variable

The plan-reduction variables carry the `SESSION_INIT` flag: they can be set per session (`SET`), as
a default for every session (`ALTER SYSTEM SET`), or in the `[session_init]` section of
`risingwave.toml` (values quoted; only seeds parameters not yet persisted). Streaming variables act
when a streaming job is created: existing jobs keep their plan until they are recreated.

### Defaults since rc16

A rule is on by default when it is exact for every input (`NULL`s, duplicates, empty inputs,
retractions, watermarks; no fallible expression evaluated on rows the original plan did not
evaluate) and its plan is never worse than the original one: it only removes operators, state,
scans, exchanges or rows, or replaces an operator by a cheaper one, without any choice made on
estimates, widths or learned ratios (deterministic, infallible predicates derived or pushed below
a join count as removing rows). The other rules trade one cost for another, rely on estimates, or
evaluate expressions on more rows, and stay off.

On by default since rc16:

- streaming: `streaming_prune_empty_relation`, `streaming_simplify_on_unique_key`,
  `streaming_preserve_mv_key`, `streaming_merge_lookups_under_dedup`,
  `streaming_merge_union_scans`, `streaming_status_ladder_case`,
  `streaming_simplify_null_join_keys`, `streaming_distributed_union`,
  `streaming_null_safe_eq_to_eq`, `streaming_simplify_exists_subquery`,
  `streaming_reduce_outer_joins`, `streaming_inline_values_join`,
  `streaming_derive_or_restrictions`, `streaming_or_join_to_union` (a join it rewrites could not be
  planned in streaming otherwise), `streaming_set_operation_to_count`,
  `streaming_merge_set_operation_filters`, `streaming_prune_null_union_branches`,
  `streaming_fold_null_contradictions`, `streaming_push_filters_below_group_topn`;
- batch: `batch_simplify_column_facts`, `batch_simplify_on_unique_key`,
  `batch_status_ladder_case`, `batch_rewrite_lag_duplicates`, `batch_simplify_null_join_keys`,
  `batch_null_safe_eq_to_eq`, `batch_simplify_exists_subquery`, `batch_reduce_outer_joins`,
  `batch_inline_values_join`, `batch_derive_or_restrictions`,
  `batch_merge_set_operation_filters`, `batch_prune_null_union_branches`,
  `batch_join_keys_not_null`, `batch_date_range_predicates`, `batch_fold_null_contradictions`,
  `batch_streaming_unordered_group_topn`, `batch_push_filters_below_group_topn`.

Examined for rc16 and left off although exact in their main case: `*_simplify_in_lists_and_coalesce`
(an empty intersection in a join condition folds the condition into `FALSE`, which loses its
equalities: a full join or a temporal join that planned before no longer plans in streaming, and a
batch full join becomes a nested loop join), and `*_reduce_group_keys` (a `numeric` group column
read through `internal_last_seen_value` keeps the scale of the stored value, `219709.60`, where the
group key printed it normalized, `219709.6`: equal values, different text; seen on TPC-H Q18), and
`batch_reduce_keys_after_conversions` (its second pass of the key reductions changes the plan of a
status ladder so that `batch_status_ladder_case` no longer applies).

A new default only reaches a **new cluster**: the meta node stores every session parameter at
startup and the stored value wins over the built-in default, so a cluster that already ran an
earlier image keeps `false` until `ALTER SYSTEM SET <variable> = true` (or `= DEFAULT`).

## Index

Kinds: feature, engine, optimizer rule, operations, tooling. Statuses: **integrated** (in a `fork/*`
branch merged into `integration/v3.1.2`, hence also in every plan-reduction image), **prototype in
rcN** (first image that contains it, present in rc8), **candidate** (code on a published branch, not
in any image), **in progress** (no published code).

| Evolution | Kind | Branch | Status | Variables or configuration (default) |
|---|---|---|---|---|
| [Selective barriers](evolutions/selective-barriers.md) | engine | `fork/selective-barriers` | integrated | `[meta.developer] enable_selective_barrier` (false) |
| [Native Postgres CDC engine](evolutions/pg-cdc-native-engine.md) | feature | `fork/pg-cdc-native-engine` | integrated | source option `cdc.engine` (`debezium`) |
| [Postgres sink groups](evolutions/postgres-sink-group.md) | feature | `fork/postgres-sink-group` | integrated | `postgres` connection, `sink_order = 'last'`, `pool.max_size` (4), `log_function` (none) |
| [`force_compaction` for `force_append_only` sinks](evolutions/sink-append-only-force-compaction.md) | feature | `fork/sink-append-only-force-compaction` | integrated | sink option `force_compaction` (false) |
| [UDF purity](evolutions/udf-purity.md) (upstream mechanism, replaces UDF volatility; [upgrade note](upgrades/udf-purity.md)) | feature | `fork/upstream-udf-purity` | candidate (rc12) | `IMMUTABLE`, `WITH (unsafe_skip_materializing_exprs = true)` (false) |
| [Batch resource governance](evolutions/batch-resource-governance.md) | engine | `fork/batch-resource-governance` | integrated | `[batch]` memory ratios and limits, `overflow_memory_wait_secs` (300), `[storage] batch_read_stale_snapshot_from_meta` (false) |
| [Resource journal and open file limit](evolutions/resource-journal-and-nofile-limit.md) | operations | `fork/resource-journal-and-nofile-limit` | integrated | `RW_RESOURCE_JOURNAL_INTERVAL_SECS` (60) |
| [Barrier stall warning](evolutions/barrier-stall-warning.md) | operations | `fork/barrier-stall-warning` | candidate | `[streaming.developer] barrier_stall_warn_threshold_secs` (120, 0 disables) |
| [Snapshot backfill lag warning](evolutions/snapshot-backfill-lag-warning.md) | operations | `fork/fix-snapshot-backfill` | candidate | `[meta.developer] snapshot_backfill_lag_warn_threshold_secs` (300, 0 disables), `snapshot_backfill_lag_warn_max_interval_secs` (1800) |
| [Block cache read buffers](evolutions/block-cache-read-buffers.md) | engine | `fork/block-cache-exact-buffers` | candidate | none |
| [Memory manager exhausted warning](evolutions/memory-manager-exhausted-warning.md) | operations | `fork/memory-manager-exhausted-warning` | candidate | `[streaming.developer] memory_manager_exhausted_warn_threshold_secs` (60, 0 disables) |
| [Default license](evolutions/license.md) | operations | `fork/license` | integrated | none |
| [Multi-arch image workflow](evolutions/ci-multiarch-image.md) | tooling | `fork/ci-multiarch-image` | integrated | workflow inputs |
| [Validation workflows and rebuild script](evolutions/ci-validation.md) | tooling | `fork/ci-validation` | integrated | `check/**`, `validate/**` |
| [Column facts and empty relations](evolutions/column-facts-and-empty-relations.md) | optimizer rule | `proto/streaming-prune-empty-relation`, `proto/plan-reduction-batch-keys` | prototype in rc4 (batch rc5), facts through `ProjectSet` in rc18 | `streaming_prune_empty_relation`, `batch_simplify_column_facts` (true since rc16) |
| [Unique-key simplifications](evolutions/unique-key-simplifications.md) | optimizer rule | same | prototype in rc4 (batch rc5) | `streaming_simplify_on_unique_key`, `batch_simplify_on_unique_key` (true since rc16) |
| [Repeated lookup merge](evolutions/repeated-lookup-merge.md) | optimizer rule | `proto/streaming-merge-repeated-lookups`, `proto/plan-reduction-flat-lookups`, `proto/plan-reduction-batch-keys` | prototype in rc4 (batch rc5) | `streaming_merge_repeated_lookups`, `batch_merge_repeated_lookups` (false) |
| [Duplicates a consumer does not see](evolutions/lookups-under-dedup.md) | optimizer rule | `proto/plan-reduction-flat-lookups` | prototype in rc4 | `streaming_merge_lookups_under_dedup` (true since rc16) |
| [Union join factoring](evolutions/union-join-factoring.md) | optimizer rule | `proto/streaming-merge-repeated-lookups`, `proto/plan-reduction-union-derived`, `proto/plan-reduction-batch-unnest` | prototype in rc4 (batch rc5) | `streaming_factor_union_join`, `batch_factor_union_join` (false) |
| [Union scans](evolutions/union-scans.md) | optimizer rule | `proto/plan-reduction-union-scans`, `proto/plan-reduction-batch-unnest` | prototype in rc4 (batch rc5) | `streaming_merge_union_scans` (true since rc16), `streaming_share_union_scans`, `batch_merge_union_scans` (false) |
| [Status ladder with one `CASE`](evolutions/status-ladder-case.md) | optimizer rule | `proto/plan-reduction-union-scans` | prototype in rc5 | `streaming_status_ladder_case`, `batch_status_ladder_case` (true since rc16) |
| [Aggregating subquery unnesting](evolutions/aggregating-subquery-unnesting.md) | optimizer rule | `proto/streaming-simplify-subquery-unnesting`, `proto/plan-reduction-batch-unnest` | prototype in rc4 (batch rc5) | `streaming_simplify_subquery_unnesting`, `batch_simplify_subquery_unnesting` (false) |
| [Lateral table functions, self-aggregate join](evolutions/lateral-table-functions.md) | optimizer rule | `proto/plan-reduction-lateral`, `proto/plan-reduction-batch-unnest`, `proto/plan-reduction-key-self-join` | prototype in rc4 (batch rc5); extended form on its branch | `streaming_unnest_lateral_functions`, `batch_unnest_lateral_functions`, `streaming_fold_key_self_join`, `batch_fold_key_self_join` (false) |
| [Stacked aggregations](evolutions/stacked-aggregations.md) | optimizer rule | `proto/plan-reduction-shared-aggs` | prototype in rc4 | `streaming_merge_stacked_aggregations` (false) |
| [Identical sub-plan sharing (streaming)](evolutions/identical-subplan-sharing.md) | optimizer rule | `proto/plan-reduction-shared-aggs` | prototype in rc4 | `streaming_share_identical_subplans` (false) |
| [Null join keys](evolutions/null-join-keys.md) | optimizer rule | `proto/plan-reduction-nullkey` | prototype in rc7 | `streaming_simplify_null_join_keys`, `batch_simplify_null_join_keys` (true since rc16) |
| [Narrow value aggregates](evolutions/narrow-value-aggregates.md) | optimizer rule | `proto/plan-reduction-narrow-value` | prototype in rc8 | `streaming_narrow_value_aggregates`, `batch_narrow_value_aggregates` (false) |
| [`lag` duplicates](evolutions/lag-duplicates.md) | optimizer rule | `proto/plan-reduction-batch-lag` | prototype in rc5 | `batch_rewrite_lag_duplicates` (true since rc16) |
| [Batch second pass, window top-n](evolutions/batch-second-pass-and-window-topn.md) | optimizer rule | `proto/plan-reduction-batch-pass2` | prototype in rc7 | `batch_reduce_keys_after_conversions`, `batch_over_window_to_topn` (false) |
| [Distributed union](evolutions/distributed-union.md) | optimizer rule | `proto/plan-reduction-batch-union-dist` | prototype in rc8 | `batch_distributed_union` (false) |
| [Cost-based join ordering with widths](evolutions/cost-based-join-ordering.md) | optimizer rule | `proto/plan-reduction-batch-joinorder` | prototype in rc5 (widths rc8) | `batch_cost_based_join_ordering` (false) |
| [Cardinality feedback and learning](evolutions/cardinality-feedback.md) | optimizer rule | `proto/batch-cardinality-feedback`, `proto/batch-cardinality-feedback-learning` | prototype in rc5 (learning rc8) | `batch_cardinality_feedback`, `batch_cardinality_feedback_learning` (false) |
| [Batch memory safety, spill on memory wait](evolutions/batch-memory-safety.md) | engine | `proto/plan-reduction-batch-mem-safety` | prototype in rc8 | `batch_spill_on_memory_wait` (false) |
| [Exchange buffer accounting](evolutions/exchange-buffer-accounting.md) | engine | `proto/plan-reduction-batch-exchange-mem` | candidate | `batch_exchange_buffer_max_mb` (0), `batch_compact_shuffle_output` (false) |
| [Shared sub-plan spool](evolutions/batch-spool.md) | optimizer rule | `proto/plan-reduction-batch-spool` | candidate | `batch_share_identical_subplans` (false) |
| [Limit / top-n pushdown](evolutions/limit-pushdown.md) | optimizer rule | `proto/plan-reduction-batch-limit` | candidate | `batch_push_down_limit` (false) |
| [Locality backfill through joins and computed columns](evolutions/locality-backfill-rules.md) | optimizer rule | `work/locality-backfill-precise-rule`, `work/locality-backfill-rule-refine`, `work/locality-provider-below-agg` | prototype in rc14 (refinements rc15) | `locality_backfill_through_joins` (true), `locality_backfill_through_expressions` (`order_preserving`), `locality_backfill_through_monotone_expressions` (true), `locality_backfill_skip_provider_below_materialized_agg` (false) |
| [Distribution of materialized views over joins](evolutions/mv-distribution-guard.md) | optimizer rule | `work/mv-distribution-guard` | prototype in rc17 | `streaming_mv_distribution_guard` (false) |
| [Injective functions and extended unique keys](evolutions/injective-functions-and-extended-unique-keys.md) | optimizer rule | `work/injective-functions-agg-removal` | prototype in rc15 | `streaming_extended_unique_keys`, `batch_extended_unique_keys` (false), `CREATE FUNCTION ... WITH (unsafe_assume_injective = true)` |
| [Unique keys through the branches of an `Expand`](evolutions/expand-branch-keys.md) | optimizer rule | `work/keys-expand-discriminator` | prototype in rc18 | `streaming_expand_branch_keys`, `batch_expand_branch_keys` (false) |
| [Unique keys of full outer joins](evolutions/full-outer-join-keys.md) | optimizer rule | `work/keys-full-outer-join` | prototype in rc18 | `streaming_full_outer_join_keys`, `batch_full_outer_join_keys` (false) |
| [Functional dependencies of materialized views in the catalog](evolutions/mv-functional-dependencies.md) | optimizer rule, catalog | `work/keys-catalog-fds` | prototype in rc18 | `streaming_mv_functional_dependencies`, `batch_mv_functional_dependencies` (false) |
| [Reduced stream key of materialized views](evolutions/stream-key-reduction.md) | optimizer rule, catalog | `work/keys-stage-b` | prototype | `streaming_reduce_stream_key`, `streaming_reduce_stream_key_with_exchange` (false) |
| [Stream key of a join whose side is read by a constant key](evolutions/join-stream-key-constants.md) | optimizer rule | `work/keys-r4` | prototype | `streaming_reduce_join_stream_key` (false) |
| [State reads of new hash aggregation groups](evolutions/hash-agg-new-group-state-reads.md) | engine | `work/agg-skip-empty-minput-loads` | prototype in rc15 | none |
| [Cross joins with a small side copied to every actor or task](evolutions/broadcast-small-join-side.md) | optimizer rule | `work/streaming-constant-join-broadcast`, `work/constant-facts-and-gate` | prototype in rc17, extended in rc18 (constant correlations, facts through `ProjectSet`) | `streaming_allow_cross_join` (false), `streaming_broadcast_small_join_side` (false), `streaming_broadcast_small_join_side_max_proven_rows` (10), `streaming_broadcast_small_join_side_max_estimated_rows` (0), `batch_broadcast_cross_join_max_proven_rows` (10), `batch_broadcast_cross_join_max_bytes` (8 MiB) |
| [Rules in progress](evolutions/in-progress-rules.md) (limit-distinct, null-safe equality, `EXISTS` simplification, outer join reduction) | optimizer rule | none published | in progress | not defined |

## Known divergences

Behaviours of upstream that differ between streaming and batch, found by the tests of the fork and
not fixed, are described in [`divergences/`](divergences/):

- [A streaming full outer join drops the rows whose stream key is all `NULL`](divergences/streaming-full-outer-join-null-keys.md).

## Validation

The plan-reduction rules were validated on a validation set taken from a real production codebase:

- **batch**: about a thousand data quality tests (dbt data tests) over non-materialized views;
- **streaming**: several hundred materialized views and sinks.

The figures below compare the plans with every rc8 rule on against every rule off, rule by rule.
They are **planner-level counts** (operators in the plans), not run times.

| Operators in the plans | Batch (data quality tests) | Streaming (materialized views and sinks) |
|---|---|---|
| All operators | -39% | -9% |
| Joins | -51% | -11% |
| Aggregations | -44% | -15% |
| Scans | -40% | -10% |
| Exchanges | -49% | -10% |
| Gathers of a whole input into one task (`Exchange Single`) | -63% | - |
| Sorts and over windows | about -85% | - |

Rule-specific figures are in the files of the rules concerned
([narrow value aggregates](evolutions/narrow-value-aggregates.md),
[distributed union](evolutions/distributed-union.md), [shared sub-plan spool](evolutions/batch-spool.md)).
Every rule is written as a general algebraic rewrite with its own correctness argument; the
validation set only serves to find candidate patterns and measure gains. Each rule also has
synthetic differential end-to-end tests (every query run with and without its variable, results
compared as multisets after rounds of inserts, updates and deletes).

## Corrections

Fixes of upstream code are not evolutions and are documented in [`corrections/`](corrections/),
one file per fix. The fix branches are:

| Branch | Subject (from its commit) | In `integration/v3.1.2` |
|---|---|---|
| `fork/fix-snapshot-backfill` | snapshot backfill deadlock, scan stream key, `now()` epoch | yes |
| `fork/fix-batch-hash-agg-spill` | spill of the batch hash aggregation | yes |
| `fork/optimizer` | first/last value pruning, empty group key, empty relations in batch | yes |
| `fork/fix-last-seen-value-null` | `internal_last_seen_value` and `NULL` inputs | yes |
| `fork/fix-webhook-unready-worker` | webhook request during recovery answers 503 | yes |

Fixes made inside the plan-reduction line (for example the column pruning of set operations shipped
in rc6) are documented there too.
