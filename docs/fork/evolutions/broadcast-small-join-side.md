# Cross joins with a small side copied to every actor (streaming) or task (batch)

| | |
|---|---|
| Kind | optimizer rule and distribution (streaming and batch); performance defect of upstream plans, not a wrong result |
| Branch | `work/streaming-constant-join-broadcast` |
| Status | prototype in rc17, extended in rc18 (constant correlations, column facts through `ProjectSet`, batch choice of the copied side) |
| Variables | streaming: `streaming_allow_cross_join` (false), `streaming_broadcast_small_join_side` (false), `streaming_broadcast_small_join_side_max_proven_rows` (10), `streaming_broadcast_small_join_side_max_estimated_rows` (0); batch: `batch_broadcast_cross_join` (false, extended), `batch_broadcast_cross_join_max_proven_rows` (10), `batch_broadcast_cross_join_max_bytes` (8 MiB) |

## Summary

- **Streaming, cross joins accepted** (`streaming_allow_cross_join`, off by default). A join
  without equality between its sides (`CROSS JOIN`, a comma join, `ON true`, or only other
  conditions), which a streaming job refused, is planned as the join on a constant key that users
  write by hand (`ON 1 = 1`), with a notice at creation. It only turns an error into a plan.
- **Streaming, small side copied** (`streaming_broadcast_small_join_side`). A join whose
  equalities all compare the same constant on both sides runs in every actor instead of one: the
  large side is spread over the actors by a salt computed from its stream key, and every actor
  holds a copy of the small side. For inner, left outer, left semi and left anti joins whose right
  side is small (and their mirrors with the small side on the left): it provably has at most
  `streaming_broadcast_small_join_side_max_proven_rows` rows (10), or, opt-in, the planner
  estimates it to have fewer than `streaming_broadcast_small_join_side_max_estimated_rows`. When
  the small side has a fixed stream key (one row at every moment), the stream key of the join is
  the stream key of the large side alone: the key of the small side and the constant are no longer
  hidden key columns of the materialized views above it.
- **Batch.** `batch_broadcast_cross_join` now also covers left outer, left semi and left anti
  joins on a constant (or without equality): their right side, when small, is put on the left, so
  that the nested loop join copies it to every task instead of gathering both sides into one task.
  A side is small when it provably has at most `batch_broadcast_cross_join_max_proven_rows` rows
  (10), or when its estimated memory is at most `batch_broadcast_cross_join_max_bytes` (8 MiB): a
  batch plan lives for one query, so an estimate is enough there.

**Limits.** Each limit is a session variable (`SET`, `ALTER SYSTEM SET`, `[session_init]`), and 0
disables its test. The boolean `streaming_broadcast_small_join_side` stays the switch of the
streaming rule: its limits only say which sides qualify.

## Motivation

Upstream plans the join on the constant as a hash join whose both inputs are distributed by the
constant:

```text
StreamHashJoin { type: LeftOuter, predicate: 1:Int32 = 1:Int32 }
├─StreamExchange { dist: HashShard(1:Int32) }     every row of the large side to one actor
│ └─StreamProject { exprs: [f.k, f.x, 1:Int32] }
└─StreamExchange { dist: HashShard(1:Int32) }
  └─StreamProject { exprs: [c.rate, 1:Int32, c.name] }
    └─StreamTableScan { table: c, ... }            WHERE name = 'main': one row
```

- The join runs in one actor, whatever the parallelism of the job, and its state holds every row of
  the large side in one virtual node.
- A materialized view that only projects the join keeps its distribution: the view is distributed
  by the constant (`distribution key | 1:Int32` in its catalog), all its rows are in one virtual
  node, and every job that later reads it backfills it through one actor.
- Its stream key holds the key of the small side and the constant as hidden columns, and every view
  above it inherits them.

The usual shapes: a configuration table read by its primary key, a gate view of zero or one row
(`JOIN gate ON 1 = 1`), an aggregation without group key.

## What it does (streaming)

In `LogicalJoin::logical_rewrite_for_stream`, once its inputs have their final stream keys:

1. **Cross join.** Every equality between the sides compares two columns that hold the same
   non-`NULL` constant in every row of their sides (column facts, as in `ConstantKeyJoinRule`).
   Those equalities are `TRUE` for every pair of rows and are removed; another equality makes the
   join an ordinary hash join, which is kept.
2. **Small side.** The side that may be copied is the one whose unmatched rows the join does not
   output: the right side of an inner, left outer, left semi or left anti join, the left side of an
   inner, right outer, right semi or right anti join; never a side of a full outer join. It must
   be small: when `streaming_broadcast_small_join_side_max_proven_rows` is not 0, provably at
   most that many rows (`row_count_upper_bound`, below), or an empty unique key (a view whose
   proven unique keys include the empty key); or, when
   `streaming_broadcast_small_join_side_max_estimated_rows` is not 0, provably fewer rows than that
   number, or fewer by the estimates of the planner (table statistics).

   `row_count_upper_bound` (`optimizer/rule/row_bound.rs`, reusable) derives a bound that holds
   whatever the data: constant rows; a limit or a top-n without group (its limit); an aggregation
   without group key (one row); a scan or a filter whose predicate restricts every column of a
   unique key to constants (`=`, `IS NOT DISTINCT FROM`, `IN` of constants: the product of the
   number of constants, so `pk IN ('a', 'b', 'c')` gives 3); projections, filters, grouped
   aggregations, dedups, over windows and top-n per group keep the bound of their input; a
   `UNION` sums its inputs; a join multiplies them (a left outer join counts a padded row for an
   empty right side), semi and anti joins keep their kept side; and the bound of
   `CardinalityVisitor` when it is lower.
3. **Salt.** With `n` the number of virtual nodes of the job (`streaming_max_parallelism`):
   - the large side `L` gets a column `v = rw_vnode(n, <stream key of L>)::bigint`, a number in
     `0..n` that only depends on the stream key of the row;
   - the small side `R` is copied `n` times by a `ProjectSet` of `generate_series(0, n - 1)`,
     whose `projected_row_id` (the index of the copy, `0..n`) is kept;
   - the join is on `v = projected_row_id`, with the other conditions of the join unchanged, and
     outputs the same columns.

```text
StreamMaterialize { columns: [k, x, rate], stream_key: [k], pk_columns: [k], pk_conflict: NoCheck }
└─StreamExchange { dist: HashShard(f.k) }
  └─StreamHashJoin { type: LeftOuter, predicate: $expr1 = _rw_projected_row_id, broadcast: right }
    ├─StreamExchange { dist: HashShard($expr1) }
    │ └─StreamProject { exprs: [f.k, f.x, 1:Int32, VnodeUser(256:Int32, f.k)::Int64 as $expr1] }
    │   └─StreamTableScan { table: f, ... }
    └─StreamExchange { dist: HashShard(_rw_projected_row_id) }
      └─StreamProject { exprs: [c.rate, 1:Int32, c.name, _rw_projected_row_id] }
        └─StreamProjectSet { select_list: [$0, $1, $2, GenerateSeries(0:Int64, 255:Int64)] }
          └─StreamProject { exprs: [c.rate, 1:Int32, c.name] }
            └─StreamTableScan { table: c, pk_scan_range: name = 'main', ... }
```

The rows of the large side are spread over the actors by the hash of their salt; each actor holds
the copies of the small side whose index its virtual nodes own. The join then outputs no
distribution key (the salt is not output): a materialized view above it is distributed by its own
stream key.

**Stream key.** The stream key of the join is the stream key of `L`, plus the stream key of `R`
without `projected_row_id`. The salt is not part of it (it is a function of the stream key of `L`),
nor is the join key: the upstream derivation, which adds the join key, would have added the
constant. When the stream key of `R` is empty or made of columns that hold one value in every row
(a table read by its primary key, an aggregation without group key), the stream key of `L` alone.

## Correctness

- **Same rows.** Each row `l` of `L` has one salt `v(l)` in `0..n`, and every copy `p` in `0..n` of
  `R` holds every row of `R`. The join on `v = projected_row_id` pairs `l` with the rows of exactly
  one copy, the copy `v(l)`, that is with every row of `R`, once: the pairs that the cross join
  tests are tested exactly once, with the same condition (the equalities removed were `TRUE` for
  every pair). An inner or semi join outputs the same pairs; an anti join or a left outer join
  decides on the absence of a match among all the rows of `R` (one copy), as the cross join does.
  `rw_vnode` is given its count explicitly, so `v` is in `0..n` whatever the number of virtual
  nodes of the fragments at run time; `generate_series(0, n - 1)` and `projected_row_id` (`0` for
  the first row a `ProjectSet` produces from an input row) cover the same range. The salt is a
  deterministic hash (the one of the distribution of tables), so a row and its later retraction
  get the same salt.
- **Only the side whose rows the join does not output alone is copied.** A copied row of `R` meets
  the rows of `L` in its actor only; if the join output the unmatched rows of `R` (right or full
  outer join with `R` on the right), each copy would output them once per actor.
- **Changes of one key stay ordered.** All the changes of a stream key of `L` get the same salt, so
  they reach the same actor in their order. All the changes of a row of `R` are copied in their
  order, and each copy goes to one actor. The output rows of one key of the join (a key of `L` and,
  unless fixed, a key of `R`) are therefore produced by one actor in the order of their inputs, as
  in any hash join. A shuffle from the large side to the salt (`HashShard(v)`) reads a distribution
  within its stream key, as before.
- **Key of the large side alone.** When the stream key of `R` is fixed, every change of `R`
  concerns the same key: the changes arrive in order and leave at most one row of `R` at every
  moment (not only at barriers). Each row of `L` then has at most one output row at every moment
  (inner join: zero or one match; left outer join: one row, matched or padded), and the changes of
  that output row are produced in order by the actor of the row of `L`. The stream key of `L` is a
  key of the output at every moment.
- **Cost bounds only.** The guard on the size of `R` never changes the results: a large `R` gives
  the same rows, with `n` copies of its state.

## Cost

- State of `R`: `n` copies (256 by default), against one; negligible for a side of at most 10
  rows. Each change of `R` becomes `n` changes. The estimate threshold
  (`streaming_broadcast_small_join_side_max_estimated_rows`) is opt-in because a streaming plan lives as long
  as the job while the table can grow: every actor then holds a copy of all its rows.
- Key: only a small side with a fixed stream key (one row at every moment) leaves the stream key;
  a side of up to 10 rows keeps its key in the stream key of the join, as without the rule.
- The large side is shuffled by the salt (it was shuffled by the constant before), and a
  materialized view above the join is shuffled by its stream key (one more exchange when it
  inherited the distribution of the join before).
- Gains: the join, its state of the large side, the view above it and every backfill of that view
  run on every actor instead of one; the hidden key columns disappear from the views when the
  small side has a fixed key.

## Cross joins in streaming jobs

Upstream refuses a streaming join without equality between its sides unless it is a dynamic
filter (a comparison with a one-row side) or a temporal join, so users write `ON 1 = 1` with a
constant on both sides. With `streaming_allow_cross_join`,
`LogicalJoin::logical_rewrite_for_stream` gives such a join exactly that form: a projection adds a
column `1` to each side, the join is on their equality, and its other conditions stay in the
join. The rules above then apply as to a hand-written join. A notice is sent to the client when
the job is created: the join is a cross join, its state keeps both inputs, and it runs in a
single actor unless one side is copied to every actor (the notice says which side, or that none
qualifies).

- **Uncorrelated `EXISTS` / `NOT EXISTS`.** A semi or anti join whose condition reads no column
  of the side it tests (`WHERE [NOT] EXISTS (SELECT 1 FROM t ...)`, any uncorrelated semi or anti
  join) does not depend on the rows of `t`, only on whether `t` has rows. `t` is replaced by a
  gate, `SELECT 1 FROM (SELECT count(*) AS c FROM t) WHERE c > 0`: one row when `t` has rows,
  none when it is empty, and the join is a semi or anti join on a constant key with that gate,
  its condition unchanged (it reads the other side only). The rows are the same: a row of the
  other side has a match in `t` exactly when its condition holds and `t` has rows, that is when
  it has a match in the gate. The gate keeps no row of `t` (the count is a value of a simple
  aggregation), and changes only when `t` becomes empty or non-empty: the count changes on
  every change of `t`, but the projection of the constant `1` over it turns each update into an
  update to the same row, which the projection drops (`noop_update_hint`, now set for any
  projection that reads no input column). The gate has at most one row and an empty stream
  key, so `streaming_broadcast_small_join_side` copies it to every actor and keys the join by
  the outer side alone. The join still keeps the outer rows in its state: when the gate
  appears or disappears, every outer row must be emitted or retracted. A join written
  `JOIN (SELECT DISTINCT 1 AS one FROM t) g ON 1 = 1` (whose `1 = 1` is folded to `TRUE`) is an
  inner join without equality: it gets the constant key, and its small side (a distinct
  constant, an empty unique key) is copied.
- **Any join without equality that reaches the stream conversion (fix in rc18).** A join whose
  condition is one comparison with a one-column side of at most one row, and which outputs only
  its other side, is left as it is because it looks like a dynamic filter. Whether it is one is
  only known once its inputs are rewritten for streaming: when the one-row side reads a table
  that another branch of a `UNION` also reads and `streaming_share_union_scans` shares that scan,
  the rewritten side keeps the key of the table (and the number of the branch) next to its value,
  and the join is not a dynamic filter any more; rc17 then refused it as a nested-loop join, while
  each branch alone planned. Since rc18, `LogicalJoin::logical_rewrite_for_stream` checks the join
  once its inputs are rewritten, and plans it on a constant key, as every other join without
  equality, when it is neither a dynamic filter nor a temporal join. Same rows (the equality
  `1 = 1` is `TRUE` for every pair).
- **Exact for every join type.** The equality `1 = 1` is `TRUE` for every pair of rows, so the
  hash join on it pairs the same rows as the join without it: inner, left, right and full outer,
  semi and anti joins alike (an anti or outer join sees all the rows of the other side, which all
  have the key `1`). Only the copy of a side is restricted to the side whose unmatched rows the
  join does not output.
- **Not affected:** joins with an equality, dynamic filters, temporal joins, joins whose condition
  has `now()` (refused as before).
- **Default false.** No plan that was accepted changes: the rewrite only applies where planning
  failed, so it could be on by default. It is off because upstream tests assert the refusal
  (`e2e_test/streaming/natural_and_cross_join.slt` expects `CREATE MATERIALIZED VIEW ... CROSS
  JOIN` to fail, and 14 planner test cases in 7 files expect the error `streaming nested-loop
  join`), and because an accidental cross join of two large relations would then create a job whose
  state and output grow with the product of their sizes, in one actor, with only a notice. Turning
  it on by default needs those upstream tests adjusted (a session variable in each).

## Constant correlations (rc18)

A semi or anti join whose equalities all compare a column of the outer side with a column of the
inner side that hold the **same non-`NULL` constant in every row of their sides** is planned
upstream as a hash join on that constant:

```sql
-- `1 AS one` on the outer side, the inner column fixed to the same constant below the join.
SELECT o.k FROM (SELECT k, x, 1 AS one FROM o) o
WHERE EXISTS (SELECT 1 FROM t WHERE t.v = 1 AND t.v = o.one);
-- also: WHERE o.one IN (SELECT v FROM t WHERE v = 1), and NOT EXISTS
```

```text
StreamHashJoin { type: LeftSemi, predicate: 1:Int32 = t.v }
├─StreamExchange { dist: HashShard(1:Int32) }        every outer row to one actor
└─StreamExchange { dist: HashShard(t.v) }
  └─StreamFilter { predicate: (t.v = 1:Int32) }      every row of t with v = 1 in the state
```

Since rc18 such a join is recognized as uncorrelated: the equalities on the constant are removed
(as for the cross joins above: `remove_constant_equalities`, column facts of both sides) and,
when the rest of the condition reads the outer side only, the inner side is replaced by the
existence gate of the uncorrelated `EXISTS` (`SELECT 1 FROM (SELECT count(*) AS c FROM t WHERE
t.v = 1) WHERE c > 0`), which is then copied to every actor and keys the join by the outer side
alone.

- **Streaming**, with `streaming_broadcast_small_join_side`, in
  `LogicalJoin::logical_rewrite_for_stream`, only when the gate is then copied (its limits allow a
  one-row side). Not with `streaming_allow_cross_join` alone: that variable only changes the plans
  that were refused, and this join was accepted.
- **Batch**, with `batch_broadcast_cross_join`, in `ConstantKeyJoinRule` (step 4): the gate is
  copied to every task of the outer side instead of gathering both sides into one task.
- **Exact.** A column fact "constant" is a non-`NULL` value held by the column in every row its
  side can produce: a constant projected, a column compared with a constant by a filter or a scan
  predicate below the join (`t.v = 1` drops the rows where `v` is `NULL`), a key fixed by its
  filter, and what flows from them through projections, joins, aggregations and set-returning
  functions. An equality between two columns that hold the same non-`NULL` constant is `TRUE` for
  every pair of rows of the two sides, so the condition of the join is equivalent to the rest of
  it, whatever the join type; a semi join keeps an outer row when that rest holds and the inner
  side has rows, an anti join when it does not hold or the inner side is empty: exactly what the
  gate tests (see the existence gate above). The facts come from the inputs of the join only: a
  filter above the join constrains its output, not the rows it reads, and is not used unless the
  predicate pushdown moved it below the join, where it is a fact of an input.
- **Kept as they are:** a column fixed to another constant (`t.v = 2` against `1`), a column that
  nothing fixes (it may be `NULL` or anything else), another equality, or a condition that reads
  the inner side (`t.w > o.x`); right and full joins whose fixed side is the preserved one.
  Inner and left outer joins with such equalities were already cross joins in rc17 (the column
  facts of both sides): their fixed side is copied when it is small.

**Column facts through `ProjectSet` (rc18).** A constant written next to a set-returning function
(`SELECT k, generate_series(1, x) AS e, 1 AS one FROM t`) is now a column fact (see
[column facts](column-facts-and-empty-relations.md)): the joins on that constant are cross joins,
and their small side is copied (streaming) or put on the left (batch). A grouped aggregation of a
constant (`max(1)`, or the `internal_last_seen_value(1)` that the planner writes for a column
determined by the group key) was already that constant; an aggregation of a constant **without**
group key is not (it is `NULL` on an empty input, where `1 = max(1)` matches nothing): such a join
keeps its equality.

**Batch: which side of an inner nested loop join is copied (rc18).** When both sides may be
copied, the rule now copies the side proven to have fewer rows (`row_count_upper_bound`, at most
`batch_broadcast_cross_join_max_proven_rows`) rather than a side that is only estimated small, and
compares the estimated memory only when neither or both are proven with the same bound. An
aggregation without group key (one row, in one task, often without an estimate or with a wide one,
such as a `string_agg` or `array_agg`) was kept on the right of a table estimated small: the
nested loop join, whose right side is in one task, then gathered the table into that task. Copied
on the left, the one row reaches every task of the table. Swapping the sides of an inner join is
an identity.

## What it does (batch)

`ConstantKeyJoinRule` (`batch_broadcast_cross_join`) removes the equalities on a constant and
copies the left side of inner and right outer, semi or anti nested loop joins to every task. It now
also swaps the sides of a left outer, left semi or left anti join without equality (after that
removal) whose right side may be copied (`JoinCommuteRule::inverse_join_type`): the right outer,
semi or anti nested loop join that results copies the small side to every task. Swapping the sides
of a join with its type mirrored and its output mapped back is an identity; the left side of a left
outer, semi or anti join is never copied (each copy of a row would be output once per task).

Which side may be copied (`may_broadcast_side`) changed for every join type of the rule: a side
that provably has at most `batch_broadcast_cross_join_max_proven_rows` rows (10, `row_count_upper_bound`), or whose memory, estimated by the
cost-based estimator (pessimistic rows times the width of a row, with the learned ratios of the
cardinality feedback when `batch_cardinality_feedback_learning` is on), is at most
`batch_broadcast_cross_join_max_bytes`. The previous test (at most 10 000 rows by the structure or
the statistics of a table, or estimated not larger than the other side) put no bound on the memory
of the copies. For an inner join, the side that may be copied goes on the left, the smaller one by
its estimated memory when both may.

**Uncorrelated `EXISTS` / `NOT EXISTS` in batch.** Upstream plans them as a nested loop semi or
anti join whose both sides are gathered into one task, the outer side buffered there. The rule
now tests the same one-row gate as in streaming (`count(*) > 0` over the subquery), which it then
copies to every task: the outer side stays distributed and the rows of the subquery are only
counted. A side of at most one row is not gated again.

**Default of `batch_broadcast_cross_join_max_bytes`: 8 MiB.** Every task of the other side holds a
copy, and a compute node runs about one task per core: with 32 tasks on a node, 8 MiB per copy is
256 MiB, the room that a node keeps beyond the reservations of admission
(`MIN_RESERVED_BYTES` of `batch_admission_by_estimate`), and a small part of the batch memory of a
node. A larger side is better joined by gathering, or by a hash join when there is an equality.

**Memory accounting.** The nested loop join buffers its left side in the memory context of its
task (`ExecutorMemory`), so each copy is counted in the memory of the query on its node when it
is built, and the join waits for memory like the other operators that can not spill. The
admission estimate (`batch_admission_by_estimate`) only covers exchange buffers and scans, not
the state of operators, and does not reserve the copies either: the threshold bounds them.

## Not done

- A side that is neither proven small (`..._max_proven_rows`) nor estimated small below the
  threshold (a gate view whose single row is a fact of the data, not of the plan) is not copied
  without `streaming_broadcast_small_join_side_max_estimated_rows`.
- The small side is copied `n` times, not once per actor: the copy per virtual node needs no
  executor change, while a copy per actor would need a broadcast dispatcher into a hash join.
- A join with a full outer type, or whose preserved side is the small one, keeps its plan.
- The copies keep the columns of the small side that only served the removed equality (the
  constant `1`): a few bytes per copy.
- A side whose row count is a constant of the plan only through a set-returning function (a
  `ProjectSet` of `unnest` of a constant array over constant rows) has no proven bound: it is not
  copied without the threshold of the estimates.
- An aggregation of a constant without group key is not a constant (`NULL` on an empty input):
  `1 = max(1)` stays an equality.

## Tests

- Planner: `streaming_broadcast_small_join_side.yaml` (cross joins of every type, refused without
  `streaming_allow_cross_join`, a dynamic filter kept, uncorrelated `EXISTS` and `NOT EXISTS`
  with their gate, with and without the broadcast, a join on `1 = 1` with a distinct constant; a side fixed by its primary key, an
  aggregation without group key, one constant row, `LIMIT 1`, semi and anti joins, mirrors, a large
  side without primary key, the key of a materialized view, the threshold, and the kept cases:
  right or full outer joins, another equality, different constants; 10 rows copied, 11 rows not
  without the threshold; the proven limit changed (a side of 5 constant rows kept with a limit of
  3, copied with 5, a one-row side kept with 0); the threshold with a provable bound and with
  statistics),
  `batch_broadcast_cross_join.yaml` (left joins swapped; a side small or large by its estimated
  memory, without estimate, with the estimates disabled, the proven limit changed; uncorrelated
  `EXISTS` and `NOT EXISTS` with their gate).
- Differential: `e2e_test/streaming/broadcast_small_join_side.slt` (every query with and without
  the variables, compared with the batch query after the backfill and after rounds of changes of
  both sides: the small side updated, overwritten, emptied, back under another key, the gate
  opened and closed, views read by other views; cross joins of every type compared with the same
  joins written `ON 1 = 1` by hand; uncorrelated `EXISTS` and `NOT EXISTS` while the table of the
  subquery goes from no row to one, to many, and back to none, the outer side changing
  meanwhile); since rc18, semi and anti joins whose correlation is fixed to the same constant
  on both sides while the rows of the inner table that pass its filter go from none to one, to
  many, and back to none (`c1_*`), the kept cases (another correlated condition, another constant,
  a column that nothing fixes), joins on a constant next to a set-returning function, a grouped
  aggregation of a constant, and an aggregation of a constant without group key; the same in
  `e2e_test/batch/broadcast_cross_join.slt`, with a scalar subquery of an aggregation without
  group key).
- Planner (rc18): `streaming_cross_join_shared_scans.yaml` (joins without equality in the
  branches of unions whose scans are shared, a comparison with a one-row side whose table another
  branch reads, with and without the small sides copied, under the defaults and under many plan
  reductions); the differential test compares the same unions created with the shared scans,
  with the shared scans and the small sides copied, and written on a constant key by hand
  (`sh_*`).
- Planner (rc18): the constant correlations in both files (exists, in, not exists, a condition
  on the outer side, the outer constant fixed by a filter, the inner column fixed only through
  the outer filter, next to a set-returning function, and the kept cases: another correlated
  condition, another equality, another constant, a nullable column, without the variable, with
  `streaming_allow_cross_join` alone, a large left side, right and full joins), the facts through
  a `ProjectSet`, a grouped and a simple aggregation of a constant, and the copied side of an inner
  join between an aggregation without group key and a table estimated small.
