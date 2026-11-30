# Streaming `sum` returned 0 instead of NULL once its non-NULL inputs were retracted

- **Kind**: upstream bug (streaming aggregation, `sum`, `bit_and`, `bit_or`, `bit_xor`,
  `bool_and`, `bool_or`). Found on 2026-11-29 by the differential test of
  `streaming_fold_key_self_join` (`e2e_test/streaming/fold_key_self_join.slt`, branch
  `proto/plan-reduction-key-self-join`): the plan without the fork rule disagreed with the batch
  query on the `sum` columns after retractions, so the comparison of those columns with that plan
  had been skipped.
- **Affected versions**: upstream `v3.1.2` (and every release before it: the state of `sum` has
  always been the running total) and every fork build up to the fix. Fixed on upstream `main` on
  2026-10-16, not backported to the 3.1 release line.

## Symptom

A group keeps rows whose input is NULL (or does not pass the `FILTER`) after all its non-NULL
inputs are deleted or updated to NULL. The materialized view returns the value the state went
back to; the batch query, a materialized view created afterwards and PostgreSQL return NULL.
Every input type of `sum` is affected (`smallint`, `int`, `bigint`, `numeric`, `real`,
`double precision`, `interval`), with or without `GROUP BY`, with one or two phases.

```sql
create table t (k int, v int);
insert into t values (1, 5), (1, null);
create materialized view m as select k, sum(v) from t group by k;
delete from t where v = 5;
select * from m;                          -- wrong: 1 0       correct: 1 NULL
select k, sum(v) from t group by k;       -- batch: 1 NULL

-- NULL inputs produced by a left join whose matching rows are deleted
create table p (id int primary key, g int, ref int);
create table r (id int primary key, v int);
insert into p values (1, 1, 10), (2, 1, 11);
insert into r values (10, 4), (11, 6);
create materialized view j as
  select p.g, sum(r.v) from p left join r on r.id = p.ref group by p.g;
delete from r;
select * from j;                          -- wrong: 1 0       correct: 1 NULL
```

The same happens in an aggregation per row over the elements of an array left joined with
another table (`... from a cross join unnest(a.arr) e(x) left join items i on i.id = e.x group by
a.id`) when the joined items are deleted: the shape where it was found. `bit_and`, `bit_or`,
`bit_xor`, `bool_and` and `bool_or` returned `-1`, `0`, `0`, `true` and `false`.

## Cause

`sum` (`src/expr/impl/src/aggregate/general.rs`) keeps only the running total: the macro of
`src/expr/macro/src/gen.rs` starts the state at NULL and sets it on the first non-NULL input, but
a retraction that brings it back to `0` leaves `Some(0)`, so "no input left" cannot be told apart
from "inputs that cancel out". `AggGroup` (`src/stream/src/executor/aggregate/agg_group.rs`)
resets the states only when the row count of the group drops to 0, and that count includes the
rows whose input is NULL or filtered out (upstream issue 7412, reported in January 2023 for
`FILTER` and left as a `FIXME` in `AggGroup` until the upstream fix). Batch aggregation never retracts, so it is not affected.

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27429, commit `d73b992074`), applied
without conflict on `v3.1.2`: when the input of a streaming aggregation is not append-only,
`LogicalAgg::to_stream` pairs each `sum`, `bit_*` and `bool_*` call with a `count` of the same
argument and `FILTER` (an identical existing `count` is reused, for example the one of the `avg`
rewrite) and projects `CASE WHEN count = 0 THEN NULL ELSE agg END`
(`guard_empty_input_with_count` in `src/frontend/src/optimizer/plan_node/logical_agg.rs`).
Append-only inputs and batch queries are unchanged.

Existing streaming jobs keep their plan and their state: they keep returning 0 in that case
until they are recreated; no state encoding changes, so an upgrade in place is safe (checked, see
below). Each affected call costs at most one extra `count` column in the state of the
aggregation.

The rule 9b of the plan reduction (`streaming_unnest_lateral_functions`) worked around the bug by
rewriting `sum(x)` into `CASE WHEN count(x) > 0 THEN sum(x) END`; with the fix its `count` is
reused by the guard (no extra state), and the workaround is redundant but harmless.

Branch `fork/fix-streaming-sum-null` (from `v3.1.2`): commit `80efc454ac` (the backport, with
the upstream planner test outputs and `e2e_test/streaming/aggregate/null_after_retraction.slt`)
and commit `9baecd4c09` (fork test).

## Tests

- `e2e_test/streaming/aggregate/null_after_retraction.slt` (upstream): grouped and simple
  aggregations, `FILTER`, `DISTINCT`, `avg`, the `bit_*` and `bool_*` functions, values coming
  back.
- `e2e_test/streaming/aggregate/sum_null_after_retraction_types.slt` (fork): every input type of
  `sum`, an update to NULL, a left join whose matching rows are deleted, an aggregation per row
  over array elements joined back on the key, each checked against the batch query.
- Planner test outputs of the streaming plans with `sum` (upstream outputs of the backport).
- GitHub runs of a temporary workflow on a scratch branch (2026-11-29):
  - 46299667421: reproduction on the `v3.1.2` binary (`0` in the materialized views, NULL in
    batch, for `smallint`, `int`, `bigint`, `numeric`, `real`, `double precision`, the left join
    and the array shape), the same reproduction with the fix (NULL everywhere, plan
    `StreamHashAgg { aggs: [sum(t.i4), count(t.i4), count] }` under
    `Case((count(t.i4) = 0), null, sum(t.i4))`); upgrade in place from `v3.1.2` on the same data
    (the existing view keeps its plan, still returns `0` for the group created before, and keeps
    being maintained; a view created after the upgrade returns NULL); both SLT files above,
    `e2e_test/streaming/aggregate/*.slt`, `grouping_sets`, `nexmark_snapshot`, `tpch_snapshot`;
    the whole `e2e_test/streaming/**/*.slt` passed except two files that need test tools the
    runner lacked (`zx`, the JavaScript UDF runtime).
  - 46304615358: those two files and `e2e_test/batch/describe_fragments.slt` (whose expected
    plans the backport changes; it needs `psycopg2`), with the tools installed: passed.
  - 46296368533: planner tests (`risingwave_planner_test`, with the upstream outputs of the
    backport) and the aggregation unit tests of `risingwave_frontend`.

## Upstream status

Fixed on `main` by risingwavelabs/risingwave#27429 (issues risingwavelabs/risingwave#27329 and
risingwavelabs/risingwave#7412), merged on 2026-10-16, after the 3.1 release branch; `v3.1.2`
(2026-11-23) does not contain it. The same problem in window functions (`sum` over a frame whose
non-NULL values all leave it) is upstream issue risingwavelabs/risingwave#27595, open with pull
request risingwavelabs/risingwave#27605 (2026-11-29); it is not covered by this backport.
