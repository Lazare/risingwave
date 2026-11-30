# Extra NULL-extended rows of batch outer joins

- **Kind**: wrong result. Two causes in upstream code (batch hash join), fixed upstream by one
  pull request found in the review of upstream `main` of 2026-11-30; the second cause is latent
  upstream and exposed by the fork (top-n per group without order of the plan reduction line).
  The same class in the batch nested loop join and hop window (upstream code, exposed by the
  fork the same way) was found by auditing the batch executors for it.
- **Affected versions**: cause 1: upstream `v3.1.2` and every fork build. Cause 2 and the nested
  loop join: not reachable on upstream `v3.1.2` nor on `integration/v3.1.2`, where no batch
  executor outputs hidden rows; reachable in the plan reduction line since the unordered top-n
  per group (`0e7340db9e`), up to rc11. Hop window: not reachable (see below).

## Symptom

**1. Full outer join with a non-equi condition** (upstream and fork). A row of the left side that
matches is output once more with NULLs for the right side:

```sql
create table t1 (k int, v int);
create table t2 (k int, v int);
insert into t1 select 1, g * 23 % 1500 from generate_series(0, 63) g;
insert into t2 select 1, g from generate_series(1, 1500) g;
select count(*), count(t1.k), count(t2.k)
from t1 full join t2 on t1.k = t2.k and t1.v < t2.v and t2.v < t1.v + 2;
-- wrong: 1539 103 1500 (about 40 extra rows, the count depends on the chunks)
-- correct: 1500 64 1500
```

It needs a row of the left side with several rows of the right side for its key, of which one
satisfies the condition, and the output chunk (1024 rows) to end between that row and the last
candidate of the key.

**2. Hidden rows of the build side** (fork, plan reduction line). A `DISTINCT ON` without
`ORDER BY` (or any top-n per group without order, offset and ties) hides the rows that it drops
in the chunks that it forwards. A hash join output the hidden rows of its build side as unmatched
rows. This concerns the joins that output unmatched build rows: `FULL OUTER JOIN`, and right
outer and right anti joins, which the planner only keeps with `batch_cost_based_join_ordering`
(a `RIGHT JOIN` is otherwise executed as a left join with its sides swapped):

```sql
create table t1 (k int, v int);
create table t2 (k int, v int);
-- 1000 keys, of which 100 have two rows
insert into t1 select g % 1000, g from generate_series(0, 1099) g;
insert into t2 select g % 1000, g from generate_series(0, 1099) g;
select count(*), count(a.k), count(b.k), sum(a.k), sum(b.k)
from (select distinct on (k) k, v from t1) a
full join (select distinct on (k) k, v from t2) b on a.k = b.k;
-- wrong: 1100 1000 1100 499500 504450      correct: 1000 1000 1000 499500 499500
```

**3. Same class, nested loop join** (fork, plan reduction line, when the top-n per group feeds
the join without an exchange in between: local execution mode, `SET QUERY_MODE TO local`). The
hidden rows of the right side were output:

```sql
create table t3 (k int, ts timestamp);
create table t4 (k int, ts timestamp);
-- 200 keys, of which 20 have two rows
insert into t3 select g % 200, '2024-01-01 00:00:00'::timestamp + g * interval '1 minute'
from generate_series(0, 219) g;
insert into t4 select g % 200, '2024-01-01 00:00:00'::timestamp + g * interval '1 minute'
from generate_series(0, 219) g;
set query_mode to local;
select count(*) from (select distinct on (k) k, ts from t3) a
cross join (select distinct on (k) k, ts from t4) b;
-- wrong: 44000      correct: 40000
```

A right or full outer nested loop join over the same inputs (`... a full join ... b on a.k <
b.k - 1000`) panicked in a debug build (`zip_eq() reached end of one iterator before the other`,
which stops the node); a release build pairs the unmatched rows of the right side with the wrong
rows instead (not measured: the checks ran on debug builds).

The hop window asserted that its input is compacted. The planner always puts a filter
(`IS NOT NULL` on the time column), which compacts, between a hop window and its input: no query
reaches the assertion.

## Cause

1. `HashJoinExecutor::do_full_outer_join_with_non_equi_condition` evaluates the condition one
   output chunk at a time, and `found_matched` carries from one chunk to the next whether the
   current left row has matched. It was reset when the next left row started, before the last
   candidates of the previous left row, still in the chunk being built, were evaluated: that row,
   matched in the previous chunk and not in this one, was taken for unmatched.
2. The hash table of the join only holds the visible rows of the build chunks, but the rows left
   unmatched at the end are found by walking every physical row of the chunks
   (`ChunkedData::all_row_ids`): a hidden row is never matched, hence output. Upstream executors
   only output compacted chunks, so this could not happen there; the unordered top-n per group
   of the fork forwards its input chunk with the dropped rows hidden when it keeps at least half
   of the rows (it copies the kept rows otherwise).
3. `NestedLoopJoinExecutor` replaces the visibility of the concatenated chunk by the result of the
   condition, which is also evaluated for the hidden rows by constants, column references and
   vectorized comparisons; it tracks the matched right rows by physical row and pairs them with
   the visible rows; and a right anti join outputs every row that is not matched, hidden or not.
   Its bitmaps of the matched left rows had one bit per physical row for one visible row.

## Fix

Branch `fork/fix-batch-outer-join-null-rows`, on the upstream tag:

- `606752b1b1`: upstream `f47dc7ac3f4f7213acf1db6103401eac58acf1da`, taken as is. `found_matched`
  is reset once the last chunk of a left row is evaluated, as the left outer join does; the build
  chunks are compacted when they are read (`compact_vis`).
- `ecdf24aaea`: the nested loop join compacts the chunks of its right side when it reads them and
  has one bit per visible row of its left side (the chunks that it keeps are not copied); the hop
  window compacts its input instead of asserting.

Memory: `compact_vis` returns the chunk itself when all its rows are visible, without a copy, and
the chunk keeps its shared memory count: nothing changes for the chunks of scans, exchanges
(already compacted by the exchange source) and every other executor. Only a chunk with hidden
rows is copied, once, visible rows only (at least half of the chunk for the top-n per group); the
copy is counted for its exact size in the context of the join and the hidden rows are freed
instead of being kept until the end of the join. The fork's compaction of sole-held build chunks
under memory pressure (`compact_sole_held_slices`) no longer finds anything to compact.

## Tests

- Unit (`hash_join.rs`): the upstream test of hidden build rows; every join type, with and
  without a non-equi condition, null-safe keys and spill, over inputs with hidden rows on both
  sides against the same inputs compacted; the full outer join of cause 1 for chunk sizes 1 to 5.
  `nested_loop_join.rs`: every join type, with an equality and with a constant condition, over
  inputs with hidden rows against the same inputs compacted. `hop_window.rs`: hidden input rows.
- End to end: `e2e_test/batch/join/full_join_with_non_equi_cond.slt` (upstream) and
  `e2e_test/batch/join/join_over_hidden_rows.slt` (hash joins, nested loop joins and a hop window
  over views that are a `DISTINCT ON` without `ORDER BY`, in distributed and local mode).
- Actions run 46403008609 (temporary workflow, debug builds), with and without the fixes, on the
  upstream tag and merged into the pre-assembly of rc11 (`fb2194456d`). Without the fixes: six
  unit tests fail on both; `full_join_with_non_equi_cond.slt` fails on both (1539 103 1500);
  `join_over_hidden_rows.slt` passes on the tag and fails on the pre-assembly (full outer hash
  join: 1100 1000 1100; cross join in local mode: 44000; outer nested loop joins in local mode:
  panic). With the fixes: everything passes on both, with `cargo fmt` and clippy.

## Upstream status

Causes 1 and 2 fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27664>
(merged 2026-10-27), not in `v3.1.2`. The nested loop join and the hop window are unchanged on
`main` (2026-11-30), where no executor outputs hidden rows.
