# State reads of the new groups of a hash aggregation

| | |
|---|---|
| Kind | engine (streaming hash aggregation) |
| Branch | `work/agg-skip-empty-minput-loads` (merged into the plan-reduction line) |
| Status | prototype in rc15 |
| Configuration | none (always on under strict consistency, for aggregations that emit on update) |

## Summary

A streaming hash aggregation no longer reads its state tables for a group that it creates: a group
without a row in the intermediate state table has no row in the other state tables of the
aggregation either. An aggregation whose groups are almost all new (a group key computed per row,
a backfill) spent most of its time on these reads.

## Motivation

An aggregation keeps, besides its intermediate state table (one row per group), a materialized
input table per call that needs the input rows (`min` or `max` on an input that may retract rows,
`string_agg`, `array_agg`, `first_value`, percentiles...) and a deduplication table per distinct
column. Upstream, a new group opened one iterator per materialized input state when its output was
first built, and read every distinct value of its first chunk from the deduplication tables, to
find rows that cannot be there. With eight `max` calls over a join, that is about 4.5 storage
reads per input row during a backfill whose groups are new, at about 0.2 ms each on a cold cache.

## What it does

The aggregation deletes the intermediate row of a group exactly when its row count goes back to 0,
when every row of the group has been deleted from the other tables; all these tables are flushed,
committed, cleaned by watermark and distributed together. So when the intermediate row of a group
is missing:

- the caches of its materialized input states start synced with an empty table (top-N caches with
  a known row count of 0, so that they stay synced when every row is deleted again);
- the distinct values of its first chunk are not read from the deduplication tables.

Only for an aggregation that emits on update (emit on window close removes the intermediate row
of a group when its window closes, and never builds the output of these groups) and under strict
consistency (an inconsistent input can leave rows behind a row count of 0). The simple
aggregation (no group key) is unchanged. The top-N cache also forgets its row count instead of
underflowing on the delete of a row that the table does not hold.

## Measurements

Synthetic benchmark on GitHub runners (run 46933020946, `ci/scripts/agg_new_groups_bench.sh` on
the scratch branch `proto/agg-skip-minput-ci`): a single node with parallelism 2, a view
`group by md5((t1.id / 2)::varchar)` with eight `max` calls over a join of 1.5 M rows with 100 k
rows (groups of two rows, almost all new), created with snapshot backfill; 3 runs per cell:

| | upstream code | with the change |
|---|---|---|
| reads of the aggregation state tables per input row | 4.50 | 0.50 |
| `CREATE MATERIALIZED VIEW`, local file system | 138 to 146 s | 47 to 51 s |
| `CREATE MATERIALIZED VIEW`, MinIO with 2 ms added per request | 110 to 112 s | 39 to 42 s |

The remaining 0.5 read per row is the point get of the intermediate state of each group. Peak
resident memory was about 4 % higher (rows are processed faster). Every view equalled its batch
query.

## Correctness / safety argument

The skipped reads can only return rows of a group whose intermediate row exists, under the
invariant above; nothing persisted changes (plans, state tables, recovery), and existing jobs get
the change on upgrade. Outside the two conditions (emit on update, strict consistency) the reads
are kept.

## Tests

- Unit tests of the hash aggregation (`hash_agg/new_group_tests.rs`): `max` and `min` (top-N
  caches, also with a capacity of two rows), `array_agg` and `count(distinct)` over a retractable
  input, checked against a model of the input at every barrier, with the new groups read from
  storage or not, flushed at the barrier or after every chunk with every cache entry evicted:
  new groups, groups whose rows all go and come back in the same epoch or a later one, updates
  that move rows between groups, restarts on the state tables; and the row count of the top-N
  cache. 469 stream unit tests passed (run 46933020946), clippy run 46944964394.
- End to end `e2e_test/streaming/aggregate/new_groups_materialized_input.slt`: views with `min`,
  `max`, `string_agg`, `array_agg` and a distinct count over a join compared with their batch
  queries while groups go and come back.

## Limits and risks

- Relies on the invariant that the intermediate row and the other state tables of a group are
  written together; an inconsistent input (non-strict consistency) disables the change.
- Groups that already exist read their states as before.

## Upstream relation

Not in upstream RisingWave v3.1.2, and no equivalent found on upstream `main` when checked
(2026-12-02; the related upstream pull requests #24989 and #22631 were closed and reverted
respectively).
