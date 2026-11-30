# Upstream rows of finished vnodes dropped after a reschedule during a backfill

- **Kind**: upstream bug (streaming, arrangement backfill and locality backfill; data loss in the
  job being created). Found by the review of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc10 included. Fixed on upstream `main` on 2026-10-09, not backported to the 3.1
  release line.

## Symptom

A materialized view (or sink, or index) is being created with the arrangement backfill
(`streaming_use_snapshot_backfill = false`, or a job that cannot use the snapshot backfill) or
with a locality backfill (`enable_locality_backfill`). While some backfill actors have finished
and others have not, the parallelism of the backfill changes (`ALTER ... SET
BACKFILL_PARALLELISM`, an adaptive change, or a recovery with another parallelism). Rows
written to the upstream table after that, in the vnodes that had finished, never reach the job:
they are missing from the materialized view for good.

```sql
set streaming_parallelism = 2;
set background_ddl = true;
set backfill_rate_limit = 1;
set streaming_use_snapshot_backfill = false;
create table t (id int primary key, v int);
-- 20 rows on one vnode: the backfill actor without that vnode finishes at once
insert into t select k, 1 from generate_series(1, 50000) k
  where rw_vnode(256, k) = 200 order by 1 limit 20;
create materialized view m as select id, v from t;
-- once one actor has finished and the other has not:
alter materialized view m set backfill_parallelism to 8;
insert into t select k, 1 from generate_series(100001, 101024) k;
-- after the end of the backfill
select count(*) from (select id from t except select id from m) d;
-- wrong: more than 0      correct: 0
```

## Cause

After the reschedule, an actor may own vnodes whose backfill is finished and vnodes that have
not started, with none in progress. `BackfillState::has_progress`
(`src/stream/src/executor/backfill/utils.rs`) and `LocalityBackfillState::has_progress`
(`src/stream/src/executor/locality_provider.rs`) only looked for a vnode *in progress*, so
such an actor was taken for one that has read nothing yet, and the upstream chunks buffered
during the epoch were dropped instead of being forwarded for the finished vnodes (the snapshot
of a finished vnode is never read again).

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27384, commit `570299527f`):
`has_progress` is true as soon as one vnode has left the "not started" state. Branch
`fork/upstream-backports`, cherry-pick `350ad07df3`. The only conflict is a comment that the
`v3.1.2` backport of risingwavelabs/risingwave#27532 had already removed. The upstream buffer of
the fork (`fork/fix-locality-provider-buffer`) calls the same `has_progress` and needs no change.

A job that lost rows this way before the fix stays incomplete: recreate the materialized views,
sinks and indexes whose backfill was rescheduled or recovered while it was running.

## Tests

- `e2e_test/backfill/reschedule/arrangement_backfill.slt` (upstream).
- `e2e_test/backfill/reschedule/locality_provider.slt` (upstream) comes with the commit but
  cannot reach its scenario on `v3.1.2`: it slows the locality provider down with
  `backfill_rate_limit`, which only applies to it since risingwavelabs/risingwave#27020 (not
  backported). It stops while waiting for "one provider actor finished, another one not", before
  any check of the data. The locality provider half of the fix is the same one-line predicate
  and has no test of its own here.
- GitHub runs of 2026-11-30: 46397956593 (`fork/upstream-backports` alone on `v3.1.2`) and
  46419125659 (merged into the plan reduction pre-assembly): `arrangement_backfill.slt` passed on a
  single node in both.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27384> (merged
2026-10-09), not in `v3.1.2`.
