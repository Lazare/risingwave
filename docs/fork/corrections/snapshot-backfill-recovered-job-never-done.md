# Snapshot backfill job never created after a recovery once caught up with its upstream

- **Kind**: upstream bug (streaming executor `SnapshotBackfillExecutor`, code of upstream #26776
  "delay snapshot backfill runtime edges"), hang: the job being created stays at 0% and is never
  created. Seen in an upgrade in place from the previous fork build (killed during the log store
  phase, the job did not finish in 25 minutes), then found by reading.
- **Affected versions**: not upstream `v3.1.2` (its executor reports the log store as consumed on
  this path); upstream `main` since #26776, by reading. In the fork, only the backport of #26776
  (commit `de61ff85ef`), which never shipped without this fix: both are in the fork builds from
  rc11 of integration `v3.1.2`.

## Symptom

When the database recovers (restart, kill of a node, upgrade in place) while a job created with
snapshot backfill has caught up with its upstream, i.e. its committed epoch equals the one of the
database, the job is never created:

```toml
[streaming]
snapshot_backfill_finish_max_lagged_barriers = 0   # only to make the timing deterministic
```

```sql
alter system set barrier_interval_ms = 1000;
alter system set checkpoint_frequency = 20;
create table t1 (id int primary key, k int, v int);
insert into t1 select g, g % 100, g % 7 from generate_series(1, 20000) g;
set streaming_parallelism = 2;
set streaming_use_snapshot_backfill = true;
set background_ddl = true;
set backfill_rate_limit = 250;
create materialized view mv1 as select k, count(*) c, sum(v) s from t1 group by k;
-- no write to t1; once rw_ddl_progress shows `LogStore` for mv1 and every table of
-- rw_hummock_snapshot has the same committed_epoch, kill -9 the node and restart it
```

The meta node logs `recovered creating snapshot backfill job <id> catch up with upstream already`,
then mv1 stays in `rw_ddl_progress` and is never created; expected: mv1 is created right after the
recovery and equals the same query in batch. The job is in this state when it has caught up during
the log store phase (with the default settings, for about one barrier before it is handed off), or
when the node is killed between the commit that finishes the job and the update of the catalog.

## Cause

On this path the meta node recovers the job in the graph of the database, already connected to
its upstream, as a creating job whose backfill actors must report that they are done. The
snapshot backfill executor then starts with its upstream connected and skips the backfill. Before
#26776 it reported its log store as consumed on the first barrier of this path, which completed
the job; #26776 removed that report together with the log store progress and left no report on
this path.

## Fix

The executor reports the backfill as done on its first barrier when it starts with its upstream
connected (a report for a job that is already created is ignored). Commit `c5a3f514ba` "fix(stream):
report a recovered snapshot backfill as done when it starts with its upstream" on branch
`fork/fix-snapshot-backfill`.

## Tests

Script `scripts/snapshot_backfill/recovered_caught_up_job.sh` on branch
`fork/fix-snapshot-backfill` (commit `2718a0825a`), the reproduction above: the rate limit makes
the snapshot span a periodic checkpoint, and a hand-off limit of 0 keeps the job from forcing its
hand-off (a collected barrier counts itself), so the job stays caught up in the log store phase
until the next periodic checkpoint. The script kills the node as soon as that state is seen,
restarts it, then checks that the recovery took this path (log line), that the job is created
within 180 seconds and that mv1 equals the batch query. GitHub Actions run 46424711681 (debug
builds of run 46419773894): with the fix, twice, the path is taken, mv1 is created 2 seconds after
the restart and equals the batch query; without it (`de61ff85ef`), the path is taken and mv1 is
still not created after 180 seconds.

## Upstream status

By reading, not tested on `main`: upstream `main` (checked at #27828, 2026-11-09) has the same
code, with no report on the path where the executor starts with its upstream connected, so the
same hang is expected there. No upstream issue known.
