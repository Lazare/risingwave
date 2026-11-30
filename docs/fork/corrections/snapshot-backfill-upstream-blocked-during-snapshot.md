# Upstream blocked by a busy snapshot backfill during its snapshot

- **Kind**: upstream bug (streaming executor `SnapshotBackfillExecutor`), stall: the barriers of
  the whole database stop being collected while a job created with snapshot backfill is busy.
  Found while analysing a 35-minute stall of a database during concurrent `CREATE MATERIALIZED
  VIEW` statements (2026-11-29); a likely contributor to that stall, not proven on the affected
  server.
- **Affected versions**: upstream `v3.1.2`; fixed on upstream `main` by #26776 and in the fork
  builds of integration `v3.1.2` that carry its backport (2026-11-30, planned for rc11).

## Symptom

A job created with snapshot backfill is meant to leave its upstream free while it reads the
snapshot: it buffers the barriers of the upstream without limit and discards its data, which it
reads from the change log afterwards. Instead, whenever the actor of the scan was busy (an
aggregation or a join after the scan in the same actor) or its output was back-pressured, the
upstream actor stayed blocked on its dispatcher, and with it every barrier of the database:

```sql
create table t1 (id int primary key, v int);
insert into t1 select g, 0 from generate_series(1, 20000) g;
create materialized view probe as select count(*), sum(v) from t1;
-- in another session, while updates and FLUSH run in a loop on t1:
create materialized view mv1 as
  select id, count(*) from (select id, generate_series(1, 30000) as g from t1) s group by id;
```

`FLUSH` on `t1` took 40 to 57 seconds during the 110 seconds of the snapshot of `mv1` instead of
0.1 second, and the actor of `t1` that dispatches to `mv1` waited in `dispatch_barrier_batch` for
the whole time (await tree). With several heavy jobs created at once on shared upstreams, each
busy job can hold the barriers of the database in the same way, which makes this a likely
contributor to long stalls of a database during such creations.

## Cause

The executor polled the upstream only inside `UpstreamBuffer::run_future`, i.e. while it was
itself waiting for the snapshot. Each chunk and barrier is yielded outside of it, and the actor
then runs the following operators and its dispatcher in the same task: the executor is not polled
again before the downstream asks for the next message.

## Fix

The fork first fixed this with a drain of the upstream in a separate task (commits `c4d6ad3ee0`
for the snapshot phase and `bae63e9158` for the log store phase, never part of a release
candidate). Both are superseded by the backport of upstream #26776 on branch
`fork/fix-snapshot-backfill` (commit `de61ff85ef`, with the follow-ups `c5a3f514ba` and the
backport of upstream #27828, `4c2c4d1243`), which removes the cause instead: a job created with
snapshot backfill has no edge from the actors of its upstream while it reads the snapshot and
replays the change log. Its scans only receive the barriers that the meta node injects into the
partial graph of the job, and read the change log from storage. The meta node installs the edges
with an `Update` mutation on a checkpoint barrier once the job has replayed the change log
(state `ConsumingUpstream`), and merges the job into the graph of the database at the next
checkpoint barrier. `UpstreamBuffer` and the drain no longer exist.

What remains by design: the upstream is no longer slowed down for the job, so a job that
processes the changes of its upstream more slowly than they arrive never catches up and is not
created until the write rate drops; and when the edges are installed the job may still be up to
`snapshot_backfill_finish_max_lagged_barriers` barriers behind, which the upstream waits for
once.

The default of `snapshot_backfill_finish_max_lagged_barriers` stays at 100, as upstream. Since
#26776 the database graph waits at the hand-off barrier until the job has replayed the barriers
it still lags behind, so this limit bounds that stall rather than only the moment of the merge.
Measured on GitHub Actions (debug build, 1 s barriers, `checkpoint_frequency` 10, a job slower
than its upstream): the longest `FLUSH` during the hand-off was 15.9 seconds with 100, 7.8
seconds with 20 and 0.7 second with 5, and a heavier job delayed its upstream by 16 minutes with
100.

A default of 5 was tried (commit `121d72b51d`) and reverted (commit `2d959cf81c`) before any
build was delivered. The limit is also the valve that merges early a job that cannot catch up on
its own graph: with 5, a job with more than 5 barriers pending at the end of its snapshot is left
on its own graph, and when that graph processes barriers more slowly than they are injected it
never finishes. Seen in the validation (run 46496746432): a materialized view of 30 chained full
outer joins over an empty table, normally created in 16 seconds, stayed in the log store phase
for 40 minutes with a growing lag (debug build, every barrier a checkpoint). A deployment that
prefers a short hand-off stall can lower the limit in `[streaming]`, knowing this risk; the
warning of `fork/barrier-stall-warning` names the creating job when its barriers lag. The limit
is unrelated to the check of #27828, which applies to `in_flight_barrier_nums` times
`snapshot_backfill_barrier_amplification_factor` (at least 2).

## Tests

Unit tests of upstream for the executor (`test_snapshot_backfill_without_upstream_on_hummock`,
`test_snapshot_backfill_restarted_with_upstream_on_hummock`) and for the meta node
(`test_drop_admission_during_upstream_handoff`, `test_new_edge_between_existing_actors`); the unit
tests of the drain were removed with it. Synthetic end-to-end measure on GitHub Actions, run
46393175627 (debug build, `t1` of 200,000 rows updated at 2,000 rows per second, `mv1` with an
aggregation over 200 rows generated per row of `t1`, `checkpoint_frequency` 10): with the drain,
`FLUSH` took up to 114 seconds and an update statement 50 seconds on average during the 349
seconds of the creation; with the backport, `FLUSH` took at most 5.8 seconds and an update 0.3
second on average, and `mv1` was still replaying the change log after 900 seconds. The same run
covers a kill of the node during the snapshot and the log store phases, an upgrade in place from
the build with the drain, and selective barriers: `mv1` equals the batch query in each case.

## Upstream status

Fixed on upstream `main` (not in `v3.1.2`) by
<https://github.com/risingwavelabs/risingwave/pull/26776> ("refactor(stream): delay snapshot
backfill runtime edges", 2026-10-12), which the fork now carries as a backport (see Fix).
