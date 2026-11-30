# Upstream blocked beyond the lag limit by a busy snapshot backfill replaying its change log

- **Kind**: upstream bug (streaming executor `SnapshotBackfillExecutor`), stall: the barriers of
  the database wait for a job being created while it replays a large range of the change log of
  its upstream, longer than the throttle of the replay requires. Found while analysing a
  35-minute stall of a database during concurrent `CREATE MATERIALIZED VIEW` statements
  (2026-11-29); a likely contributor to that stall, not proven on the affected server.
- **Affected versions**: upstream `v3.1.2`; fixed on upstream `main` by #26776 and in the fork
  builds of integration `v3.1.2` that carry its backport (2026-11-30, planned for rc11).

## Symptom

After its snapshot, a job created with snapshot backfill replays the change log of its upstream
(the "log store" phase). This phase back-pressures the upstream on purpose so that the job catches
up: the upstream may go on until its next checkpoint barrier once it has started a checkpoint
interval, or while its lag is below `max_pending_epoch_lag`, a limit that only decreases as the
job consumes epochs. Beyond that, the upstream actor blocks on its dispatcher until the job
consumes the next epoch.

The upstream was in fact only polled while the executor was waiting for the change log from
storage. While the operators after the scan in the same actor processed a replayed chunk, or while
the output of the actor was back-pressured, the upstream was not polled at all, even when the
throttle allowed it to go on: the actor of the upstream then held the barriers of the whole
database for as long as the job processed its range of the change log (a whole checkpoint
interval, `checkpoint_frequency` barriers), instead of only once the throttle required it.

The fix removes only the blocking beyond the throttle, which the unit test below shows. In a
synthetic measure (debug build, GitHub Actions run 46312155863: `t1` of 100,000 rows updated at
4,000 rows per second, `mv1` with an aggregation over 20 rows generated per row of `t1`,
`checkpoint_frequency` 10, a `FLUSH` every 10 seconds), the `FLUSH` latency still rose to about
30 seconds during the log store phase, the same with and without the fix (32.5 and 32.3 seconds at
most): there, the upstream was held by the throttle itself, which this fix keeps on purpose.

## Cause

`UpstreamBuffer::run_future` polls the upstream only while the future it runs is pending. The
replayed chunks, and the barriers, are yielded outside of it, and the actor then runs the following
operators and its dispatcher in the same task: the executor is not polled again before the
downstream asks for the next message. The commit `c4d6ad3ee0` fixed the same cause for the
snapshot phase only.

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
`snapshot_backfill_finish_max_lagged_barriers` barriers (100 by default) behind, which the
upstream waits for once.

In particular the throttle of the log store phase, which the drain kept on purpose and which held
`FLUSH` for about 30 seconds in the measure above, is gone: the lag of the job is now bounded on
the side of the meta node (`in_flight_barrier_nums` times
`snapshot_backfill_barrier_amplification_factor` barriers queued for the job) without blocking the
upstream.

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
