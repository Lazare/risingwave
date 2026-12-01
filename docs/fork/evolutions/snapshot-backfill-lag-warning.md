# Snapshot backfill lag warning

| | |
|---|---|
| Kind | operations |
| Branch | `fork/fix-snapshot-backfill` (commit `3f8f2323ed`) |
| Status | candidate (proposed for rc12) |
| Configuration | `[meta.developer] snapshot_backfill_lag_warn_threshold_secs`, default `300`, `0` disables; `[meta.developer] snapshot_backfill_lag_warn_max_interval_secs`, default `1800` |

## Summary

When a job being created with snapshot backfill replays the change log of its upstream and its
lag has not decreased for five minutes, the meta node writes a warning with the job id and the
lag, in seconds and in barriers. The warning is repeated at growing intervals while the lag does
not decrease, one line says when it decreases again, and one line says when the job leaves that
phase, with the time it spent behind.

## Motivation

Since the delayed runtime edges of upstream #26776, a job being created with snapshot backfill
replays the change log of its upstream on its own partial graph, and nothing slows the upstream
down for it. A job that processes the changes more slowly than they arrive never catches up, and
nothing says so: `rw_ddl_progress` shows only the barriers not injected into the job yet and can
read `LogStore [pending barriers: 0]` while the job is thousands of barriers behind. In a
validation run (46496746432, with a hand-off limit of 5 that was then reverted), a materialized
view of 99 chained full outer joins over an empty table stayed in that state for 40 minutes, its
lag growing. With the default limit of 100 the same situation remains possible for a job that is
more than 100 barriers behind and does not converge: the warning is the signal for it. The metric `snapshot_backfill_lag`
shows it, if someone looks at it.

## What it does

`src/meta/src/barrier/checkpoint/independent_job/creating_job/` (`lag.rs`, `mod.rs`):

- at each upstream barrier, for each job in the log store phase, the meta node computes its lag:
  the epoch lag (time of the upstream barrier minus the time of the last epoch committed by the
  job, what `snapshot_backfill_lag` measures) and the upstream barriers the job has not processed
  (not injected into its graph yet, plus injected and not collected by its actors);
- the lag in barriers "decreases" when it is lower than every lag of the last threshold (sliding
  minimum): a lag that oscillates around a constant value does not decrease, a lag that goes
  down after a burst decreases as soon as it is below the lags of the window;
- first warning when the lag has not decreased for the threshold, then at intervals that double
  from twice the threshold up to the maximum interval: with the defaults at 5, 15, 35, 65, 95...
  minutes. Warnings missed while no barrier came give a single line;
- one line when the lag decreases again after a warning (the schedule then starts again from the
  threshold), and one line when the job leaves the log store phase (connected to its upstream, or
  dropped) after having been warned about.

The check is a few comparisons per upstream barrier and creating job, in the barrier loop of the
meta node, without `await` or lock. Its memory is the lags of the last threshold, at most one per
barrier and usually far fewer (monotonic queue).

### No data in the warning

Ids and numbers only: job id, phase, warning count, durations, lags and their changes. Never the
definition of the job, a table name or a value.

## How to read the warning

From `risingwave_meta::barrier::checkpoint::independent_job::creating_job`, WARN level:

Measured on GitHub Actions (run 46521333096, job `overload-warnings`: threshold 20 s, maximum
interval 60 s, a job overloaded by updates; lines shortened):

```
22:29:10 WARN ...creating_job: snapshot backfill job not catching up: its lag behind the upstream has not decreased job_id=7 phase="log_store" warning=1 not_decreasing_secs=20 lag_secs=57 lag_barriers=64 lag_secs_change=15 lag_barriers_change=17
22:29:50 WARN ...creating_job: snapshot backfill job not catching up: its lag behind the upstream has not decreased job_id=7 phase="log_store" warning=2 not_decreasing_secs=60 lag_secs=77 lag_barriers=85 lag_secs_change=20 lag_barriers_change=21
22:30:50 WARN ...creating_job: snapshot backfill job not catching up: its lag behind the upstream has not decreased job_id=7 phase="log_store" warning=3 not_decreasing_secs=120 lag_secs=113 lag_barriers=129 lag_secs_change=36 lag_barriers_change=44
... (every 60 s)
22:38:29 WARN ...creating_job: snapshot backfill job catching up again: its lag behind the upstream decreases job_id=7 phase="log_store" warnings=10 not_decreasing_secs=579 lag_secs=311 lag_barriers=284 lag_secs_change=-10 lag_barriers_change=-65
22:38:37 WARN ...creating_job: snapshot backfill job left the log store phase after lag warnings job_id=7 phase="upstream" warnings=10 behind_secs=588 lag_secs=34 lag_barriers=29 lag_secs_change=-277 lag_barriers_change=-255
```

With the defaults the lines come at 5, 15, 35, 65, 95... minutes.


- `job_id`: the job being created (`rw_ddl_progress.ddl_id`, `rw_materialized_views.id`).
- `phase`: `log_store` while the job replays the change log of its upstream; on the last line,
  `upstream` (it was connected to its upstream) or `dropped`.
- `not_decreasing_secs`: how long the lag has not decreased (on the "again" line: how long it had
  not).
- `lag_secs`, `lag_barriers`: the lag now; `lag_secs` moves by checkpoints (the job commits only
  checkpoint epochs). `*_change`: the change since the previous line (for the first warning,
  since the lag last decreased).
- `behind_secs`: time from the start of the log store phase to the last line.

## What to do when it appears

The job processes the changes of its upstream more slowly than they arrive, or it is caught up
but not connected to its upstream. In order:

1. Look at the write rate of the upstream tables of the job (`rw_ddl_progress` gives the
   statement). If a burst is in progress, the job may catch up after it: wait for the "catching
   up again" line.
2. If the lag grows steadily (`lag_barriers_change` positive at each line), the job will not
   catch up while the load lasts. Its barriers are slow on its own graph: the barrier stall
   warning of the compute nodes (`fork/barrier-stall-warning`, partial graph `database << 32 |
   job`) names the actors and where they wait. Options: lower the write rate, drop the job
   (`DROP MATERIALIZED VIEW`, or `CANCEL JOBS`) and create it again in a quieter period, or
   create it with `SET streaming_use_snapshot_backfill = false` (arrangement backfill, which
   slows the upstream instead).
3. If `lag_barriers` stays above `snapshot_backfill_finish_max_lagged_barriers` (100) and does
   not decrease, the job is not going to be handed off by itself: the database graph would wait
   for all those barriers at the hand-off. Reduce the load or recreate the job as above.
4. If `lag_barriers` stays small and constant, the job is caught up but not handed off: check
   whether `snapshot_backfill_finish_max_lagged_barriers` was lowered in `[streaming]`.

`rw_ddl_progress` alone is not enough: it shows the barriers of the change log that are not
injected into the job yet, which is usually 0.

## Configuration

`[meta.developer]` of the meta node: `snapshot_backfill_lag_warn_threshold_secs` (seconds without
decrease before the first warning, `0` disables) and
`snapshot_backfill_lag_warn_max_interval_secs` (longest interval between two warnings about the
same job). Read at startup.

## Correctness / safety argument

Observation only: the warning changes nothing in the barrier flow; the hand-off criterion is the
upstream one (see `docs/fork/corrections/snapshot-backfill-upstream-blocked-during-snapshot.md`,
which also records why a criterion based on the same trend was evaluated and not shipped).

## Status and versions

Candidate for rc12.

## Tests

`lag.rs`: the sliding-minimum trend (decreasing, constant with noise, decreasing after a rise,
increasing), the warning schedule (5, 15, 35, 65 minutes then every 30), silence while the lag
decreases, the "again" and last lines (change since the last line), missed warnings, disabled.
`partial_graph.rs`: the count of uncollected barriers. Scenarios on GitHub Actions
(`proto/handoff-criterion-ci`, runs 46514934828, 46521333096, 46588882558): the overload above;
no warning in the normal scenarios (hand-off of a slow job, 99-way join over an empty table,
recovery of a caught-up job, light jobs of the stall harness); in the stall harness the heavy
jobs that stayed hundreds of barriers behind for more than 5 minutes were reported, with a
"catching up again" line before their hand-off.

## Limits and risks

- Only the log store phase is followed. During the snapshot, the lag of a job grows by design
  (the change log is replayed afterwards); `rw_ddl_progress` reports the progress of the
  snapshot.
- The state is in memory: after a recovery of the meta node, the schedule starts again.
- The warning does not act: a job above `snapshot_backfill_finish_max_lagged_barriers` that does
  not converge stays outside the database graph, as upstream; someone has to act on the warning.

## Upstream relation

Self-contained in the creating-job control of the meta node plus two developer settings; could
be proposed upstream. Not proposed yet.
