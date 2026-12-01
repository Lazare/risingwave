# `ALTER SYSTEM SET` could freeze a meta node whose meta store has one connection

- **Kind**: upstream bug (meta; hang of the whole cluster). Found on 2026-12-01 by scenario runs
  of the fork on GitHub that never finished their setup.
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc12 included, with a SQLite or in-memory meta store. PostgreSQL and MySQL meta
  stores are not affected. Not fixed on upstream `main` on 2026-12-01.

## Symptom

On a node whose meta store is SQLite (what `single_node` uses, and `standalone` with
`--backend sqlite`):

```sql
alter system set barrier_interval_ms = 2000;
alter system set checkpoint_frequency = 15;
alter system set max_concurrent_creating_streaming_jobs = 12;
-- expected: three statements that return at once
-- got, in a part of the runs: the second or third statement never returns
```

From then on no checkpoint is committed, every statement that reaches the meta store blocks
(DDL, `ALTER SYSTEM`, `FLUSH`), and a few seconds later every worker logs
`Failed to send_heartbeat: timeout` without end. Barriers are still injected and collected.
Nothing times out: only a restart of the node recovers.

Rate measured on GitHub runners, one new node per repetition: 2 hangs in 10 with the three
statements above on the release images of rc11 and rc12, 35 in 37 with a loop of such changes
on unfixed builds (upstream `v3.1.2`, rc11, rc12, debug and release, `standalone` and
`single_node`).

## Cause

Two tasks take the same two resources in opposite orders:

- `SystemParamsController::set_param` (`src/meta/src/controller/system_param.rs`) took the write
  lock of the cached parameters and kept it across its two accesses to the meta store (the read
  of the stored value, then its update).
- `HummockManager::commit_epoch` opens a transaction on the meta store and, inside it,
  `write_time_travel_metadata` (`src/meta/src/hummock/manager/time_travel.rs`) reads the system
  parameters, hence waits for that lock.

The pool of a SQLite or in-memory meta store has one connection and waits for it without
limit. When `commit_epoch` gets the connection between the two accesses of `set_param`, each
waits for the other forever. The other symptoms follow: the periodic monitor of the workers
takes the read lock of the cluster and waits for the connection, then every heartbeat queues
for the write lock of the cluster.

A change of `barrier_interval_ms` makes the overlap likely: it resets the barrier timer and
fires a checkpoint at once, whose `commit_epoch` lands in the next statements. A statement that
does not change the value returns after its single read and cannot deadlock.

With PostgreSQL the same overlap was observed in 20 commits of 61 and is harmless: `set_param`
gets another connection of the pool and completes.

## Fix

`set_param` is serialized by its own mutex, and the lock of the cached parameters is only taken
to clone or replace the value, never across an access to the meta store. `flush_params` no
longer holds it across its transaction either. Branch `fork/fix-system-params-lock-deadlock`,
commit `07779a00c0`.

Left unchanged: `SessionParamsController::set_param` has the same shape, but no reader of the
session parameters holds a connection of the meta store.

## Tests

- Unit test `controller::system_param::tests::test_set_param_does_not_block_readers_while_waiting_for_meta_store`:
  holds the only connection of the test meta store and checks that a reader still gets the
  parameters while `set_param` waits. It fails without the fix (GitHub run 46702655572).
- GitHub runs of 2026-12-01 (46700224139, 46702655572), debug builds with the fix: no hang in
  160 repetitions on SQLite and in-memory meta stores (`standalone` and `single_node`, local
  and Azurite state stores, the three statements above and the loop of changes), and none in 8
  on PostgreSQL.

## Upstream status

Not fixed on `main` (2026-12-01); no upstream issue or pull request found.
