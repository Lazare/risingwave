# Epochs without bound downstream of a locality provider during its backfill

- **Kind**: upstream behaviour (streaming executor `LocalityProviderExecutor`), barrier latency
  without limit while a job is created. Found while analysing the creation of a materialized view
  with snapshot backfill on a deployment under load (release build, tens of millions of snapshot
  rows into an aggregation with several `min`/`max` calls on a retractable input, remote object
  store): epochs of several minutes at the aggregation and millions of dirty groups.
- **Affected versions**: upstream `v3.1.2` (the backfill loop is the same on `main`). The fork
  ships a bound from rc14 of the plan-reduction line, **disabled by default** (see Fix and Cost):
  without the setting, the behaviour is the upstream one.

## Symptom

Shape: `HashAgg (group by k) <- LocalityProvider[k] <- Exchange <- HashJoin <- (LocalityProvider
<- scan) x 2`, created with snapshot backfill (`locality_backfill_mode = always`). The two
aggregation actors alternate: while one is in a long barrier flush, it does not read its input,
the join actors upstream wait to send it the next barrier (one barrier in flight per exchange
channel, and a barrier is sent to every output before the actor goes on), so the other
aggregation actor gets no barrier either. Its locality provider meanwhile keeps emitting the rows
of its snapshot, since no barrier is there to stop it: the epoch of that actor lasts as long as
the flush of the other one, its own flush then lasts as long, and the epochs grow in turn.
Without a locality provider the same coupling is harmless: an upstream that is blocked sends no
data. The snapshot of the provider is below the exchange, out of reach of that back-pressure.

Synthetic reproduction (GitHub Actions, `ci/scripts/locality_seq.sh` on branch
`proto/dirty-groups-ci`): 1 M rows of a wide table joined with a table of 2 rows per join key
(2 M rows into the aggregation), barrier 2 s, checkpoint every 15 barriers, release build,
MinIO with 5 ms of delay on its port and block and meta caches of 64 MiB (on a local file system
the flush is fast enough and nothing grows; the emulator of Azure Blob Storage cannot take the
write rate of a release build). Largest epoch of an aggregation actor: 290 k to 362 k rows and 130
to 180 s; barrier latency of the job: 139 to 290 s at most, 36 to 120 s median (runs 46852328559,
46861139512). Debug build, 300 k rows: 36 k rows and 107 s, latency up to 299 s (run
46828490166).

## Cause

During its backfill the provider emits snapshot rows whenever its upstream has no message, as
fast as its downstream takes them, with no bound on what an epoch carries.

## Fix (available, off by default)

Like a source (`WAIT_BARRIER_MULTIPLE_TIMES`), the provider can emit its snapshot for at most
`locality_provider_wait_barrier_multiple_times` barrier intervals after the previous barrier, then
only read its upstream until the barrier comes (the upstream changes are buffered as before). The
time is counted from the moment the downstream asks for the first message of the epoch.

It is a developer setting of the compute node, **`0` by default, which means no bound** (the
upstream behaviour). To enable it on a node whose epochs grow too long during such backfills:

```toml
[streaming.developer]
locality_provider_wait_barrier_multiple_times = 5
```

It applies to the locality providers built after the node starts (new jobs, and existing jobs
when their actors are rebuilt by a recovery or a restart). Commits `15d5195dc9` and `a9801a705c`
(bound, default 5 at first) and the commit "fix(stream): ship the epoch bound of the locality
provider disabled by default" (default 0) on branch `work/locality-backfill-epoch-bound`, merged
into the plan-reduction line for rc14.

Same reproduction with the bound at 5: largest epoch 72 k to 109 k rows, barrier latency 84 to
178 s at most, 22 to 29 s median; memory unchanged (4.1 to 5.6 GB of anonymous memory either way);
debug: 10 k rows and 55 s, latency up to 129 s. When the barriers come on time (the same view
with 1 actor per fragment) the bound never or almost never applies and the duration does not
change beyond noise (release on a local file system: 492 and 510 s with the bound, 500 and 504 s
without; with 5 ms of latency: 1243 and 912 s with, 1015 and 1210 s without, the bound applying
in 5 epochs out of about 570).

## Cost (why it is off by default)

The bound makes epochs 3 to 4 times smaller, but the coupled backfill itself longer. Duration with
the bound at 5 against without it, on the same runner: +1 %, +9 %, -1 % and +28 % (release, 5 ms
of object store latency), +27 % for the snapshot phase (debug), and +82 % for the snapshot phase
with 20 ms of latency (1957 s against 1075 s; largest epoch 85 k rows against 471 k, barrier
latency 412 s against 610 s at most, 128 s against 363 s median). Two identical runs without the
bound on one runner differ by up to 26 %, but the larger the latency of the object store, the
larger the cost: a stopped provider leaves its actor idle while the other actor flushes, which
may cost parallelism (not measured apart). Shorter epochs help the rest of the database (barrier latency, checkpoints of
the other jobs); a faster backfill helps the job itself. The fork ships the upstream behaviour and
leaves the bound to nodes where long epochs are the problem.

## Tests

Unit tests in `src/stream/src/executor/locality_provider.rs` (they set the bound explicitly):
`test_snapshot_waits_for_late_barrier`, `test_barrier_on_time_with_bound`,
`test_snapshot_without_bound`.

## Upstream status

Not changed on the upstream `main` known to the fork; no issue found upstream.
