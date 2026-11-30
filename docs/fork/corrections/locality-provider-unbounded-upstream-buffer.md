# Unbounded memory of the upstream buffer of a locality provider during its backfill

- **Kind**: upstream bug (streaming executor `LocalityProviderExecutor`), memory use without
  limit, which can bring a compute node down. Found while analysing a 35-minute stall of a
  database during concurrent `CREATE MATERIALIZED VIEW` statements with locality backfill
  (2026-11-29), where the memory of the node grew by about 46 GB until the next barrier. It does
  not explain that growth: those jobs used snapshot backfill, where the buffer stays empty (see
  Symptom). It applies to jobs where live data reaches the locality provider during its backfill,
  such as jobs created with arrangement backfill.
- **Affected versions**: upstream `v3.1.2` (the code is the same on `main`, where the bounded sort
  buffer of #26616 only applies after the backfill); fixed in the fork builds of integration
  `v3.1.2` from the commit of 2026-11-29.

## Symptom

During its backfill, a locality provider (`enable_locality_backfill`, on by default) keeps every
chunk received from its upstream in memory until the next barrier, then forwards the rows that its
snapshot has passed already and writes all of them to its state table. This memory is not counted
anywhere and cannot be evicted by the memory controller: between two barriers it holds everything
the upstream sends, without limit while the barriers of the database are delayed. At the barrier,
the same rows are copied once more into the mem table of the state table.

The buffer only receives data when live data reaches the locality provider during its backfill:
in a job created with arrangement backfill (`streaming_use_snapshot_backfill = false`, or an
upstream that snapshot backfill does not support), whose scans forward the upstream once they are
done, as the locality providers only start after them. A job created with snapshot backfill stays
in its snapshot phase until every backfill, the locality providers included, is finished, and only
then replays the change log of its upstream: the buffer stays empty.

In a synthetic measure (debug build, GitHub Actions run 46312155863: `t1` of 200,000 rows
updated at 2,000 rows per second, `mv1` created with `streaming_use_snapshot_backfill = false`
and an aggregation over 10 rows generated per row of `t1`, barriers every 10 seconds), the buffer
reached 4 to 9 MiB at the barrier without the fix. With a limit of 1 MiB, it was applied 18 to 46
times before the barrier and never reached 1 MiB at the barrier. The growth of the memory of the
process during the creation (540 to 690 MB) was dominated by other uses at that scale, and did not
change measurably.

## Cause

The upstream chunks are buffered in an unbounded `Vec` (`upstream_chunk_buffer`) that is only
applied at the barrier.

## Fix

Above `stream_locality_provider_upstream_buffer_max_bytes` (new developer setting, 64 MiB by
default) of buffered chunks, the buffer is applied without waiting for the barrier, exactly as at
the barrier: the rows read from the snapshot so far are forwarded, the buffered rows that the
snapshot has passed are forwarded, all of them are written to the state table, which is flushed
within the epoch (`StateTable::flush_within_epoch`) so that the snapshot stream, built again from
the current progress, reads the other rows. The writes are committed with the epoch at the
barrier, together with the progress, and discarded with it on recovery. The result at each
barrier is the same; only the split of the changes of the epoch between the snapshot and the
upstream differs (a change of a row that the snapshot reaches in the meantime is read from the
snapshot instead of being forwarded after its old value). At most 4096 applications per epoch, to
stay within the flushes allowed in an epoch. Commit `34922f4d6f` ("fix(stream): bound the
upstream buffer of the locality provider during its backfill"), with the comment corrected by
`331fa0b392`, on branch `fork/fix-locality-provider-buffer`.

## Tests

Unit tests in `src/stream/src/executor/locality_provider.rs`:
`test_upstream_buffer_bounded_in_long_epoch` (the upstream changes of a long epoch are applied
before its barrier, with the same final result as `test_upstream_buffer_without_limit`), and
`test_upstream_buffer_applied_before_barrier_and_recovery` (on Hummock: buffers applied before the
barrier in a committed epoch and in an epoch lost by a failure, recovery from the last committed
epoch with the upstream changes sent again, same final result).

## Upstream status

Not fixed on the upstream `main` known to the fork (2026-11-26): the buffer of the backfill is
still an unbounded `Vec`; #26616 adds a bounded sort buffer that only starts after the backfill.
No issue found upstream for this case.
