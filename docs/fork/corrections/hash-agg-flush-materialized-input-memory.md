# Memory of a hash aggregation flush with `min` / `max` on a retractable input

- **Kind**: upstream bug (streaming hash aggregation, `HashAggExecutor::flush_data`, and the size
  estimate of `MaterializedInputState`): memory held out of reach of the memory manager, several
  times the threshold of the dirty groups (no node was seen killed by this alone). Found while
  measuring the bound on the dirty groups of `internal_last_seen_value` (the follow-up noted in
  [last-seen-value-reordering.md](last-seen-value-reordering.md)).
- **Affected versions**: upstream `v3.1.2` and every fork build up to rc13; fixed in rc14 of the
  plan-reduction line.

## Symptom

An aggregation with `min` or `max` calls on an input that is not append-only keeps, per call and
per group, a materialized input state: a cache of the rows of the group, read from its state table
when the output of the group is built. The aggregation flushes its dirty groups when their
estimated size exceeds `hash_agg_max_dirty_groups_heap_size` (64 MiB), and at every barrier.
With one `internal_last_seen_value` and eight `min` and `max` calls on new groups, two actors that
each flushed at 64 MiB of estimated dirty groups held up to 933 MiB of aggregation state in a heap
profile (912 MiB with four `max` calls): about 7 times the threshold.

## Cause

Two parts:

- A flush built the output of every dirty group, then moved them all back to the group cache at
  the end. Building the output of a materialized input state fills its cache: a group is several
  times larger after than before, and the flush held every group it had gone through until its
  end, where the memory manager cannot evict them.
- The estimated size of a materialized input state left out the structure of its cache (behind a
  box) and the two vectors of its key serializer: about 175 bytes per state, so that a group of
  eight such states was estimated at 2.6 KiB for about 4.0 KiB allocated. The threshold was
  reached later than it should.

## Fix

- Each group goes back to the cache as soon as its output is built, and the cache is evicted
  every 1024 groups during the flush: what a flush holds out of reach of the memory manager is
  what it has not gone through yet. The intermediate states of all the groups are still written
  first. Commit `5f85da17e1` ("fix(stream): release the groups of a hash aggregation to its cache
  as they are flushed").
- The cache structure and the serializer are counted in the estimate, whatever the cache holds.
  Commit `aef983f191` ("fix(stream): count the cache and the serializer of a materialized input
  state").

Both on branch `work/locality-backfill-epoch-bound`, merged into the plan-reduction line for rc14.
Nothing persisted changes: plans, state tables and recovery are the same, and existing jobs get
the fix on upgrade. The threshold of an aggregation with such calls is reached somewhat earlier
than before (the estimate is larger).

## Tests

- Unit tests of the stream and configuration crates: 459 passed (job "Unit tests (stream,
  config)", GitHub run 46828490166). In the tests of the crate the cache is evicted every two
  groups, so that the flushes of the aggregation tests evict in their middle.
- Differential tests (views compared with their batch queries after rounds of changes; the new
  `e2e_test/streaming/minmax_flush_eviction.slt` is on the scratch branch `proto/dirty-groups-ci`
  only): `minmax-flush-evict` and `minmax-evict` on nodes that flush after every chunk and evict
  every cache entry, `minmax` on an ordinary node, and `lastseen-evict`, all passing (run
  46831152828).
- Not measured: the memory of the flush before and after on the same scenario (the 933 MiB above
  is the figure before the fix).

## Upstream status

Not checked against upstream `main`. No issue known.
