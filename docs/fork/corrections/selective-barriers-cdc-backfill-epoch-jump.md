# A CDC backfill woken up by a selective barrier stopped the node

- **Kind**: fork bug (selective barriers and CDC backfill; panic). Found on 2026-12-01 on a test
  node that restarted in a loop.
- **Affected versions**: every fork build with selective barriers and the gate of the CDC
  backfill, up to the plan reduction release candidate rc12 included, when
  `enable_selective_barrier = true`. Upstream is not concerned (it has no selective barriers).

## Symptom

On a node with selective barriers enabled, a shared `postgres-cdc` source and tables still in
their CDC backfill, when the node falls behind its barriers (here a 500 ms barrier interval, a
loaded node several seconds late):

```
thread 'rw-streaming' panicked at src/stream/src/common/table/state_table.rs:
state table 436 cannot jump from epoch .. to EpochPair { .. }: written_in_epoch = true
   CdcBackfillExecutor::execute_inner
```

In a `standalone` or `single_node` deployment the panic stops the whole node, which restarts,
resumes the backfills and can hit the same panic again: three times in 45 minutes on the node
where it was found. No data is committed wrongly: the check fires before the state table
writes the epoch, the barrier is never collected, and the recovery restarts from the last
checkpoint with the matching source offset.

## Cause

While a CDC backfill reads its snapshot, its fragment "rings" the meta node at every barrier so
that the next barriers keep being delivered to it. The ring is sent when the actor *processes*
a barrier. On a node that is several barriers late, the meta node has already planned the
following barriers without that fragment; after the next checkpoint the fragment is left out
(it sleeps) and is woken up later by a barrier that skips epochs.

A state table accepts such a barrier only if nothing was written since its last commit. At that
barrier the executor still did work that the closed epoch does not drive, and wrote its state
row:

- the read of one snapshot element at a "pending" barrier (every `snapshot_barrier_interval`
  barriers), whose end-of-snapshot case marks the backfill finished and emits buffered rows;
- the drain, at a pending barrier, of upstream rows kept from earlier epochs, which advances
  the stored offset;
- an offset variable declared outside the loop and never reset, restored into the state at a
  pending barrier without any input;
- the first barrier of the backfill loop, which persists what was set in memory before it (the
  initial row of a fresh table, the offset advanced by recovery chunks).

The parallelized CDC backfill (`cdc_backill_v2.rs`) flushed its buffer the same way before a
barrier that wakes it up.

## Fix

At a barrier that makes its state table skip epochs (`StateTable::commit_skips_epochs`), the CDC
backfill emits nothing and leaves its state unchanged; the postponed work is done at the next
barrier that follows the previous one (the fragment keeps ringing, and a released fragment
always receives the next barrier). The check of the state table is unchanged. Branch
`fork/selective-barriers`, commits `3acb5fe65c` and `3b1d72d438`.

Workaround on the affected builds: `enable_selective_barrier = false` in `[meta.developer]` and
a restart of the node; the rows held by the shared source for sleeping tables are emitted at
the first normal barrier.

## Tests

- Five unit tests of the executor, one per path above; without the fix each fails on the
  message of the symptom (GitHub run 46727410386, job without the fix), with the fix the 879
  library tests of `risingwave_stream` and `risingwave_meta` pass.
- Same run: the end-to-end material of selective barriers (`run_tests.sh` with the three
  profiles, `shared_cdc.slt`, `cdc_chaos_test.py`, 8 rounds) passes with the fix.
- The change of the parallelized backfill comes from the audit of the code and has no
  dedicated test.

## Upstream status

Not applicable (code of the fork).
