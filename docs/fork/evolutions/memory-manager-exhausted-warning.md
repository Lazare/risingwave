# Memory manager exhausted warning

| | |
|---|---|
| Kind | operations |
| Branch | `fork/memory-manager-exhausted-warning` |
| Status | candidate |
| Configuration | `[streaming.developer] memory_manager_exhausted_warn_threshold_secs`, default `60`, `0` disables |

## Summary

When the memory manager of a compute node has stayed at its most aggressive policy for a minute,
the node writes a warning with its memory counters: the memory is above the aggressive threshold
although the streaming caches are already emptied, so it is held somewhere else and the manager
cannot bring it down. The warning is repeated at growing intervals while the state lasts, and one
line says how long it lasted when it ends.

## Motivation

The memory manager (`src/compute/src/memory/`) compares, every 100 ms, the memory of the process
(jemalloc active, plus the JVM) with three thresholds of its target (0.72, 0.81 and 0.9 by
default) and moves the LRU watermark of the streaming caches accordingly: every cache entry older
than the watermark is evicted. That is its only lever. In a memory analysis of a standalone node,
the manager stayed at its aggressive policy (`lru_eviction_policy` = 3) with the watermark at the
latest sequence: the caches were empty, the memory was held outside them (block cache buffers, see
[block cache read buffers](block-cache-read-buffers.md)), and nothing said so before the node was
killed for lack of memory. The metrics showed it, if someone looked at them.

## What it does

`src/compute/src/memory/exhausted.rs` (schedule) and `controller.rs` (the line):

- with the aggressive policy, the watermark closes at every tick a large part of its distance to
  the latest sequence (at least a quarter with the default thresholds and factors), so after a
  few seconds the caches only keep the entries accessed during the last ticks. Staying at that
  policy for the threshold is therefore the signal; the line also prints the distance of the
  watermark to the latest sequence so that it can be checked;
- first warning after the threshold, then at intervals that double from twice the threshold up to
  30 minutes (with 60 s: at 1, 3, 7, 15, 31, 61, 91... minutes). Ticks missed while the manager
  could not run give one line;
- the state ends once the manager has left the aggressive policy for 10 s without interruption
  (memory oscillating around the threshold does not open and close it at every tick); one line
  then gives its duration and the number of warnings. A state shorter than the threshold writes
  nothing.

In the 100 ms loop the cost is one comparison when the policy is not aggressive and no state is
open, one clock read otherwise. The memory of the streaming caches is summed from the
`stream_memory_usage` gauges only when a line is written.

## How to read the warning

From `risingwave_compute::memory::controller`, numbers only:

```
WARN risingwave_compute::memory::controller: memory manager has nothing left to evict: the memory stays above the aggressive threshold while the LRU watermark is at the latest sequence warning=1 exhausted_secs=60 jemalloc_active_mib=3131 jemalloc_allocated_mib=3090 jemalloc_resident_mib=3197 jvm_allocated_mib=0 target_mib=2048 threshold_stable_mib=1474 threshold_graceful_mib=1658 threshold_aggressive_mib=1843 stream_lru_cache_mib=8 watermark_behind_latest=1 sequences_last_tick=0
WARN risingwave_compute::memory::controller: memory manager back below the aggressive threshold warnings=2 exhausted_secs=70 jemalloc_active_mib=879 threshold_aggressive_mib=1843 stream_lru_cache_mib=48
```

- `jemalloc_active_mib` against `threshold_aggressive_mib`: by how much the node is over;
- `stream_lru_cache_mib`: what the streaming caches still hold (what the manager can act on).
  When it is small and the memory stays high, look outside them: block and meta caches, shared
  buffer of the state store, batch queries, connectors;
- `watermark_behind_latest` close to 0 and `sequences_last_tick` near 0: the caches are idle and
  empty.

## Configuration

`[streaming.developer] memory_manager_exhausted_warn_threshold_secs` in the configuration file of
the compute node: seconds at the aggressive policy before the first warning, `0` disables. Read at
startup.

## Correctness / safety argument

Observation only: the watermark and the policy are computed as before. The check runs in the
existing loop of the manager, without lock or `await`.

## Tests

- `exhausted.rs`: the schedule (3 hours at the aggressive policy: lines at 60, 180, 420, 900,
  1860 s, then every 30 minutes), short episodes stay silent, dips shorter than 10 s do not end a
  state, the end line and a new state afterwards, missed ticks, disabled;
- validation run 46638938463 (`proto/memory-small-fixes-ci`, job `mm`, standalone node, release
  build, threshold 15 s): default target with a streaming workload, no line; target of 128 MiB
  (far below the memory of the node), warnings at 15 and 45 s; target of 2 GiB with about 2 GiB
  held outside the caches for 70 s then released, warnings at 15 and 45 s and the end line
  10 s after the release.

## Limits and risks

- It does not say where the memory is held, only that it is not in the streaming caches: a heap
  profile (`[server.heap_profiling]`) or the dashboard then answers.
- The JVM memory counts in the used memory, as for the manager itself.

## Upstream relation

Self-contained in the memory manager of the compute node plus one developer setting; could be
proposed upstream. Not proposed yet.
