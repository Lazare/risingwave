# Barrier stall warning

| | |
|---|---|
| Kind | operations |
| Branch | `fork/barrier-stall-warning` |
| Status | candidate (proposed for rc11) |
| Configuration | `[streaming.developer] barrier_stall_warn_threshold_secs`, default `120`, `0` disables |

## Summary

When the actors of a compute node do not collect a barrier for two minutes, the node writes a
warning that names the partial graph, the epoch, the actors of this node that hold the barrier,
where the first three of them wait (their await tree), and the memory counters of the node. The
warning is repeated at growing intervals while the stall lasts, and a last line says how long it
lasted when the barrier is finally collected.

## Motivation

A stalled database is silent: nothing fails, no error is logged, and by the time someone looks
the state that explains the stall may be gone. On a staging cluster a barrier of the database
graph stayed uncollected for 35 minutes and the WARN-level logs never named the actor that held
it. Answering that question afterwards needed a manual await-tree dump taken during the stall.

## What it does

`src/stream/src/task/barrier_worker/` (`mod.rs`, `managed_state.rs`, `stall_warning.rs`):

- each barrier issued on a node records when it was issued;
  `PartialGraphManagedBarrierState::oldest_uncollected_barrier()` returns the oldest barrier of a
  partial graph that some actors of the node have not collected, with these actors;
- the barrier worker checks every partial graph every 10 s (or every threshold, if shorter). A
  barrier older than the threshold is reported at the threshold, then at 2x, 4x, 8x... the
  threshold, the interval between two warnings being capped at 30 minutes (with the default:
  2, 4, 8, 16, 32 min, then every 30 min). Checks missed while the worker was busy give one
  warning, not a burst;
- a warning prints the number of remaining actors and the ids of the first 16 (by id), and the
  await trees of the first 3, fetched by key from the await-tree registry: the cost does not
  depend on the number of actors of the node;
- when a reported barrier is collected, one line gives the duration of the stall; when its
  partial graph fails, is reset or removed before, one line says so.

The check runs inside the barrier worker loop, without `await`: it reads the first barrier of
each partial graph, three await trees (each behind a short mutex that the actor holds only while
it updates its tree) and a few gauges.

### No data in the warning

The warning contains ids, epochs, durations, counters and await-tree span names. The root span of
an actor is `Actor <id>: <definition of its streaming job>`, and the definition may contain
literals of the query; the warning replaces it with `Actor <id>`. The other spans are built by the
code from executor names, ids and epochs (`HashJoin 2A00000003`, `LocalInput (actor 12)`,
`Epoch 7340...`, `state_table_commit table_id=.. epoch=..`, `udf_call(<function name>)`); as a
second line of defense a span name is cut at its first quote or backtick, made single-line and
limited to 120 characters, and at most 48 spans are printed per actor.

## How to read the warning

At most every few minutes per stalled partial graph, two WARN events from
`risingwave_stream::task::barrier_worker` (fields on one line, then the trees):

```
WARN risingwave_stream::task::barrier_worker: barrier not collected by the actors of this node partial_graph_id=4294967295 prev_epoch=7340032000000000 curr_epoch=7340032065536000 kind=Checkpoint stalled_secs=125 warning=1 remaining_actor_count=2 remaining_actors=[1043, 1187] jemalloc_allocated_mb=10240 jemalloc_active_mb=11000 lru_eviction_policy=1 lru_watermark_sequence=812 lru_latest_sequence=840
WARN risingwave_stream::task::barrier_worker: await trees of the first actors that have not collected the barrier:
Actor 1043 [125.032s]
  Epoch 7340031999934464 [125.031s]
    HashJoin 41300000005 [125.031s]
      LocalInput (actor 1012) [!!! 125.030s]
Actor 1187 [...]
  ...
 partial_graph_id=4294967295 prev_epoch=7340032000000000
```

then, when the stall ends:

```
WARN risingwave_stream::task::barrier_worker: stalled barrier collected by the actors of this node partial_graph_id=4294967295 prev_epoch=7340032000000000 stalled_secs=1840 warnings=6
```

or, if the partial graph was reset before (e.g. by a recovery):

```
WARN risingwave_stream::task::barrier_worker: stalled barrier no longer awaited: its partial graph failed, was reset or removed partial_graph_id=... prev_epoch=... stalled_secs=... warnings=...
```

- `partial_graph_id`: the database in the high 32 bits, the creating job in the low 32 bits
  (`4294967295`, i.e. `u32::MAX`, is the graph of the database itself; another value is a job
  being created with snapshot backfill). The metric label of the barrier latency gives the same
  as `database <id>` or `database <id> job <id>`.
- `prev_epoch`: the barrier that the graph waits for; barriers complete in order, so every later
  barrier of the graph waits behind it. The same epoch in the warnings of several compute nodes
  points at the node whose actors hold it upstream.
- `remaining_actors`: actors **of this node** only; map them to fragments and jobs with
  `rw_actors` / `rw_fragments`. Each compute node writes its own warning.
- Await tree: the deepest span marked `!!!` (pending for more than 10 s) is where the actor
  waits. Typical readings: `LocalInput (actor N)` or `RemoteInput (actor N)`: the actor waits for
  the barrier from upstream actor N (follow that actor, possibly on another node);
  `Output (actor N)`: it is blocked sending to downstream actor N (back-pressure);
  a storage span (`state_table_commit`, `Prefetch SST-..`, `store_..`): it waits for the state
  store; `udf_call(..)`: a UDF call.
- Memory counters: jemalloc allocated and active memory (MB) and the LRU eviction state of the
  node at the time of the warning, to tell a stall under memory pressure from a logical one.

If the trees are replaced by `await trees are disabled (streaming.async_stack_trace)`, the
await-tree registry is off on that node (`[streaming] async_stack_trace = "off"`).

## Configuration

`[streaming.developer] barrier_stall_warn_threshold_secs` in the configuration file of the
compute node (alias `stream_barrier_stall_warn_threshold_secs`): seconds before the first
warning, `0` disables the check. Read at startup.

## Correctness / safety argument

Observation only: nothing is changed in the barrier flow. The check is synchronous, in the
barrier worker loop, takes no lock across an `await`, and its cost is bounded (one barrier per
partial graph, at most three await trees). Its timer skips missed ticks.

With selective barriers (`fork/selective-barriers`), the actors that a barrier must collect are
the actors of the fragments it wakes up: meta leaves the sleeping fragments out of
`actor_ids_to_collect`. A sleeping fragment is therefore never reported as holding a barrier.
A woken actor that waits for a barrier from a sleeping upstream would be reported, rightly: it
is a real stall.

## Status and versions

Candidate for rc11. Prototype: commit `75e4d1f5b7` on `proto/stall-root-cause-ci` (warned every
minute per stalled graph and collected the await trees of all actors).

## Tests

- `managed_state.rs`: `test_oldest_uncollected_barrier`;
- `stall_warning.rs`: the warning schedule (growing intervals, missed checks, disabled), the end
  of a stall (collected, graph reset, new barrier), the sanitization of span names, the rendering
  of a real await tree without the job definition, the bound on printed spans;
- `tests.rs`: `test_stalled_barrier_warning`, through the barrier worker: a barrier that one of
  two actors does not collect is reported with that actor, again at twice the threshold, and no
  more once collected.

## Limits and risks

- It reports a barrier that the actors have not collected, not a barrier that is collected but
  slow to complete (sync of the state store, upload): those show in the barrier latency metrics
  and in the await tree of the barrier (`sync_epoch`).
- The first 16 / 3 actors are taken by id, not by position in the graph: the actor that holds the
  barrier may be further in the list. All remaining actors of the node are counted, and their
  trees can be dumped on demand (`risectl` / dashboard await-tree dump).
- The threshold is per node and per barrier; a database whose barriers are slow but collected
  within the threshold is not reported.

## Upstream relation

Self-contained in the barrier worker of the compute node plus one developer setting; could be
proposed upstream. Not proposed yet.
