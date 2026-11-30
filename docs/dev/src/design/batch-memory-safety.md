# Batch memory safety

Status of the fork, November 2026. The admission of batch queries and the pools of their
operators are described in `src/batch/src/task/query_memory.rs`. This note lists where batch
memory escapes that accounting, what was fixed, and three mechanisms to let heavy queries run
side by side without failing: revocable memory (implemented, `batch_spill_on_memory_wait`),
spilling the output of operators that cannot spill, and phased execution.

## 1. What the budget counts

A query reserves the pool of its spillable operators (hash aggregation, hash join, sort) before
it starts. The budget of the node knows these reservations, the memory that operators which
cannot spill (top-n, top-n per group unless `batch_spill_group_topn`, lookup join, nested loop
join) take beyond the pool of their query, and, since section 14, what each query counts in its
memory context beyond its reservation (its exchange buffers, the blocks read by its scans, the
pool of a query that reserved nothing). What a query allocates without counting it anywhere is
still invisible (section 2, section 14 for what was measured); since section 15, the scans also
count the last chunk they returned, the buffers of spilling operators are bounded in bytes, and
only 60% of the batch memory limit is usable by default, the rest being left to what no context
counts.

## 2. Where memory escapes the budget

Sizes below use a query with parallelism `P` on one node, chunks of 1024 rows of `R` bytes.

| Place | Counted? | Size at stake | Status |
|---|---|---|---|
| Task output channels (`output_channel_size` = 64 chunks per output) | no | `64 x 1024 x R` per output channel; an exchange `Single` with `P` producers holds up to `P x 64` chunks, e.g. 16 x 64 x 3 MB = 3 GB for rows of 3 KB | **counted** (section 7); bound in bytes with `batch_exchange_buffer_max_mb` |
| Hash shuffle: each output gets the whole chunk with a visibility bitmap (`hash_shuffle_channel.rs`) | no | a chunk stays alive until the slowest of the `P` consumers reads its part: up to 64 full chunks per slow consumer | **counted once**; compact mode `batch_compact_shuffle_output` (section 7) |
| Storage scans: one iterator per vnode (256), all polled at once (`flatten_unordered(1024)` in `batch_table/mod.rs`) | no | at least one decoded block per SST level per vnode: 256 x levels x 64 KB, i.e. 80 MB per active scan with 5 levels | **counted** in the query (section 13); **bounded by default** when the order of the scan is unused: vnode iterators opened one by one while the memory allows (section 15) |
| Storage prefetch (`prefetch_blocks`, up to 16 blocks per iterator) | node-wide cap = block cache capacity, counted on the **compressed** size while the **decoded** blocks are held | decoded size is 2-5 times the cap for compressible rows (JSON) | **counted** on the decoded size, in the node cap and in the query (section 13); `batch_scan_prefetch_budget_mb`, `batch_scan_prefetch_within_query_limit`, `batch_scan_release_prefetch_after_ms` |
| Blocks pinned by iterators and evicted from the block cache | foyer subtracts evicted entries from its usage even when they are still referenced | as much as the iterators hold | **counted**: metric `state_store_block_cache_evicted_held_bytes` (section 13); those of batch scans are in their query |
| `MonitoredGlobalAlloc` (hash tables, vectors of operators): an allocation refused by the context was not counted, its deallocation was | under-counted, then negative | a hash table that grows near the limit: its new table (2x the old one) is not counted and the old one is subtracted: 3x the old table missing, and the counters of the query and of the node go below what is held | **fixed**: `MemoryContext::force_add` |
| `MemMonitoredHeap`, merge sort: same asymmetry | under-counted | small | **fixed** |
| Sort that spills: the buffered chunks stay counted after they are written to disk, and its sub-sorts share the context | over-counted, then sub-sorts spill again or run uncounted | the whole buffer of the sort (its share of the pool) for the rest of the sort | **fixed**: released after the spill and at the end |
| JSONB, varchar estimates (`JsonbVal`, `Box<str>`, `OwnedRow`) | exact (byte length of the buffer) | none | checked, nothing to fix |
| `first_value` / `last_value` with `ORDER BY` in a hash aggregation | counted; only the kept row per group is stored (`KeptRows`) | groups x (key + row): the whole JSON value per group | counted correctly; reducing it is a planner matter (narrow the aggregated value) |
| Lookup join: outer batch (>= 512 rows) | no | small | open, low priority |
| Lookup join: inner rows of a batch | counted, settled per chunk | grows with the fan-out of the keys | ok |
| Forced counts beyond the reservation of a query (exchange buffers, blocks of scans, pool of a query that reserved nothing) | counted in the query, never in the budget | in a reproduction, 2.5 to 3.7 GB counted while the budget showed 0.8 GB taken | **taken from the budget** (section 14); exchange channels short and scan prefetch off while the query is over its limit |
| Arrays that a scan builds, and the chunk it returned last | no | one chunk per scan task: 1 to 3 MB with rows of 1.5 KB of JSON, hundreds of scan tasks under concurrent heavy queries | **counted** (estimate of the last chunk, section 15) |
| Chunk builders of spilling operators: one per partition and per side, filled to the spill chunk size in rows | no | 40 x 1024 rows per spilling hash join task: 60 MB with rows of 1.5 KB; 1.2 GB of a peak of 1.8 GB in a reproduction | **bounded**: 8 MB per spilling operator (section 15) |
| Dirty pages of jemalloc (freed, not yet returned to the system) | no | hundreds of MB under churn, decayed after 10 s only when the arena is used again | **bounded**: background purge after 1 s (section 15) |
| Top-n per group: heaps reserved `min(limit + offset, 1024)` rows per group up front | counted | 32 bytes x reserved rows x groups, e.g. 32 MB per million groups with a limit of 1 000 | **fixed**: heaps grow with their rows |

The errors of operators that cannot spill name the operator (its identity) and the WARN logs of
the memory waits name it too.

## 3. Revocable memory (`batch_spill_on_memory_wait`, implemented)

**Problem.** An operator that cannot spill takes memory from the pool of its query, then from the
memory of the node that no query reserved, then waits. It fails at once when every running query
is waiting, even when the spillable operators of its own query hold gigabytes they could write
to disk.

**Mechanism.** The spillable operators of a query charge what they use beyond their reserved
minimum to a context, the *spill gate*, placed between them and the shared part of the pool.
When an operator that cannot spill is about to wait (no memory in the pool, none left on the
node), it lowers the limit of the gate to what the spillable operators hold minus what it needs.
The next spillable operator that asks for more is refused and spills: the hash aggregation
writes its groups and its input to disk partitions, the sort writes its buffer, the hash join
writes its build side. They give their memory back to the pool, where the waiting operator takes
it (it checks the pool every second). Their reserved minimum is never refused. The limit of the
gate is lifted when the last waiting operator of the query is served or gives up.

**Which operators react, and where.** Only those that grow: a hash aggregation while it consumes
its input (also its sub-aggregations), a sort while it buffers, a hash join while it builds. An
operator that already produces its output (aggregation emitting its groups, join probing, sort
emitting) does not allocate and keeps its memory until it ends. Operators of other tasks of the
query (other stages, other exchanges) react while the waiting task is blocked; an input of the
waiting operator in the same task cannot run while the task waits, so it cannot help.

**Deadlocks.** A spill request never blocks: spillable operators never wait for memory, they spill
when refused. The only spillable operator that waits is the hash join that holds rows sharing one
key (it cannot split them): it waits as an operator that cannot spill and may itself ask the
others to spill. A waiting operator does not count as *stuck* while it waits for its own spillable
operators (a grace period of 60 s after its request, when they held memory beyond their
minimum): without the variable it would fail at once when every query waits.

**Interaction with the overflow wait limit and with admission.** `overflow_memory_wait_secs` still
bounds the whole wait. Queries waiting to start still wait behind operators waiting for memory:
the request only changes what the query does with its own pool. With the variable, an operator
that already took memory beyond the pool may also take memory from the pool again (the memory
released by spilling goes there).

**Gain.** It turns failures of operators that cannot spill (a few hundred megabytes to a gigabyte
missing) into spills of the hash aggregations and joins of the same query, as long as they are
still consuming their input. It does not reduce the memory that escapes the accounting (section
2): that memory must be counted first.

**Cost and risk.** More spilling under pressure (disk I/O). The cap applies to all spillable
operators of the query on the node while one operator waits. Default off.

## 4. Spilling the output of operators that cannot spill (design only)

**Where output is buffered today.** Each task writes into its output channels (`fifo`, `hash`,
`consistent hash`, `broadcast`), bounded mpsc channels of `output_channel_size` chunks (64) per
output, not counted anywhere. Local consumers read the channel directly; remote ones through
`GetData` streams (another bounded channel of 64 responses per stream on the producer side).

**What it would take.** A spilling output channel: the sender counts each chunk it buffers in the
memory of the query (`ExecutorMemory` of the task output, so the budget sees it); when the
buffer exceeds a share of the pool, chunks are written to a spill file per output (the
`SpillOp` used by the hash aggregation: protobuf-encoded chunks) and read back in order when the
consumer catches up. A producer whose consumer is blocked then holds a bounded amount of memory
instead of 64 chunks per output. An operator that cannot spill while computing (top-n per group,
a non-spilling aggregation) gains nothing from it while it computes; only its finished output
could be written out, which matters when its consumer is slow.

**Effort.** Medium: one channel implementation wrapping the existing ones, its accounting, reading
back in order, cleanup on cancel. Counting the channels without spilling is a small first step
and makes the budget see them (then the admission and the wait logic apply).

**Cost.** Disk writes of every buffered chunk beyond the threshold; latency only when consumers
are slow, which is when it matters.

**Expected gain.** Bounded by the channel sizes: `P x 64` chunks per exchange. With rows of a few
kilobytes and a parallelism of 16, a few gigabytes per heavy query; this is likely a large part of
the memory that escapes the budget when several heavy queries gather `UNION ALL` inputs on one
node. Counting it is a prerequisite.

## 5. Phased execution (design only)

**Today.** The scheduler starts the leaf stages, and each parent stage as soon as all its children
have created their tasks (`QueryRunner::run`, `all_children_scheduled`): all the stages of a query
run at once, pipelined, and every operator of every stage holds its memory at the same time.

**What it would take.** A session variable (e.g. `batch_phased_execution`) and a stage dependency
rule in `QueryRunner`: start a parent stage only when its children have *finished*, their outputs
being kept until the parent reads them. The outputs must then be materialized: in memory they
would be the whole intermediate result, so it needs the spilling output of section 4 (each
finished task keeps its output on disk until it is read). For a `UNION ALL` of heavy branches,
the same rule can be applied to the children of the union stage one after another.

**Gain.** The peak of a query becomes the peak of its heaviest stage instead of the sum of its
stages: with a few equally heavy stages, a reduction of the same order as their number.

**Cost.** Latency: no pipelining between stages, and every intermediate result is written to and
read from disk once. Risk: the snapshot of the query must stay pinned for the whole duration
(already the case), and the admission reservation is held longer. Effort: large; it depends on
section 4.

**A lighter form is implemented** (`batch_phased_stages`, section 11): it needs no materialized
output, because it only delays the stages that their consumer would not read yet anyway.

## 6. Order of work

1. Count what escapes: storage prefetch on decoded sizes (done, section 13), task output channels
   (done, section 7), the outer batch of the lookup join; take what is counted beyond the
   reservations from the budget (done, section 14).
2. Spilling output channels (section 4).
3. Phased execution as an option for the heaviest queries (section 5).

## 7. Exchange buffers (implemented)

**One count per block.** A chunk that a task sends is counted once in the memory of its query (a
context `task output`, child of the query context) when it enters the output channels. The count
is attached to the chunk itself (`SharedChunkMemory`, an `Arc` held by `DataChunk`): the slices
that a hash shuffle (or a consistent hash shuffle, or a broadcast) sends to its outputs share the
columns of the chunk and share its count, and so does every chunk downstream that keeps sharing
the columns (`with_visibility`, `clone`, projections). The count is released when the last of them
is dropped, wherever it went. A chunk that copies the rows (`compact_vis`, a new chunk) does not
share it. A task that forwards a chunk that is already counted does not count it again.

The count is forced (memory that is already allocated cannot be refused): a query whose buffers
grow leaves less room to its spillable operators, which then spill, and the memory of the node
sees it.

**Operators that keep slices.** The consumers of a shuffle are the tasks of one stage that run the
same plan: they usually all keep their slices (all build their hash table) or all drop them.
Sharing is the common case, and copying the visible rows of each slice would duplicate the block
for nothing. So an operator that keeps a slice (hash join build side, nested loop join left side,
merge sort) does not copy it: it counts its share in its own context, the bytes of the block times
its visible rows over the rows of the block (`DataChunk::kept_bytes`), and takes that share out of
the shared count (`adopt_shared_memory`). The shares of all the holders sum to the block, which is
counted once in total. The sort still copies every chunk it keeps, as before (it needs compact
rows).

**Copy only as the sole holder.** When the hash join needs memory, before it spills or waits, it
copies the visible rows of the slices that no other chunk shares any more (`Arc::strong_count` of
the shared count is 1) and of which fewer than half of the rows are visible: the other consumers
spilled, ended or dropped theirs, and the copy frees the rest of the block. A slice that others
still share is never copied.

**What remains uncounted.** When a holder that adopted its share drops its slice while others still
hold the block, its share is no longer counted until the block is freed (the consumers of a stage
usually drop their slices together). The columns that an operator reuses in a new chunk (a
projection of input columns into its output) are no longer attached to the count.

**Bound in bytes and remote consumers.** The bound of `batch_exchange_buffer_max_mb` covers the time
spent in the channels only: a slice releases its room when it leaves them, never later, since an
operator that keeps a slice must not block the producer that it waits for. A serialized chunk that
waits in the `GetData` stream of a remote consumer (`receiver_channel_size`, 1000 responses) is
counted for its size and keeps the room of its chunk until gRPC takes it.

**Compact mode (`batch_compact_shuffle_output`, default false).** The hash shuffle appends the rows
of each output to a chunk builder of its own and sends full chunks: no chunk is pinned by the
slowest consumer, consumers get full chunks, and the count is exact. Cost: one copy of each row,
and up to one partial chunk per output gathered in the producer (not counted). Optional and off by default: sharing the block is the common case. The visibilities
of the outputs are now computed in one pass over the rows instead of one pass per output, in both
modes.

**Bound in bytes (`batch_exchange_buffer_max_mb`, default 0 = none).** The output channels of a task
hold at most this many bytes, on top of their bound in chunks: a producer whose consumers are slow
waits earlier when its rows are wide. A chunk larger than the whole bound waits for the buffer to
be empty. The bound is per task and shared by its outputs: like the bound in chunks, it can only
block a producer whose consumers do not read.

**Not counted yet.** The rows gathered by the compact mode, the root stage channel of the frontend
(`root_stage_channel_size`), the buffers of tonic and HTTP/2.

**How much a producer pins.** A producer sends the slices of each block to its `Q` output queues in
turn (`HashShuffleSender::send_chunk`, empty slices skipped) and blocks as soon as one queue is
full (`slots` = `output_channel_size` = 64). The blocks that it keeps alive are those between the
oldest slice still queued (in the queue of the slowest consumer) and the block being sent: at most
`slots + 1` blocks when every block has rows for every output, which is the normal case with a
hash distribution and chunks of 1024 rows, whatever `Q` is. The local exchange memory of a
producer is then about `(slots + 1) x chunk bytes`, and of an exchange of `P` producers about
`P x (slots + 1) x 1024 x W` for rows of width `W`: not `Q` times more, since the `Q` outputs
share each block. Exception: with a skewed distribution, an output that gets rows from only a
fraction `f` of the blocks holds 64 queued slices spanning about `64 / f` blocks, and the pinned
window grows up to that, bounded by the blocking of the producer on its other queues.

On the gRPC path (consumers on other nodes), each slice is compacted when it is serialized, and
each `GetData` stream buffers up to `receiver_channel_size` (1000) messages of about `1024 / Q`
rows: up to about `1000 x 1024 x W` per producer over its `Q` streams, plus the window of 64
slots, again independent of `Q`, and much larger than the local window. The byte bound
`batch_exchange_buffer_max_mb` is what limits it: a serialized chunk keeps the room of its slice
in the bound until gRPC takes it.

**Choosing the parallelism of a stage from its exchanges (design only).** The frontend already
lowers the parallelism until the reserved memory of the spillable operators fits the limit of the
query (`batch_limits.rs`). The same loop could add the exchanges: choose the largest `P` such that

    reserved operators
      + sum over local exchanges of P x (slots + 1) x 1024 x W
      + sum over remote exchanges of P x min(B, 1000 x 1024 x W)
      <= query limit

with `B` the byte bound (no bound: `1000 x 1024 x W`), and `W` taken from the cardinality feedback
when it has observed the sub-plan (bytes per row are not recorded yet: they would be added to the
feedback store next to the row counts), else from the schema (fixed-size types exact,
variable-size types at an assumed average). Gain: wide-row exchanges get a lower parallelism
instead of filling the node. Risk: a wrong width estimate lowers the parallelism of a query that
would have fit; the rule must only ever lower the parallelism chosen today, never raise it.

## 8. Top-n per group without order (implemented)

**Problem.** `SELECT DISTINCT ON (k) ...` without `ORDER BY` is planned as a top-n per group with
`order: [], limit: 1, group_key: [k]`. The executor kept a heap per group until its input ended,
then emitted the heaps: over wide rows (a `UNION ALL` of aggregations with large `jsonb` values)
it held one whole row per group, could not spill, and blocked a `LIMIT` above it until the whole
input was read.

**Mechanism (unconditional).** Without order, `WITH TIES` and offset, the rows of a group are all
equal for the heap, and a full heap never replaces a row with an equal one: the heaps kept the
first `limit` rows of each group in input order. The executor now emits these rows as they
arrive: for each input chunk it marks the visible rows whose group has emitted fewer than `limit`
rows (a count per group key, needed for `limit` > 1), and sends the chunk with that visibility
(copied out when fewer than half of its rows are kept). It only keeps the group keys, counted in
its memory (the table and the bytes of keys of variable size), and takes that memory from its
query after each chunk as before. Same rows as the heaps, in a different output order, which a top-n per group
does not guarantee anyway. A `LIMIT` above it stops it after its first rows.

**Exchanges with several consumers.** A top-n per group that emits early lets the per-task
`LIMIT` that the planner puts above it end its task before its input ends. That task drops its
end of the hash exchange that feeds it, while the other tasks of its stage still read the same
producers. A producer used to stop as soon as one of its outputs was closed (`SenderError`): the
other consumers then never got the rest of their rows nor the end of their input, and the query
hung (seen in the differential test). The hash, consistent hash and broadcast senders now skip
the outputs whose consumer stopped and keep feeding the others; a producer stops only when every
consumer stopped (`all_outputs_closed` in `hash_shuffle_channel.rs`). The same hang could happen
before with any operator that streams under a per-task limit (a projection or a hash join probe
above an exchange), when the sequential exchange of the limit read a starved task first.

**Planner (`batch_streaming_unordered_group_topn`, default off).** In `LogicalTopN::to_batch`,
the order columns that belong to the group key are dropped from the order of a top-n per group:
they are equal within a group, so ordering by them only orders peers. `DISTINCT ON (k) ... ORDER
BY k` and `row_number() OVER (PARTITION BY k ORDER BY k) <= n` (with `batch_over_window_to_topn`)
become unordered and run as above. The only difference is which row of a group is returned among
rows that are equal for the group key but differ in their sort encoding; SQL leaves that choice
open (peers), and a query that depends on it is already nondeterministic across parallelisms.
Streaming plans are not changed.

**Gain.** Memory from one row per group (plus the heap) to one key per group. On a synthetic case
(the executor unit test `test_unordered_group_top_n_memory_compared_with_heaps`: 20 000 rows of
about 2 KB, 5 000 groups, limit 1) the heaps hold more than 10 MB when the input ends, the
unordered executor less than a fifth of that at any time (its hash table of integer keys).

## 9. One victim when every query waits (implemented)

**Problem.** An operator that cannot spill and finds no memory waits for other queries. When every
active query of the node had an operator waiting (`active_queries <= blocked_queries`), each
waiting operator concluded that nobody could release memory and failed. The check is made by
every waiting operator on its own: when the last running query ends, all the waiting operators are
woken at once and all of them see every query blocked; and a query with two waiting operators
stays blocked after the first one fails. All the queries failed at the same instant, although the
failure of one of them would have released memory for the others.

**Mechanism.** Queries are numbered when they are admitted (`MemoryBudget::activate`). When an
operator finds every active query blocked, and no waiting operator may still get memory from the
spillable operators of its own query (`spilling_waiters == 0`, `batch_spill_on_memory_wait`), one
query is chosen: the youngest blocked one (highest admission number). Its operators fail with
`MemoryWaitVictim`, whose message says that it was chosen to fail so that the others can proceed;
any later operator of that query that needs memory fails at once. The other operators keep
waiting, for the memory that the victim releases when its tasks end. If they are still all blocked
then, a new victim is chosen. A query alone on the node fails as before (`NoMemoryLeft`): no other
query can release memory. The overflow wait limit (`overflow_memory_wait_secs`) still bounds every
wait.

**Why the youngest.** It has done the least work, so failing it wastes the least. The oldest query
is never chosen while another blocked query exists, so each round lets at least the oldest one
progress, and no query is starved by repeated choices. Choosing by memory held was rejected: the
counts are incomplete (section 2), a query holding little memory would not unblock the others and
would only lead to more victims, and a query holding much memory is usually the one that worked
longest.

**Also changed.** While an operator of any query waits for its own spillable operators (the grace
period of `batch_spill_on_memory_wait`), no other operator fails for lack of a releasing query:
the spilling query may get its memory, finish and release it. Before, the other operators failed
at once.

**Retrying the victim (design only).** The frontend could retry a query once when it failed with
`MemoryWaitVictim`: the error is only raised when other queries were running, so a retry after
they end, or with an exclusive admission (wait until no other query is active on the nodes of the
query), would run it alone. It needs a session variable, an admission mode in `QueryMemory::admit`
that waits for `active_queries == 0`, and care for queries that already sent rows to the client
(only retry when nothing was sent). Not implemented.

## 10. Spilling top-n per group (`batch_spill_group_topn`, implemented)

**Problem.** A top-n per group with an order holds up to `limit + offset` rows per group until its
input ends, and could not spill: with many groups it fails, and `batch_spill_on_memory_wait` finds
nothing to ask of it.

**Mechanism.** With the variable, the frontend marks the plan node (`GroupTopNNode.spill`, shown
as `spill: true` in `EXPLAIN`) unless it is unordered (section 8), and counts it as a spillable
operator of the query (`spillable_operator_instances`): the query reserves its part of the pool.
On the compute node the executor counts its heaps in a meter of its own and, after each input
chunk, charges what they hold to a spillable operator context (`spillable_operator_context`,
under the spill gate). When the context refuses more (the pool of the query is short, or an
operator that cannot spill asked the spillable operators to spill), the executor writes the rows
of its heaps (all of them, those of the offset included) and then the rest of its input to 20
partitions by a hash of the group key (`SpillOp`, one file per partition), releases its memory,
and processes the partitions one by one with a new executor each. A partition holds whole
groups; the top-n per group of the kept rows and the remaining rows of a group is the top-n of
the group, since a heap only drops rows that rank after `limit + offset` rows (or after the ties
of the last one) of its group. A partition that does not fit either is partitioned again with
another hash seed, up to three times; beyond, the rows of a group are kept in memory counted
beyond the limit (a single group whose rows do not fit cannot be split). It does not spill when
its heaps hold less than 1 MB, or when spilling is disabled on the node (`enable_spill`).

**`batch_over_window_to_topn` and large groups.** With this variable, the top-n per group that
replaces a window no longer holds its heaps in memory without bound: it spills like the sort that
it replaces. The limit of 10 rows per group of the batch rule (`BATCH_MAX_TOP_N_ROWS_PER_GROUP`)
was set because the top-n could not spill; with `batch_spill_group_topn` that reason is gone and
the limit could be raised (not done: it would change existing plans). `rank()` (ties) stays
excluded: a group with many ties is one unsplittable group.

**Cost.** Disk writes of the kept rows and the remaining input when memory is short, and the
reading back. Default off.

## 11. Phased start of the stages (`batch_phased_stages`, implemented)

**Problem.** The scheduler starts every stage as soon as its children have created their tasks.
In a query with many stages, every scan runs at once (each holding its decoded blocks, section 2)
and the producers of the probe side of each hash join fill their output channels (section 7)
while the join still reads its build side: memory outside the operators grows with the number of
open stages, not with what the query needs at a given time.

**Mechanism** (`scheduler/distributed/phased_stages.rs`, `QueryRunner::run_phased`). A hash join
reads its build input (right) to the end before it reads its probe input (left); a nested loop
join buffers its left input before it streams its right one. For each such join of a stage
whose build side reads child stages, the stages read by its probe side, and every stage below
them, wait until the stages of the build side have finished. The stage of the join itself starts
as before: the workers of the tasks of its deferred children are chosen in advance
(`StageExecution::preassign_workers`, the same choice as when scheduling them), so its exchanges
know where to read. Once a build stage has finished, the join has read (nearly) all its build
input; the deferred stages are then created on their workers, and a consumer that asks for the
output of a task not created yet waits for it on the compute node (`BatchManager::wait_for_task`,
at most `MISSING_TASK_WAIT` = 120 s). Only the sources of a deferred stage wait: the frontend
sets `ExchangeSource.wait_for_producer` on the exchange sources whose task had its worker chosen
in advance, the consumer forwards it in `GetDataRequest.wait_for_producer`, and the producer node
(or the local exchange path) waits only when it is set. Any other missing task, such as a
cancelled one, fails at once as before, with or without the variable.

Example: `SELECT .. FROM f JOIN d1 ON .. JOIN d2 ON ..` planned as two hash joins in one stage
(probe `f`, builds `d1` and `d2`): `d2` starts first, `d1` once `d2` has finished, `f` once both
have finished. The scan of `f` and its exchange buffers no longer overlap the builds.

**No deadlock.**
- A stage only waits for stages that feed the build side of a join of one of its ancestors:
  never for an ancestor or a descendant of its own. A stage in the wait set of another has a
  strictly smaller wait set: the waits form no cycle.
- A build stage finishes once its consumer has read all its output, which needs nothing from
  the deferred side. That holds only if every operator between the join and the build exchanges
  reads its inputs to the end (project, filter, aggregations, sort, top-n, hash join, union...);
  a `LIMIT` or a limited distinct on the build side may stop reading, so such a join is left
  alone.
- Operators that read several inputs at the same time get them together: a deferred subtree
  starts as a whole (a union on the probe side starts all its inputs together), a merge sort
  exchange reads one child stage, and only hash and nested loop joins defer anything. Batch has
  no sort-merge join.

**Stages that nobody reads any more.** With the variable, a stage whose consumers have all
finished is stopped (its tasks cancelled), and recursively below it, instead of being waited for:
a satisfied `LIMIT`, or the root stage that ended. Before, such a producer whose output was never
taken (a consumer that ended before asking for it) blocked on its full channel, and the query
waited for it until its timeout. The cardinality feedback ignores the counts of stopped stages
(their counts are incomplete).

**Not done: a bound on the number of running stages.** A plain bound would delay inputs that a
consumer reads together (a union polls all its inputs, a nested loop or hash join needs its
build side): the consumer would wait for a task that the bound holds back. The dependency order
above already bounds what runs at once for join trees; a bound for union branches would need
their consumer to read them one after another.

**Cost.** Less pipelining: the probe side of each join starts only after its build side. The
latency of a query grows by the time of its build sides when its probe scans are the slower
part; queries whose builds are small are hardly affected. One more round of task creations per
phase (a few milliseconds). Default off.

## 12. Admission by estimate (`batch_admission_by_estimate`, implemented)

**Problem.** Admission reserves the pool of the spillable operators of a query (section 1); a
query without spillable operator reserves nothing. Three queries with wide rows and many stages
are admitted together and then hold several times the budget in exchange buffers and scans,
which are counted (section 7) only once allocated.

**Mechanism** (`scheduler/admission_estimate.rs`). The frontend estimates, from the plan, what
the query holds beyond its operators:

    sum over non-root stages of  tasks x min(B, (output_channel_size + 1) x chunk_size x W)
    + number of table scans x 256 vnodes x 2 levels x 64 KB

with `W` the width of a row of the output of the stage from its schema (fixed-size types exact,
`varchar` 36 bytes, `jsonb` 260 bytes, nested types 128 bytes, plus one byte per column) and `B`
the bound `batch_exchange_buffer_max_mb` when set. Below 256 MB nothing is reserved, so small and
narrow queries are not affected; above, the estimate is sent to every compute node in the
admission request (`AdmitQueryRequest.extra_reservation_bytes`). The node reserves it on top of
the pool, at most the limit of a query, the whole reservation at most its usable memory, and
admits queries in arrival order as before: a query whose estimate does not fit beside the
running ones waits. A query without spillable operator now goes through admission when its
estimate is reserved.

**Conservative.** Every buffer is assumed full at once and the estimate is not divided between
the nodes (like the pool of the operators). With `batch_phased_stages`, the deferred stages do
not fill their buffers while the builds run, so the estimate is higher than the real peak. The
widths of the schema are guesses; the cardinality feedback does not record bytes per row yet.
The parallelism is not lowered from the estimate (the loop of `batch_limits.rs` only counts
the operators): reserving delays queries instead of slowing each of them.

**Cost.** Queries with wide rows wait for each other instead of running together: higher latency
under concurrency, fewer memory failures. Default off.

## 13. Storage reads of batch scans (implemented)

**Where the memory is.** A batch table scan (`RowSeqScanExecutor`, `BatchTable::iter_with_encoded_key_range`)
opens one storage iterator per vnode of its task, all at once when the order of the keys is not
needed (`flatten_unordered`), and merges them when it is. Each vnode iterator holds one SST
iterator per overlapping SST (L0) or level (a concat iterator over the SSTs of a level), and each
SST iterator holds its current block and, with prefetch on (full scans without a limit), the
blocks it read ahead: up to `max_prefetch_block_number` (16) blocks, read in one request
(`SstableStore::prefetch_blocks`, `PrefetchBlockStream`), decoded at once. The blocks are those of
the block cache (`CachePolicy::Fill(Hint::Low)` for unbounded scans) or owned copies. Until now
nothing of this was counted in the memory of the query; the node-wide prefetch cap
(`prefetch_buffer_capacity_mb`) counted the compressed size of the request for as long as the
stream lived, while the decoded blocks were held (zstd on JSON: 3 to 8 times more); and blocks
evicted from the block cache while an iterator holds them were counted nowhere.

**What is counted now (always on, pure accounting).**

- Each scan gets a memory context, child of the context of its query (`ScanReadMemory`,
  `src/storage/src/hummock/scan_memory.rs`), passed to storage through `ReadOptions::scan_memory`
  and from there to the SST iterators (`SstableIteratorReadOptions::scan_memory`).
- Each SST iterator charges its current block (`Block::capacity`, the decoded size) and the
  decoded size of the blocks its prefetch stream still holds (`BlockStream::buffered_bytes`). The
  charge is forced (the blocks are already read: like the exchange buffers, a query whose scans
  hold more leaves less room to its spillable operators, which then spill) and released when the
  iterator moves to another block, drops its stream, or is dropped. A block that the block cache
  also holds is charged all the same: the cache may evict it at any time while the iterator
  keeps it.
- The node-wide prefetch cap counts the decoded size of a request (sum of `uncompressed_size` of
  its blocks, at least the size read), and each block leaves the count when the iterator takes it
  from the stream instead of when the whole stream is dropped.
- Blocks that leave the block cache (eviction, replacement, removal) are counted, at their cache
  weight, until they are dropped (`Block::mark_left_cache` from the cache event listener, `Drop for
  Block`): the gauge `state_store_block_cache_evicted_held_bytes` shows the memory held by
  iterators (streaming and batch) and by the disk cache writer that the block cache no longer
  counts. Blocks that nobody holds are dropped right after their eviction and leave the count at
  once.
- A scan that held at least 8 MB of blocks at its peak, or that has one of the variables below
  set, writes one INFO line when it ends (`batch scan storage reads`: peak, held, prefetches
  given up, prefetched bytes released, the evicted-held gauge, its settings).

**What the scan can do about it (session variables, all off by default).** They travel in
`RowSeqScanNode` (fields 8 to 11), so they apply in the local and in the distributed mode.

- `batch_scan_prefetch_budget_mb` (0 = none): while the blocks held by the iterators of the scan
  exceed the budget, the SST iterators drop their prefetched blocks and read one block at a time
  (`SstableStore::get`). They prefetch again once the scan holds less.
- `batch_scan_prefetch_within_query_limit` (false): the same while the memory of the query, or
  the batch memory of the node, is over its limit (`MemoryContext::check_memory_usage`).
- `batch_scan_release_prefetch_after_ms` (0 = never): when the output of the task has been blocked
  for this long (its consumers do not read: the send to the output channels did not complete), the
  scans of the task drop their prefetched blocks and do not prefetch until the send completes. The
  task cannot run its scans while it waits, so the blocks are dropped from outside: each SST
  iterator keeps its prefetch stream, between two reads, in a slot registered with its scan
  (`PrefetchSlot`), and the task clears the slots (`TaskScanReads::hold_back`). An iterator that
  is in the middle of a read (waiting for object storage) holds its stream outside of the slot and
  keeps it until its next read. The delay avoids dropping and reading again the prefetched blocks
  each time a channel is full for a moment.
- `batch_scan_adaptive_vnode_iterators` (true since section 15): see section 15.
- `batch_scan_max_open_vnode_iterators` (0 = no fixed bound): a scan that does not need the order
  of the keys opens its vnode iterators lazily, at most this many at a time
  (`try_flatten_unordered`), the next one when one is exhausted. The blocks of a scan are then
  bounded by the bound times the levels times (1 + 16) blocks, instead of 256 times. Ordered
  scans still merge all their vnodes.

  A scan of a whole table reports the order of its primary key (`BatchSeqScan`: no scan range,
  or one), and is then sent as `ordered`: it merges all its vnodes, all open at once, even when
  nothing above uses the order. The first measurement on CI showed it: every full scan of the
  test was ordered and the bound changed nothing. So with the variable set, the frontend also
  marks the scans whose order no operator uses (`optimizer/batch_scan_order.rs`, last step of
  the batch plan, local and distributed): a scan is marked when every path from the root to it
  goes through a hash join, a union, a hash or simple aggregation without `ORDER BY` in its calls, a sort,
  a top-n or an exchange that does not merge sorted inputs, with only projections and filters in
  between; every other operator (limit, sort aggregation, merge-sort exchange, window functions,
  lookup join...) is assumed to use the order of its input. A marked scan is sent unordered: it
  reads its vnodes in any order (a few at a time with the bound), without the merge.

**Measured on CI** (`e2e_test/batch/scan_read_memory.slt`, single node, debug build, 30 000 rows
of about 3 KB of JSON flushed into L0, four tasks per scan; peaks of the blocks held by one scan
of one task, from the log lines):

| Settings | Median peak | Largest peak |
|---|---|---|
| no change of the reads (`batch_scan_prefetch_within_query_limit` or `batch_scan_release_prefetch_after_ms` alone, which did not act; without variables only peaks of 8 MB or more are logged) | 9.7 MB | 12.5 MB |
| `batch_scan_max_open_vnode_iterators = 8` | 1.57 MB | 12.5 MB (ordered scans) |
| `batch_scan_max_open_vnode_iterators = 1` | 0.20 MB | 12.5 MB (ordered scans) |
| all four variables (bound 4, budget 1 MB) | 0.78 MB | 12.5 MB (ordered scans) |
| `batch_scan_prefetch_budget_mb = 1` alone | 9.7 MB | 12.5 MB |

The peak of a full scan is mostly the current block of each SST iterator of each open vnode
(one per L0 SST and per level): only fewer open vnode iterators reduce it. The prefetch budget
turns prefetches into single block reads (39 270 times over the test) but does not lower the
peak here, since the prefetch window of a vnode is small (its blocks in one SST); it matters with
larger vnodes. The scans that keep the largest peak are the ordered ones (`ORDER BY` the key with
a limit, a grouping on the key): they merge all their vnodes. The release of prefetched blocks on
held back output did not trigger in this test (no consumer blocked a task for 1 ms while it had
prefetched blocks), and no block was evicted while held (large block cache). All results were
identical with the variables off and on.

**Costs and risks.**

- Counting: queries whose scans hold a lot of blocks now count them: their spillable operators
  spill earlier, and operators that cannot spill may wait for memory, or fail, where they did not
  before (the memory was there, just not counted). This is the purpose, but a node whose batch
  budget was sized on the old counts may need more batch memory. The cost of the counting itself is
  a few atomic operations per block read.
- Prefetch cap on decoded sizes: with compressible rows the cap is reached several times sooner,
  so the node prefetches less (streaming backfills included); single block reads are slower on
  object storage. Raise `prefetch_buffer_capacity_mb` to keep the old decoded volume.
- Fewer open vnode iterators: less parallelism in reads; a scan over many small vnodes opens them
  one after another (each open reads the first block of each SST). With prefetch on, each open
  iterator still streams its blocks. How many open iterators keep the throughput depends on the
  latency of the store and was not measured; with high-latency object storage and no prefetch a
  scan with few open iterators becomes latency bound.
- No prefetch over the budget, or while held back: blocks are read one request each; dropping the
  prefetched blocks of a held-back scan may mean reading them again when the output moves (they may
  still be in the block cache).
- The released prefetch only frees memory if nothing else holds the blocks (the block cache may
  keep them, counted there).

**Not done.** The inner side of lookup joins and the other storage readers of batch (log scans,
point gets) do not pass a scan memory: they read few blocks at a time. The per-query share used
by `batch_scan_prefetch_within_query_limit` is the limit of the query; a finer share per scan
(the limit divided by the number of scans of the query) would need the number of scans of the
query, which the compute node does not know.

## 14. What a running query really holds, measured (November 2026)

**Observation.** On a node running streaming jobs, the process grew by up to about 39 GB while three
heavy batch queries ran (data tests over deep stacks of views: dozens of full scans of tables with
wide JSON columns, top-1 per key, hash joins, about 50 exchanges per query), while the budget
reported about 10.7 GB taken. The budget only knew the reservations (section 1).

**Reproduction** (`scripts/batch_memory/`, run on hosted runners): a single node with 8 GB in total
(batch memory 934 MB, usable 840 MB, a query limit of 252 MB), synthetic tables of rows of about 1.2
KB of JSON, views that deduplicate them (top-1 per key over a union of three scans), outer and anti
joins, and four concurrent sessions running data tests over them (`select key ... group by key
having count(*) > 1`) at a parallelism of 16. The process RSS, the jemalloc statistics and the batch
memory counted by the node (`compute_batch_total_mem`) are sampled every second, the budget and what
each query counts by kind every two seconds (a diagnostic journal of a scratch build), and jemalloc
heap profiles are dumped while the queries run.

| Measured, defaults (4 sessions) | MB |
|---|---|
| Budget taken (reservations) | 820 |
| Peak RSS above the idle node | 4 000 to 5 200 |
| Counted by the node at its peak | 2 500 to 3 700 |
| of which the storage reads of scans (current and prefetched decoded blocks) | 2 100 to 3 600 |
| of which the exchange buffers | 30 to 300 |
| of which the operators (spillable and not) | 2 to 40 |
| RSS above idle minus counted, median / 95th percentile over the run | 1 430 / 2 190 |

The queries reserved their whole limit and used almost none of it in their operators; what they held
was the blocks read by their scans and their exchange buffers, both counted (sections 7 and 13) but
as forced counts beyond the reservations, so the budget never saw them, nothing made the holders
release them, and new queries kept being admitted.

One variable at a time (same workload, 4 sessions; RSS above idle, median / peak):

| Variable | RSS above idle | Counted, 95th percentile |
|---|---|---|
| none | 2 016 / 4 513 | 1 798 |
| `batch_scan_max_open_vnode_iterators = 8` | 745 / 2 116 | 896 |
| `batch_scan_prefetch_within_query_limit` | 1 325 / 3 276 | 2 009 |
| `batch_exchange_buffer_max_mb = 8`, `batch_compact_shuffle_output` | 1 119 / 3 272 | 1 550 |
| `batch_phased_stages` | 786 / 2 553 | 813 |
| all of the above and `batch_spill_group_topn`, `batch_spill_on_memory_wait` | 467 / 2 110 | 366 |

In this reproduction the scans of small tables right after loading hold mostly the current block of
many SST iterators (one per L0 SST per open vnode), so fewer open vnode iterators is what helps; on
large compacted tables each SST iterator also holds up to 16 prefetched blocks, which is what
`batch_scan_prefetch_within_query_limit` releases.

**What remains uncounted.** The heap profiles at the peaks attribute the live allocations that no
context counts to the JSON arrays being built by scans and by chunk builders (about 400 to 600 MB
across the tasks of the four queries) and, with the local file system object store of a single node
only, to the 2 MiB read buffer of the `opendal` file reader: every read reserves 2 MiB and the
returned bytes share that allocation, so a block decoded without copy (uncompressed) keeps the whole
buffer allocated. jemalloc then reports tens of gigabytes allocated while the RSS is a few gigabytes
(untouched pages), which also misleads the memory manager of the node (it reads the jemalloc
statistics). Deployments on S3 or Azure Blob read through HTTP and are not affected. The
measurements above come from the file system backend (Azurite, tried as an Azure Blob stand-in,
refused connections under this load); the RSS is not inflated like the jemalloc statistics, and the
attribution above leaves these buffers out. After the queries, the RSS of the node stays 1 to 1.3 GB
above its first idle level: memory that jemalloc keeps (dirty and muzzy pages, about ten seconds of
decay by default) and caches that warmed up (meta cache, block cache up to its capacity), not batch
memory still in use (the counted memory is back to zero).

**Changes.**

1. *The budget takes what queries count beyond their reservations*
   (`MemoryBudget::counted_beyond_reservations_mb`). A query waiting to start sees as taken, on
   top of the reservations, what every query counts in its context beyond its own reservation:
   its exchange buffers, the blocks of its scans, and the memory its operators that cannot spill
   take from the pool of a query that reserved nothing (a query without spillable operator
   reserves nothing, yet its pool is its whole limit). An operator taking memory beyond the pool
   of its query sees what the other queries count beyond theirs (not its own query: its exchange
   buffers fill because the operator does not read while it waits). The waits check it every
   second; the logs of the waits show it (`counted_beyond_reservations_mb`). It bounds what the
   node admits, not what the queries already running hold: in the reproduction, four sessions
   whose queries were admitted together peaked as high with it as without; the running queries
   are bounded by 2 and 3.
2. *One chunk in the channels of a task while its query is over its limit* (`OutputBuffer::hold`).
   The output channels of a task hold up to `output_channel_size` chunks per output, counted but
   never refused. While the query (or the node) is over its limit, a task sends its next chunk only
   once its channels are empty: like a channel of one slot, this never blocks a producer whose
   consumers read. Exchange memory in the reproduction: from 285 MB to 53 MB at most.
3. *Scans stop prefetching while their query is over its limit, by default*
   (`batch_scan_prefetch_within_query_limit` now defaults to true).

**Still outside the budget, and what to leave for it.**

- The current block of every open SST iterator of a scan: counted, but only bounded by the number
  of open vnode iterators, which needs the order of the scan to be unused
  (`batch_scan_max_open_vnode_iterators`, off by default because it changes the order in which a
  scan without `ORDER BY` returns its rows). For workloads of many full scans of wide tables
  (data tests, exports), setting it (4 to 8) for those sessions is the most effective bound
  measured. A query whose scans hold more than its limit still runs: the bound is on what it asks
  next, not on what it already holds.
- Arrays being built and expression temporaries: per task, a few chunks; with many stages and a
  high parallelism, a few hundred megabytes per heavy query. Not counted.
- The block cache filled by batch scans (`Fill(Hint::Low)`): part of the storage memory of the
  node, bounded by its capacity, not batch memory. Page cache does not count in the RSS.
- Memory freed but kept by jemalloc for a few seconds.

In the reproduction, what no context counts was of the same order as what is counted (median
1.4 GB beside 0.6 GB counted, 2.2 GB beside 1.8 GB at the 95th percentile), and mostly followed
the scans (fewer open vnode iterators lowered both). The margin between the usable batch memory
and the batch memory of the node (`memory_usable_ratio`, 10 % by default) does not cover it: a
node that runs heavy concurrent batch queries next to streaming should plan for about twice its
batch memory (`total_mb`) in the RSS above streaming, or lower `memory_usable_ratio` (0.5 leaves
room for an uncounted part as large as the counted one), and bound the scans of the heaviest
sessions with `batch_scan_max_open_vnode_iterators`.

(Section 15 supersedes this advice: with its defaults, the same reproduction stays within 1.5
times the batch memory limit.)

## 15. Closing the gap by default (November 2026)

**Goal.** With default settings, a heavy concurrent batch load keeps the RSS of the process above
its baseline within the batch memory limit of the node plus a stated tolerance. The check of the
reproduction (`scripts/batch_memory/analyze.py`, `CHECK_EXPERIMENT`) fails when the peak RSS above
the idle node exceeds the batch memory limit (`batch_mem_limit`, 934 MB on the 8 GB node of the
reproduction) by more than 50%.

**Measurement.** Same workload as section 14 (four sessions of data tests, parallelism 16), with
three changes to make it representative and comparable:

- One experiment per runner, each on a fresh node, so that no experiment inherits the caches and
  the allocator state of the previous one (in section 14 the idle level rose from 1.0 to 2.4 GB
  across the experiments of one node, and later experiments looked better than they were).
- A warm-up: each query runs once alone before the measurement, and the idle level is taken
  after it. A node that has been running has its block and meta caches full; their filling is
  storage memory, bounded by their capacities (516 MB of block cache here), not batch memory. The
  summary also gives the peak above the cold node, which is 30 to 230 MB higher.
- No heap sampling (it costs memory of its own), except in one profiled run per round, and an
  object store behind HTTP: MinIO built from source (its binaries and images are no longer
  published), like Azure Blob or S3 a response buffer of the size read per request. The local
  file system backend of a single node reserves 2 MiB per read (section 14); results on it are
  given too. rclone (`serve s3`) and Azurite failed under this load (read timeouts, a crash of
  the server).

Runs on GitHub-hosted runners (4 vCPU, 16 GB, no swap), `ci-dev` builds; one sample per line
unless stated. RSS above the warm idle node, MB, and over the batch memory limit:

| Build (cumulative) | Store | Peak RSS above idle | x limit | Median / p95 | Counted max | Run |
|---|---|---|---|---|---|---|
| before (fixes A, C, D of section 14) | fs | 4 100 | 4.39 | 1 638 / 3 040 | 2 184 | 46331424851 |
| before | MinIO | 2 755, 2 822, 2 561 | 2.74 to 3.02 | 1 125 to 1 368 / 2 212 to 2 580 | 2 066 to 2 972 | 46338958147, 46346747764 |
| + adaptive vnode iterators | fs | 1 901 | 2.04 | 892 / 1 587 | 836 | 46331424851 |
| + count of the last chunk of scans | fs | 2 485, 1 956 | 2.09 to 2.66 | 936 to 942 / 1 666 to 1 759 | 900 | 46332396023 |
| + shuffles end the need of order | fs / MinIO | 2 107, 1 998 / 2 182 | 2.14 to 2.34 | 778 to 1 247 / 1 545 to 1 796 | 884 to 937 | 46338958147 |
| + bounded spill buffers, jemalloc purge | MinIO | 1 587, 1 512, 1 680, 1 351 | 1.45 to 1.80 | 739 to 841 / 1 257 to 1 406 | 919 to 962 | 46346747764 |
| same | fs | 1 440, 1 331 | 1.43, 1.54 | 573 to 662 / 1 167 to 1 302 | 883 to 915 | 46346747764 |
| + `memory_usable_ratio` 0.6 | MinIO | 1 590, 1 660, 1 260, 1 315, 1 122 | 1.20 to 1.78 | 569 to 652 / 905 to 1 073 | 540 to 620 | 46353317099 |
| same | fs | 1 351, 1 305 | 1.40, 1.45 | 454, 576 / 890, 1 020 | 524, 537 | 46353317099 |
| + in-flight prefetch counted (all defaults of this section) | MinIO | 1 439, 1 024, 1 062, 1 162, 1 153, 974, 1 113 | 1.04 to 1.54 | 453 to 549 / 717 to 911 | 553 to 593 | 46361300430 |
| same | fs | 1 269, 1 342 | 1.36, 1.44 | 476, 552 / 1 016, 1 031 | 530, 538 | 46361300430 |

With every default of this section, 8 of the 9 last runs pass the check at its default tolerance
(50%); the ninth peaked at 1.54 times the limit for one second. The 95th percentile of the RSS
above idle stays within 0.77 to 1.10 times the limit, the median within 0.5 to 0.6 times. A
check that must never fail on this workload needs a tolerance of 60%.

Variables tried on top, one at a time (before the last two rows of the table above unless stated):

| Variant | Store | Peak RSS above idle | Run |
|---|---|---|---|
| jemalloc purge (by `MALLOC_CONF`) | fs | 1 641, 1 437, 1 962, 1 558 | 46331424851, 46332396023, 46338958147 |
| jemalloc purge | MinIO | 1 756, 1 626 | 46338958147 |
| `memory_usable_ratio` 0.6 | fs | 1 552 | 46331424851 |
| jemalloc purge and `memory_usable_ratio` 0.6 | fs / MinIO | 1 301 / 1 273 | 46338958147 |
| `memory_usable_ratio` 0.7, with the bounded spill buffers and the purge | MinIO | 1 409, 1 349 | 46346747764 |
| `batch_scan_max_open_vnode_iterators = 4` on top of the adaptive iterators | fs | 2 099 | 46331424851 |
| the opt-in variables of section 14 (exchange bound, phased stages, spills) | fs | 2 085, 1 503 | 46331424851, 46332396023 |

The peak is the largest one-second sample of a run of ten minutes and varies by 300 to 500 MB
between identical runs: decisions were taken on several samples, never on one.

**What changed, and why.**

1. *Scans whose order is unused open their vnode iterators while the memory allows*
   (`batch_scan_adaptive_vnode_iterators`, default true). The frontend marks, by default now, the
   scans whose order no operator uses (`optimizer/batch_scan_order.rs`, section 13); such a scan
   opens its vnode iterators one after another and opens the next only while its query and the
   batch memory of the node are under their limits, keeping at least one open (no wait can block
   a scan forever). Without pressure it opens them all, as before; under pressure, the blocks it
   holds shrink as its open iterators finish. This took the counted memory from 2 to 3 GB down to
   the batch memory limit, and the RSS above idle from 4.1 to about 2 GB.

   Order. A marked scan returns its rows in any order. The rule of the pass, audited for this
   default: every operator not listed is assumed to use the order of its input (limit, sort
   aggregation, merging exchanges, window functions, group top-n, lookup join, spool, nested
   loop join...), so `ORDER BY` eliminated in favour of the order of a scan (a merging exchange
   or the root above the scan), sort-merge paths and `LIMIT` with or without `ORDER BY` keep
   ordered scans. Only hash joins, unions, sorts, top-n, aggregations whose calls are all
   order-insensitive (count, sum, min, max, avg, bit and bool aggregates; not `string_agg`,
   `array_agg`, `first_value`... nor any call with `ORDER BY`) and shuffling exchanges end the
   need of order. An exchange into a single task without merge (the root of a plain `SELECT`, the
   `sequential` exchange of a `LIMIT`) passes on the need of its parent, so a plain `SELECT` or a
   `LIMIT` without `ORDER BY` keeps returning each partition in key order, as before. What may
   change is the order of rows that SQL leaves undefined and that was already not stable across
   partitions: the output of hash joins and unions, ties of a sort or a top-n.

2. *A scan counts the last chunk it returned* (`ScanOutputCharge`), at its estimated size, until
   it returns the next one or ends: the arrays it builds meanwhile hold about as much. Forced, like
   its blocks; it makes the other mechanisms act sooner. Its effect alone is within the noise of
   the measurement.

3. *Spilling operators bound their partition buffers in bytes* (`SPILL_PARTITION_BUFFER_BYTES`, 8
   MB per operator). The profiled run attributed 1.2 GB of the 1.8 GB allocated by batch at its
   peak to the 40 chunk builders of spilling hash joins (one per partition and side, filled to
   1024 rows before being written): the more the memory is short, the more operators spill, and
   the more of these buffers exist. A builder now writes its rows once they exceed its share.
   Same for spilling hash aggregations and sorts.

4. *jemalloc purges dirty pages after one second, in a background thread* (the binary sets
   `malloc_conf` to `background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0`; `MALLOC_CONF`
   overrides it). Freed memory otherwise stays in the arena of the thread that freed it for ten
   seconds, and is only decayed when that arena is used again. With MinIO, RSS above idle and
   jemalloc allocated above idle now track each other at the peaks.

5. *`memory_usable_ratio` defaults to 0.6* (was 0.9): the counted memory reached the batch memory
   limit at the peaks (920 to 960 MB counted), while what no context counts (arrays being built,
   expression temporaries, allocator slack) was 300 to 400 MB at the median and 800 to 1 000 MB at
   the 95th percentile. With 60% usable, the per-query limit drops from 30% of 840 MB to 30% of
   560 MB and the counted peaks to about 550 to 650 MB.

6. *A batch scan counts its prefetch reads while they are in flight.* The profiled run after
   items 1 to 5 attributed 470 MB of a peak of 1.4 GB allocated to HTTP response bodies being
   read (`hyper`), and the remaining spikes above the tolerance lasted two to four seconds with
   1.2 GB allocated beside 100 to 300 MB counted. The SST iterator of a batch scan now charges the
   bytes it prefetches, as read (up to 16 blocks), from the request until the read returns; the
   decoded blocks are charged as before once they arrive.

**Throughput.** The speed of hosted runners varies by a factor of two (the same query alone, in
the warm-up, takes 14 to 17 s on some and 29 to 34 s on others), so durations are compared to
the warm-up of the same run. The mean duration of the 32 concurrent queries is 3.6 to 3.8 times
the mean duration of the queries alone in every run, before and after the changes (before: 70 to
71 s for 19 s alone; with all the defaults: 62 s for 17 s, 120 to 125 s for 33 to 34 s): the
defaults did not make the concurrent queries slower in this workload, and the queries alone did
not get slower either (14 to 17 s against 19 s before, on the fast runners). The reproduction does not measure streaming throughput: the purge of
jemalloc costs some page faults on a busy node (expected a few percent at most), and the lower
usable ratio makes heavy queries spill earlier.

**Risks.**

- Order: see item 1. A test or a client relying on the order of a hash join or a union without
  `ORDER BY` may see a different order; turn the variable off to get the merged scans back.
- A smaller usable share: queries that fitted in 30% of 90% of the batch memory now spill or
  wait sooner. Nodes sized on the old share can raise `memory_usable_ratio` back, at the cost of
  the margin.
- Adaptive iterators read with fewer concurrent requests under pressure; on high-latency storage
  a scan with one open iterator is latency bound while the memory is short.

**What is still not counted.** Expression temporaries and the arrays of operators other than
scans (a few chunks per task), the memory of the frontend and the scheduler, jemalloc metadata.
They are what the 40% margin is for.
