# A column determined by the group key kept a stale value (changes reordered across actors)

- **Kind**: upstream bug (stream aggregation, `internal_last_seen_value`). Found as a rare failure
  of the differential test `e2e_test/streaming/merge_set_operation_filters.slt` (the plan without
  the fork rule was the wrong one), then reproduced deterministically enough on CI.
- **Affected versions**: upstream `v3.1.2` and every fork build up to the fix. Nondeterministic:
  it depends on the order in which parallel actors deliver changes.

## Symptom

`AggGroupBySimplifyRule` (upstream) replaces a group key column that the other group key columns
determine with `internal_last_seen_value` (`GROUP BY pk, col` becomes `GROUP BY pk`); several fork
rules do the same. An `EXCEPT` with the key of the table in its output is planned as an anti join
shuffled by all the output columns, then a `DISTINCT` grouped by the key alone:

```sql
create table t (k int primary key, a int, b int);
insert into t values (1, 2, 1);           -- in both branches: not in the view
create materialized view m as
  select k, a from t where a > 1 except select k, a from t where b < 5;
insert into t values (1, 5, 6);           -- overwrites the row: now only in the first branch
select * from m;
-- wrong (sometimes): 1 2     correct: 1 5
```

```text
StreamHashAgg { group_key: [t.k], aggs: [internal_last_seen_value(t.a), count] }
└─StreamExchange { dist: HashShard(t.k) }
  └─StreamHashJoin { type: LeftAnti, predicate: t.k IS NOT DISTINCT FROM t.k AND t.a IS NOT DISTINCT FROM t.a }
    ├─StreamExchange { dist: HashShard(t.k, t.a) } ...
    └─StreamExchange { dist: HashShard(t.k, t.a) } ...
```

## Cause

The update of `(1, 2, 1)` to `(1, 5, 6)` is split by the shuffle on `(k, a)`: the delete of
`(1, 2)` goes to the join actor of `(1, 2)`, the insert of `(1, 5)` to another one. The actor of
`(1, 2)` also receives the delete of the right row `(1, 2)`; when it processes it first, the left
row loses its match and the actor emits `+(1, 2)`, then `-(1, 2)` when the left row goes. The
other actor emits `+(1, 5)`, which may reach the aggregation first: `+(1, 5)`, `+(1, 2)`,
`-(1, 2)`. `internal_last_seen_value` kept the last inserted value and ignored retractions, so the
group kept `2`, with a correct row count, until the next change of the group.

Every row of a group holds the same value of the determined column only at barriers (the
dependency comes from a key, which holds on consistent states). Between two barriers, rows of one
group with different values may coexist when they reach the aggregation through different
actors; nothing orders changes across stream keys (`(k, a)` is the stream key of the join
output). The result of the aggregate depended on that order.

## Fix

`internal_last_seen_value` keeps the value of the last barrier (`base`) and, for each value
(identical values only, see `row::datum_identical`), the net number of rows inserted since. At a
barrier every row of the group holds the current value `v`: the net count of `v` is positive when
the value changed or rows were added, and zero or negative for any other value. The result is the
value with a positive net count (the last inserted one if several, which only happens on an input
that is not consistent), and `base` otherwise. The state is still encoded as the value itself, so
the intermediate state tables of existing streaming jobs are read the same and their aggregations
are corrected on upgrade, without a new plan (a group that already holds a stale value is
corrected on its next insertion). Commit "fix(expr): make internal_last_seen_value independent of
the order of changes" on branch `proto/plan-reduction-setopfilters-flake`.

## Tests

- `e2e_test/streaming/last_seen_value_reordering.slt` (generator `.gen.py`): 2000 rows updated
  back and forth 25 times between `(2, 1)` and `(5, 6)`, the view compared with the batch query
  after each step; a control view of the same query without the shuffle (the plan of
  `streaming_merge_set_operation_filters`). Before the fix (GitHub run 46194678785, commit
  `f53f95e0df`), the view planned with the shuffle differed from the batch query after 24 of the
  50 steps (15958 differing rows in all, about 16% of the groups after each update to `(5, 6)`);
  the control view never did.
- Unit test `test_last_seen_value_out_of_order` in `src/expr/impl/src/aggregate/first_last_value.rs`.

## When `base` is set, and a second fix

`base` is not reset at every barrier. The hash aggregation keeps the `AggregateState` of a group
in memory across barriers (`flush_data` moves the dirty groups back to the LRU cache), so the net
counts keep accumulating from whatever `base` the state started with. `base` is set when a group
is created (`NULL`, no rows), decoded from the intermediate state table after a cache miss (the
value written by the last flush of the group), or reset when the row count of the group is zero
at a flush (`AggGroup::get_outputs`). This is correct as long as `base` is the value of the group
at a moment where the input was consistent (any earlier barrier, or an empty group): at the next
barrier every row holds the current value `v`, so the net count of `v` is positive or `v` is
`base`, and no other value has a positive net count. Checkpoint and non-checkpoint barriers are
handled the same way, and no reset at barriers is needed.

The exception was a flush in the middle of an epoch: a hash aggregation flushes its dirty groups
when they exceed `hash_agg_max_dirty_groups_heap_size` (64 MiB) in one epoch, and puts them back
into the LRU cache, from which the memory manager may evict them before the barrier. The
intermediate state is the value alone (the encoding must stay that of the value), so a group
evicted then is read back with the result of an inconsistent moment as its `base` and without
the net counts received since. Reproduced by the differential job `lastseen-evict` (the
reordering test on a node that flushes after every chunk and evicts every cache entry,
`.github/proto-node-configs/agg-mid-epoch-eviction.toml`): with the first fix only, the view
differed from the batch query after 24 of the 50 steps (12432 differing rows; GitHub run
46199043743, branch `proto/plan-reduction-lastseen-selbar`).

Fix: a hash aggregation that has an `internal_last_seen_value` call keeps its dirty groups until
the barrier (`max_dirty_groups_heap_size = usize::MAX` in `HashAggExecutor::new`). Cost: the
dirty groups of such an aggregation are no longer bounded within an epoch (the behavior before the
upstream threshold existed); they are bounded by the number of groups changed in one epoch. That
cost turned out to be a node killed in a long epoch: see the third change below, which replaces
this rule by a weaker one.
Commit "fix(stream): keep the dirty groups of internal_last_seen_value until the barrier" on
branch `proto/plan-reduction-lastseen-evictfix`: `lastseen-evict` passes (GitHub run
46199093580).

## Third change: the dirty groups are bounded again

The second fix removed the bound on the dirty groups of these aggregations within an epoch. In a
long epoch (the input keeps arriving and no barrier does, for instance the backfill of a new job
behind an upstream that is blocked) the dirty groups, which the memory manager cannot evict, grew
until the node was killed: first seen on the image `rc10` (GitHub run 46605433874), then with
the commit before this change in a container limited to 3000 MiB, killed after 25 minutes with
788 000 dirty groups and 1376 MiB of aggregation state in its last heap profile (job
`ep-base-lsv`, run 46689144370).

What the first fix needs is weaker than "nothing is written before the barrier". Call a group
uniform when its rows all hold one value of the column, or it has no row. The state in memory
(`base`, net counts) is right at a barrier as long as `base` is the value of a past uniform moment
and the net counts hold every change since. The encoded state is the result alone, and decoding
it gives that result as `base` with no net count: this keeps the property exactly when the group
is uniform at the moment of the encoding. So a group may be written, evicted and read back in the
middle of an epoch if, and only if, it is uniform when it is written. The second fix guaranteed
it by writing nothing before the barrier.

Uniformity is decided from the state and the row count of the group, without any assumption on
the order of the changes: with `n` rows at the base moment, the rows now are `n` times `base` plus
the net counts, and `n` is the row count minus the sum of the net counts. The group is uniform
when the net counts only concern `base`, or `base` and one other value whose net count is the row
count (`LastSeenState::is_uniform`, exposed as `AggregateFunction::encodes_state_exactly`, which
is `true` for every other function).

Change: the threshold `hash_agg_max_dirty_groups_heap_size` applies to these aggregations again.
A flush before the barrier leaves dirty, in memory, with nothing written or emitted, the groups
that are not uniform; the others are flushed as in any other aggregation, and may be evicted.
The groups left dirty are flushed by a later flush once they are uniform, or at the barrier.
After a flush that left groups dirty, the next one waits until the dirty groups have at least
doubled. On the sequence of the symptom (`+(1, 5)`, `+(1, 2)`, `-(1, 2)`, `-(1, 2)` on a group
holding 2) the group stays dirty through the first three changes and can be written, with 5,
after the fourth.

Nothing new is stored: the format of the intermediate state table, the plans and the recovery
are unchanged (what a checkpoint commits for a group is the value of a barrier flush, or of a
uniform moment with no later change in the epoch), and the aggregations of existing streaming
jobs get the bound on upgrade. Selective barriers change nothing to it: a fragment that receives
data in an epoch receives the barrier that closes it. Commits "feat(expr): tell when the state
of internal_last_seen_value is encoded exactly" and "fix(stream): bound the dirty groups of
internal_last_seen_value before the barrier" on branch `work/last-seen-value-dirty-groups-bound`.

### Where the old behaviour remains

- **Groups that stay non-uniform within one long epoch remain in memory until the barrier.**
  What bounds them: when the changes of one update reach the aggregation through the actors of
  one upstream fragment, the groups in flight are those whose changes sit in the exchange
  buffers of these actors (`exchange_initial_permits`, 2048 rows per channel). What does not:
  a plan in which many groups receive one half of their changes long before the other half in
  the same epoch, for instance through two branches one of which only emits at its own flush;
  and a column that is not identical in every row of a group at the barriers either (two
  representations of equal values). These groups are held as after the second fix, and the
  dirty groups may reach twice their size plus the threshold before the next flush. A hard bound
  needs the net counts in the intermediate state, that is a new state format for new jobs.
- An aggregation where `internal_last_seen_value` and the row count call may not see the same
  rows keeps all its dirty groups until the barrier: a filter or `DISTINCT` on either call, a
  row count call that is not a plain `count(*)` (the global phase of a two-phase aggregation),
  and an aggregation that emits on window close. No planner rule produces these forms today
  (none among the 473 calls of the planner test outputs); the executor checks them because a
  persisted plan may come from any build (`flush_before_barrier` in `hash_agg.rs`).
- To watch: `stream_agg_pinned_dirty_groups_heap_size` and `stream_agg_pinned_dirty_groups_count`
  (per actor: what the last flush before the barrier had to leave in memory, 0 after each
  barrier), next to `stream_agg_dirty_groups_heap_size`, which stays near the threshold when the
  bound works and grows through an epoch when it does not. The warning "dirty groups over the
  threshold stay in memory until the barrier" is logged at most once a minute when the groups
  left dirty alone exceed the threshold.

### The estimated size of a group

The threshold is compared with an estimate that left out part of every group: the buffer of the
states, the group key, the copies of the intermediate states and of the outputs kept once a group
has been flushed, the capacity of the net counts. On the groups of the scenario (four
`internal_last_seen_value` calls) it gave 1224 bytes for about 1800 allocated. These parts are
now counted, for every hash aggregation (commit "fix(stream): count the whole group in the
estimated size of an aggregation group"): **the threshold of 64 MiB of every hash aggregation is
reached about 1.5 times earlier than before** on new groups (1746 bytes per group estimated in
the scenario), and earlier still on groups that were flushed before and are changed again, whose
two copies of wide values were not counted (by the same count, about 3.5 KiB against 1224 bytes
for the groups of the scenario: three times earlier). With ordinary barriers (1 s) the cost is
within the noise, on new groups and on updates: on debug binaries, the commit before and after in
turn on one runner, two rounds (job `throughput`, run 46640296049), creating the view of the
scenario on 120 000 rows took 25.6 s before and 23.7 s after, three updates of 60 000 rows in
statements of 5000 rows 44.4 s and 43.8 s on average, in one statement 22.5 s and 22.2 s. With
the threshold lowered to 1 MiB, so that the flush before the barrier happens all the time:
28.1 s, 44.6 s and 25.6 s (the single statement 14 % slower). The view was equal to its batch
query at the end of the six runs.

Not changed, and a follow-up: an aggregate with a materialized-input state (`min`, `max` on an
input that is not append-only) keeps about 175 bytes per state that the estimate does not count
(with eight of them next to one `internal_last_seen_value`: 2.2 KiB estimated before, 2.6 KiB
now, about 4.0 KiB allocated), and, more important, the caches of a new group are empty when
the group is measured: a flush fills the cache of every dirty group before it releases any of
them. In the scenario with these nine calls, the aggregation state reached 933 MiB in a heap
profile (two actors, each flushing at 64 MiB estimated; the figure includes the groups just
released to the cache), and 912 MiB with four `max`. The flush would have to release the groups
as it goes. Both are fixed in rc14: see
[hash-agg-flush-materialized-input-memory.md](hash-agg-flush-materialized-input-memory.md).

### Tests of the third change

- Unit tests (job `Unit tests`, run 46689144370: 686 tests of the stream, expression and size
  estimate crates pass). `test_last_seen_value_is_uniform` (expression crate); in
  `src/stream/src/executor/aggregate/hash_agg/tests.rs`: the sequence of the symptom with a flush
  after every chunk and every cache entry evicted; the same sequence when every group is flushed,
  which gives the stale value; the forms that keep the old behaviour; an aggregation that mixes
  `internal_last_seen_value` with a materialized-input `max` on groups that arrive in the order
  of the group key; and 200 random inputs (8 epochs, 24 groups, updates split into deletes and
  inserts delivered through 3 actors in random interleavings and chunks, 51 571 chunks in all,
  cache evicted during random chunks) compared at every barrier with the input and with an
  aggregation that only flushes at the barrier. The same inputs give a wrong view in 199 cases
  of 200 when every group is flushed.
- Differential tests on a node that flushes after every chunk and evicts every cache entry
  (`agg-mid-epoch-eviction.toml`), five times each (run 46640296049): `lastseen-evict` (14 518
  flushes before a barrier, 316 111 groups left dirty by them), `setopfilters-evict`, and
  `lastseen-selbar-evict` with selective barriers on (9707 flushes, 56 194 groups left dirty,
  sleeping fragments at 2088 of 2238 barriers). The same tests on ordinary nodes: `lastseen`,
  `setopfilters`, `lastseen-selbar`, `lastseen-selbar-cf12`, three to five times each. No
  difference with the batch query in any of them.
- Long epoch (run 46689144370, 1.2 million groups to backfill behind a blocked upstream,
  `standalone` on an emulator of Azure Blob Storage, container limited to 3000 MiB, selective
  barriers on): with four `internal_last_seen_value` calls the commit before is killed after 25
  minutes (788 000 dirty groups), this change is alive after 32 minutes with at least 739 000
  groups aggregated, at most 38 419 dirty groups (64 MiB) per actor and 1570 MiB for the
  container. With one `internal_last_seen_value` and eight `min` and `max` calls: the dirty
  groups of the commit before grow through the run (139 365 groups per actor at the end, not
  killed within the 32 minutes), those of this change stay under 25 615 per actor. With `max`
  alone both stay alive, as before.

## Selective barriers

The argument needs the input to be consistent at every barrier the aggregation receives. Selective
barriers (`[meta.developer] enable_selective_barrier`) keep that property: a fragment that does
not receive barrier `t` receives no data in the epoch that `t` closes (the gates of DML, `Now`
and shared CDC sources hold data until a barrier releases them, and the next barrier is delivered
to every descendant of the released fragments, `SelectiveBarrierState::plan`); a merge forwards a
barrier without waiting only for an upstream fragment that does not receive it
(`DispatchBarrierBuffer::front_barrier_with_sleeping_upstream`), and such an upstream sends
nothing before its next barrier; woken and sleeping sets are whole fragments, so all actors of an
upstream fragment are aligned together. What the aggregation has received at its barrier `t` is
therefore what it would have received with full barriers. A sleeping aggregation receives no data,
so missing barriers changes nothing in its state. Checked by
`e2e_test/streaming/last_seen_value_selective.slt` (tables updated separately and together,
without FLUSH, each step compared with the batch query of the same snapshot) on nodes with
selective barriers on, checkpoint frequency 1 and 12 (jobs `lastseen-selbar`,
`lastseen-selbar-cf12`, GitHub runs 46199043743 and 46199093580, with and without the second
fix): no difference, with sleeping fragments at 360 of 383 and 1486 of 1582 barriers (run
46199043743).

## Upstream status

Not checked against upstream `main` (the fork's copy of upstream, 2026-11-19, has the same
`if retract { state } else { input }`). No issue known.
