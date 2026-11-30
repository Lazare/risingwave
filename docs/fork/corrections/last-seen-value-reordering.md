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
upstream threshold existed); they are bounded by the number of groups changed in one epoch.
Commit "fix(stream): keep the dirty groups of internal_last_seen_value until the barrier" on
branch `proto/plan-reduction-lastseen-evictfix`: `lastseen-evict` passes (GitHub run
46199093580).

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
