# Distribution of materialized views over joins

| | |
|---|---|
| Kind | optimizer rule (streaming distribution); performance defect of upstream plans, not a wrong result |
| Branch | `work/mv-distribution-guard` |
| Status | prototype in rc17 |
| Variables | `streaming_mv_distribution_guard` (false) |

## Summary

A materialized view is distributed like its input when that distribution is within its stream key.
Upstream shuffles the view by its stream key when its input **is** a streaming join
([#12824](https://github.com/risingwavelabs/risingwave/issues/12824)): the distribution of a join
is its join key, and a join key with few values (a status, a reference to a small table, a
constant) puts most rows of the view on a few virtual nodes, so that the view and every later
backfill of it run on a few actors. With a projection or a filter between the join and the view,
upstream keeps the distribution of the join. With `streaming_mv_distribution_guard`, the view is
also shuffled by its stream key when the join reaches it through row-wise operators, unless the
columns of the inherited distribution are a unique key of the rows.

## What it does

In `StreamMaterialize::rewrite_input`, for a materialized view whose input is distributed
`HashShard(d)` with `d` within its stream key:

1. From the input, go down through the operators that keep the distribution of their input and act
   row by row: projections, filters, project sets, materialized expressions, and the left input
   of dynamic filters. If the node reached is a hash, temporal or delta join, the distribution `d`
   comes from that join.
2. The distribution is kept if `d` is a unique key of the rows: the functional dependencies of the
   input say that `d` determines the stream key. A distribution whose columns all hold one value
   (the dependencies say that the empty set determines them) is never kept: every row is on one
   virtual node.
3. Otherwise the input is shuffled by its stream key, as upstream does for a join at the top.

The guard applies to the planning without the plan reductions of `streaming_preserve_mv_key`
too, so the distribution that this variable keeps is the guarded one.

## Correctness

The guard only adds an exchange by the stream key of the view, which never changes the rows. The
exchange reads a distribution `d` within the stream key of its input (checked), so the changes of
one key are on one actor and stay in order, as for every shuffle of the planner. The materialized
view then has its stream key as distribution key: its primary key starts with it, as for any view
distributed by its stream key.

## Cost

One more exchange (and fragment) between the join and the view when the guard applies, and a
lookup join or a streaming join that read the view by the old distribution key now shuffles. The
gain: the view and every backfill that reads it are spread over all the actors instead of the few
virtual nodes of the values of the join key.

## Tests

- Planner: `streaming_mv_distribution_guard.yaml` (a projection of a join on a column with few
  values, a filter and a projection above a left join, a projection of a join on a constant; kept:
  a join on the primary key of a side, an aggregation above a join, a projection of a table; the
  join itself at the top, shuffled upstream).
- Differential: `e2e_test/streaming/mv_distribution_guard.slt` (every view with and without the
  variable, views read by other views, rounds of changes).
