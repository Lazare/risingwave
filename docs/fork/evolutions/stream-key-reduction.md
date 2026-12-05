# Reduced stream key of materialized views

| | |
|---|---|
| Kind | optimizer (stream key of a streaming job), catalog |
| Branch | `work/keys-stage-b` |
| Status | prototype |
| Variables | `streaming_reduce_stream_key`, `streaming_reduce_stream_key_with_exchange` (false) |
| Design note | [`streaming-stream-key-reduction.md`](../../dev/src/design/streaming-stream-key-reduction.md) |

## Summary

The primary key of a materialized view is the stream key of its plan: the keys of everything the
plan reads, concatenated, with hidden columns for those that the view does not select. With the
variable, the plan of a new materialized view is keyed, at its top, by **visible columns that
determine that stream key for every row taken alone**, and the hidden columns of the old key are
no longer computed nor stored:

- a call of a function declared `unsafe_assume_injective` stands for the columns of its arguments
  (`select f(id, 'k') as bid, amount from t`: keyed by `bid`, no hidden `t.id`);
- in a `UNION ALL`, and in branches merged into an `Expand`, a column that tells the branches
  apart (a different constant per branch, a call of one injective function with a different
  constant argument) stands for the hidden branch number (`$src`) or `flag`;
- a key column that holds one constant is dropped from the key.

With `streaming_preserve_mv_key`, the key tried first is the primary key that the view has without
the plan reductions, and an aggregation, top-1 or dedup at the top of the view is no longer kept
for its key when its group key determines the stream key of its input this way: the motivating
shape (an aggregation grouped by an injective identifier over merged union branches) becomes a
projection *and* the view keeps the identifier as its primary key.

```text
select bid, max(amount), count(*) from (
  select f(id, 'k1') as bid, amount from t where c1 is not null
  union all
  select f(id, 'k2') as bid, amount from t where c2 is not null) u group by bid

before: Materialize(pk: bid) <- HashAgg(bid) <- Exchange <- Project <- Filter <- Expand <- Scan(t)
after:  Materialize(pk: bid) <- Exchange(bid) <- Project(reduced key: bid) <- Filter <- Expand <- Scan(t)
```

## One more exchange, or not

The rows of a view are usually distributed by columns of its old key (the key of the table that
a projection reads, the branch key of a union). A view keyed by other columns must be distributed
by them: one more exchange, a shuffle of every change of the view. By default this is not paid:
the columns that the rows are distributed by are added to the new key (a superset of a stream key
is one), kept as hidden columns if they were, and the key is left as it is when the result is
neither narrower nor free of hidden columns. `streaming_reduce_stream_key_with_exchange` accepts
the exchange. The key asked for by `streaming_preserve_mv_key` (the key of the view without the
plan reductions, when the operator that gave it is removed) is always used: the exchange by that
key was already there, below the removed operator.

## Correctness

A stream key must keep the changes of one key value in order for every consumer. A unique key
proven at barriers does not: a row that moves between two actors is deleted by one and inserted
by the other in any order. The new key `C` is only accepted when it determines the old stream key
`K` message by message, from facts true of a row whatever the time (an input column, the
arguments of an injective call, a constant, the branch of a union): the messages with one value of
`C` are then messages of one value of `K`, which already reach every consumer in order, and a
delete carries the columns of the row that it deletes. The functional dependencies of the plan,
which hold for the rows present at one instant, are never used. See the design note.

The assertion of `StreamExchange::new` (the distribution key of the input is within its stream
key) is not checked for the projection that carries a reduced key: its key determines, message by
message, the key that it replaces, which holds the distribution key.

## Scope of this version

- Only the top of the plan of a materialized view is re-keyed (one projection). The operators
  below, and their state tables, keep their stream keys.
- Not for sinks (an upsert sink derives its key from the stream key), indexes or tables.
- Not done yet: key columns made equal by a filter or an inner join condition; a full outer join
  keyed by `coalesce(l.k, r.k)`; any proven key of an append-only stream; widening the key of a
  union to shuffle its inputs once (R1 for equalities, R4, R5 and R6 of the design note).
- The key is not reduced when the top projection holds an expression that is not pure, or when an
  order or a distribution is required of the view.

Existing views keep their key: the plan of a job is stored when it is created. Recreating a view
with the variable on changes its primary key and its hidden columns, hence what its consumers see
(`SELECT *` is unchanged; indexes, lookups by the old key and the keys recorded downstream are
not).

## Never-`NULL` columns in the catalog

With `streaming_mv_functional_dependencies`, the columns of a new materialized view that the
planner proves never `NULL` are recorded in its catalog (`Cardinality`, field 1003, planning
metadata like the dependencies), and the scans of the view get them (`*_mv_functional_dependencies`):
the rules that need a column that is never `NULL` (the keys of full outer joins, the null-safe
equality rules) then apply to joins of views.

## Tests

- Planner: `stream_reduce_stream_key.yaml`.
- Differential: `e2e_test/streaming/reduce_stream_key.slt`, with four actors per fragment (rows
  moved between branches, updates of the columns that the key is computed from, deletes and
  inserts of the same key, jobs that backfill and join the re-keyed views).
