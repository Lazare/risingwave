# Stream key of a join whose side is read by a constant key

| | |
|---|---|
| Kind | optimizer (stream key of a streaming job) |
| Branch | `work/keys-r4` (on `work/keys-stage-b`) |
| Status | prototype |
| Variables | `streaming_reduce_join_stream_key` (false) |
| Design note | [`streaming-stream-key-reduction.md`](../../dev/src/design/streaming-stream-key-reduction.md), section 10 |

## Summary

The stream key of a join holds the stream keys of both sides, except that a side keyed by its
join columns contributes nothing: its key is replaced by the join columns of the other side. A
side that is one row of a table (`where configuration_id = 'x'`, joined `ON 1 = 1`), or the part
of a table selected by a constant prefix of its key (`where part = 'p'`, joined on the rest of the
key), was not recognised as such: its stream key holds the constant column. Every view made of
such a join, and every view that reads it, carried that column (and the constant join column) in
its primary key as hidden columns, and was not keyed by its natural key.

With the variable, a side of a join whose stream key holds, besides its join columns, only columns
fixed to a constant in every row is keyed without them.

```sql
create table t (id varchar primary key, v int);
create table cfg (configuration_id varchar primary key, config varchar);
select t.id, t.v, c.config
from (select *, 1 as one from t) t
left join (select config, 1 as one from cfg where configuration_id = 'x') c on t.one = c.one;
-- before: stream key [t.id, cfg.configuration_id, 1]     after: [t.id, 1]
-- with streaming_reduce_stream_key: [id], and the view is distributed by id
```

## Correctness

A column that holds the same value in every message does not tell two messages apart: the key
without it has the same classes of messages, so every order guarantee of the stream key is kept,
and the join applies the rule it already has. A side that is only *proven* unique on its join
columns (at barriers) is not enough, even when its changes come from one actor: see the design
note, which gives the proof step by step with the code it relies on (distribution of both sides
by the join columns, order of the messages that the executor emits, scaling, recovery).

## Effect with `streaming_reduce_stream_key`

The view is keyed by its natural key (the constant join column is dropped, and the rows, which a
constant join key puts on one virtual node, are distributed by the key). A view that reads it and
ends with an aggregation grouped by an identifier of that key (an injective call per branch of a
union) then loses the aggregation and keeps the identifier as its primary key under
`streaming_preserve_mv_key`: the prediction of the key goes through inner and left outer joins.

## Tests

- Planner: `stream_reduce_join_stream_key.yaml`.
- Differential: `e2e_test/streaming/reduce_join_stream_key.slt`, four actors per fragment (the
  constant-keyed row updated, deleted and written again while the other side changes, join columns
  updated, rows entering and leaving the constant part, views over the view).
