# Unique keys of full outer joins

| | |
|---|---|
| Kind | optimizer (keys and functional dependencies) |
| Branch | `work/keys-full-outer-join` (on `work/keys-expand-discriminator`) |
| Status | prototype in rc18 |
| Variables | `streaming_full_outer_join_keys`, `batch_full_outer_join_keys` (false) |

## Summary

A full outer join had no known unique key and no functional dependency. When each side is unique
on the columns that the condition compares with a column of the other side (`=` or
`IS NOT DISTINCT FROM`, simple types), a row of a side is in exactly one row of the output: with
its match, or padded with `NULL`s. Write `l.K` and `r.K` for the compared columns.

- **`(l.K, r.K)` is a key** when one compared column of one side is never `NULL`. The rows that
  hold a row of the left side differ on `l.K`, the other ones differ on `r.K`; the only possible
  collision is a left row without match whose `l.K` is all `NULL` with a right row without match
  whose `r.K` is all `NULL`, excluded by the column that is never `NULL` (it is `NULL` exactly in
  the rows that hold no row of its side). Other conjuncts in the condition do not matter.
- **`coalesce(l.K, r.K)`, column by column, is a key** when in addition the condition holds
  nothing but these comparisons, and every pair compared with `=` has a column that is never
  `NULL`. A left row without match and a row that holds a right row agree on the coalesced
  columns only if `l.K` and `r.K` are the same (`NULL` compared as a value); the two rows would
  then match, unless a pair compared with `=` is `NULL` on both sides. With another conjunct
  (`l.v > r.v`), two rows with the same compared values may both be without match: not a key. All
  the compared pairs must be in the key (`l.a = r.a AND l.b = r.b`: `coalesce(l.a, r.a)` alone is
  not one).

The join node gets the first key (and the dependency: these columns determine every column); a
projection over the join (through filters) that outputs `coalesce(l.k, r.k)` or
`coalesce(r.k, l.k)` for every pair gets the second one. The rules that rely on keys then apply:
an aggregation or a `DISTINCT` grouped by the merged column becomes a projection
(`*_simplify_on_unique_key`), group keys are reduced (`*_reduce_group_keys`), a second full outer
join on the merged column is recognised in turn.

"Never `NULL`" comes from the column facts of the fork: a column declared `NOT NULL` in a table,
a filter that rejects `NULL` (`k IS NOT NULL`, a comparison), a counting aggregate. A primary key
column is not `NOT NULL` unless declared so, and nothing is known of the columns of a
materialized view: the usual blocker of this rule. A null-safe comparison
(`IS NOT DISTINCT FROM`) needs no such fact for the coalesced key.

## Streaming

These keys hold at every barrier, like the other derived keys, and are used the same way. The
stream key of the join is unchanged (the keys and compared columns of both sides). Using the
coalesced columns as the stream key is discussed in the design note on physical stream keys.

## Tests

- Planner: `full_outer_join_keys.yaml`.
- Differential: `e2e_test/streaming/key_reduction.slt` (cases `f_*`: rows with and without a
  match, moved from one to the other on both sides, `NULL` join columns on both sides).
