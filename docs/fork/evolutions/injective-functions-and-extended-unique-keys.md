# Injective functions and extended unique keys

| | |
|---|---|
| Kind | optimizer (keys and functional dependencies), catalog, SQL option |
| Branch | `work/injective-functions-agg-removal` |
| Status | prototype in rc15 |
| Variables | `streaming_extended_unique_keys`, `batch_extended_unique_keys` (false); `CREATE FUNCTION ... WITH (unsafe_assume_injective = true)` |

## Summary

An aggregation grouped by a value that identifies one input row is a projection: every group has
one row. The fork already turns such an aggregation into a projection
(`*_simplify_on_unique_key`, [unique key simplifications](unique-key-simplifications.md)), but only
when its group key holds a unique key that the planner can see. It could not see through:

1. **Generated identifiers.** `group by f(id, 'k1')`, where `f` is a SQL function that builds an
   identifier from its arguments (a hash, a concatenation): nothing tells the planner that the
   value determines `id`. `WITH (unsafe_assume_injective = true)` on a scalar function (SQL or
   not) is the user's assertion that two calls with different arguments never return the same
   value. SQL functions are inlined at bind time: the inlined body is wrapped in a frontend-only
   marker that carries the arguments, survives nested inlining (a function that only calls an
   injective one), and is serialized as the body alone (no cost at execution). A projected call
   then determines the input columns of its arguments (through array and row constructors and
   injective casts) and every column computed from them.
2. **Unions of branches that a column tells apart.** A `UNION ALL` has no key upstream. A column
   that holds a different constant in each branch, or a call of the same injective function with
   arguments at one position that cannot be equal across the branches (different constants,
   arrays of different lengths or with different constant elements), says which branch a row
   comes from: a key of
   every branch, with that column, is a key of the union, and so are the functional dependencies
   of every branch.
3. **Left outer joins on a unique side.** When the right side is unique on the join columns, the
   left columns determine the right ones (the unique keys already knew it; the functional
   dependencies, used by `*_reduce_group_keys`, now do too).
4. **Materialized views read by another job.** The unique keys proven for the rows of a view
   when it is created (variable on) are recorded in its catalog, next to its cardinality: the jobs
   that read the view get them (functional dependencies and unique keys of the scan). The primary
   key and the storage of the view do not change. No meta schema migration: the cardinality is
   stored as a protobuf blob.

The aggregate calls that a projection can compute over one row now also include `avg`, `sum0`,
`array_agg` and `jsonb_agg`.

With the defaults of rc16, two rules that are now on act before the extended keys are used in
streaming: `streaming_preserve_mv_key` keeps the aggregation that gives a new materialized view its
key (an aggregation grouped by an injective call at the top of a view is then kept), and
`streaming_merge_union_scans` merges the branches of a `UNION ALL` over one input into an expand,
whose branches the union rule above does not tell apart. Turn both off for a job whose top
aggregation should become a projection. The planner and differential tests set both to false.

## Streaming: keys hold at barriers

A unique key, and a functional dependency derived from a key, holds for the rows at every barrier,
not inside an epoch: an update that changes a column of the stream key arrives as a deletion and
an insertion, through different actors, in any order, so two rows with the same "unique" value may
be in flight at once. Every rule that uses these keys replaces an operator with something that is
equal at every barrier and keeps no state keyed by them (a projection that keeps the stream key of
its input, an `internal_last_seen_value` that counts the values it saw since the barrier), and no
stream key is derived from them. The dependencies that a call of an injective function gives hold
for every row ever emitted.

One consequence: a view whose top aggregation is replaced by a projection gets the stream key of
the input as its primary key (hidden columns), not the group key. With
`streaming_preserve_mv_key` (on in the reference configuration) the top aggregation of a view is
therefore kept when its input's stream key is not within the group key; the aggregations below it
are still replaced. Keying such a view by an injective column would need a stream key derived from
row facts (a projection keyed by the injective call, a union keyed by its discriminating column
instead of `$src`): not done.

## Unsafe assumption

If two different argument lists give the same value, results silently differ from PostgreSQL: two
rows that a `GROUP BY` of the value would merge are kept apart, and the dependencies derived from
the value are false. A function that returns `NULL` for two different argument lists (a strict
function given `NULL`s) is not injective in this sense.

## Orders of magnitude

On the motivating shape (eight `max` over a union of two branches grouped by an injective
identifier), the aggregation and its eight materialized-input state tables disappear when the
aggregation is not the top operator of the view, or when `streaming_preserve_mv_key` is off.

On a replay of a real workload of about 450 jobs (planner only, with the reference configuration),
one aggregation in about 730 disappears: the top aggregations of the views are kept by
`streaming_preserve_mv_key`, and other shapes are out of reach of these derivations:

- a `UNION ALL` of two branches of the same scan that `streaming_merge_union_scans` turns into an
  `Expand` before the key rules: no key through `Expand`, nor through a `CASE` that picks one of
  two injective calls by the flag of the `Expand`;
- a key of a view read downstream that a dependency would carry but no unique key (a column
  computed by an injective call of the key columns of the view, with a `CASE` that only
  distinguishes some values of one of them): only unique keys are recorded in the catalog.

The proven keys of the views are recorded, and used downstream (a view now known unique on a
column that its wide primary key did not show).

## `EMIT ON WINDOW CLOSE` and watermarks

`AggOnKeyEliminateRule` has no watermark guard (unlike `AggGroupKeyReduceRule`, which must keep a
watermark column in a group key for the cleaning of its state): the projection that replaces the
aggregation keeps no state, and an `EMIT ON WINDOW CLOSE` job gets the sort that the requirement
enforces above it (planner test `emit on window close`).

## Tests

- Planner: `extended_unique_keys.yaml` (marker through nested inlining, unions told apart by a
  constant or an injective argument, outer joins, the keys of a view used downstream, negative
  cases, `EMIT ON WINDOW CLOSE`).
- Differential: `e2e_test/streaming/extended_unique_keys.slt` (rows moved between the branches,
  the unique side of the joins changed).
