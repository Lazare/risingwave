# Spill of a batch hash aggregation: "cannot encode state" with non-scalar aggregate states

- **Kind**: upstream bug (batch executor `HashAggExecutor` and the aggregate wrappers of the batch
  executors), exposed further by the fork. Found when two batch queries failed on the fork build
  rc10 under memory pressure (they had passed the day before with more memory, without spilling).
- **Affected versions**: upstream `v3.1.2`, for the aggregates listed below. In the fork, every
  aggregation that groups by a reduced group key also failed from the build rc9.1 on: the fork
  correction [last-seen-value-reordering.md](last-seen-value-reordering.md) gave
  `internal_last_seen_value` a state that is not a scalar (commit `deb4af1799`).

## Symptom

A batch hash aggregation that spills to disk (memory limit reached, `enable_spill` on) fails on a
valid query:

```sql
-- with a memory limit low enough for the aggregation to spill
select g, approx_count_distinct(x) from big group by g;
select g, array_agg(x), jsonb_agg(x) from big group by g;
select g, count(distinct x) from big group by g;
-- error: Expr error: cannot encode state
```

In the fork, the planner replaces a group key column that the key determines with
`internal_last_seen_value` (`GROUP BY k, c` becomes `GROUP BY k`), so plain queries failed too:

```sql
select t.k, t.c, count(*) from t join u on u.k = t.k group by t.k, t.c;  -- t.k is the key of t
-- error: Expr error: cannot encode state   (followed by broken exchange channels)
```

## Cause

When a batch hash aggregation spills, it encodes the state of each aggregate with
`AggregateFunction::encode_state`. The default implementation only encodes a scalar state
(`AggregateState::Datum`) and returns "cannot encode state" for any other state
(`AggregateState::Any`).

1. `Projection`, the wrapper that the batch executors put around every aggregate without
   `ORDER BY`, did not forward `encode_state`, `decode_state` and `encoded_state_type` to the
   function it wraps: an aggregate that encodes its non-scalar state itself
   (`approx_count_distinct`, `approx_percentile`, and the fork's `internal_last_seen_value`)
   failed behind it. This is the failure of the rc10 queries.
2. The `DISTINCT` wrapper had no encoding of its set of rows.
3. Several built-in aggregates keep a non-scalar state without an encoding: `array_agg`,
   `jsonb_agg`, `jsonb_object_agg`, `first_value` without `ORDER BY`, `mode`, `percentile_cont`,
   `percentile_disc` (the last three always run under the `ORDER BY` wrapper, which encodes the
   rows itself), and the wrapper of a scalar function used as an aggregate panicked.
4. The spilled column is typed with `encoded_state_type`, which defaults to the return type:
   `approx_count_distinct` (append-only, encoded as `int8[]`), `approx_percentile` (`bytea`) and
   user-defined aggregates (`bytea`) encoded a datum of another type.

## Fix

- `Projection` forwards the encoding to the function it wraps; `Distinct` encodes
  `struct<inner state, list of struct<arguments...>>`.
- The aggregates defined with `#[aggregate]` and a custom `&mut State` encode it through a new
  trait, `AggStateEncoding`, which the macro calls (a new custom state does not compile without
  it): `array_agg`, `jsonb_agg` and `jsonb_object_agg` are encoded as their result, `first_value`
  as a list of zero or one value (a first `NULL` is kept). `mode`, `percentile_cont`,
  `percentile_disc` and the scalar wrapper have their own encoding; `approx_count_distinct`,
  `approx_percentile` and user-defined aggregates declare the type of their encoded state.
- Should an aggregate still fail to encode its state, the query fails with "not enough memory to
  run this query, batch memory limit is N bytes, and the hash aggregation cannot spill its state
  to disk", as it would without spilling, instead of "cannot encode state".

Commit "fix(batch): spill every kind of aggregate state of the hash aggregation" (`48ae7b22d3`) on
branch `fork/fix-batch-hash-agg-spill`.

## Tests

- `every_aggregate_function_spills_its_state` in
  `src/batch/executors/src/executor/aggregation/mod.rs`: every built-in aggregate of the function
  registry, built as the batch hash aggregation builds it, with and without `DISTINCT`, encodes an
  empty and a filled state into a datum of its declared type, and gives the same result after it
  is decoded and updated again.
- `test_spill_hash_agg_each_kind` in `src/batch/executors/src/executor/hash_agg.rs`: a hash
  aggregation with every state spilled gives the result of the aggregation without spilling, for
  each aggregate, each wrapper (`ORDER BY`, `DISTINCT`, `FILTER`) and their combinations.
- `encode_and_decode_state` in `src/expr/core/src/aggregate/scalar_wrapper.rs`.

## Upstream status

Not fixed on upstream `main` (2026-11-29): the wrappers of `src/batch/executors/src/executor/aggregation`
do not forward the encoding. The open pull request
<https://github.com/risingwavelabs/risingwave/pull/27863> reworks the spill through hash
partitions; the issue <https://github.com/risingwavelabs/risingwave/issues/21825> reports the
error with ordered aggregates (see
[hash-agg-spill-ordered-aggregates.md](hash-agg-spill-ordered-aggregates.md)).
