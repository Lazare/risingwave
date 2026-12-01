# A volatile filter on a group key was evaluated once per input row

- **Kind**: upstream bug (optimizer, predicate pushdown through an aggregation; wrong results).
  Found by the review of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc11 included. Fixed on upstream `main` on 2026-08-27.

## Symptom

```sql
create table t (g int);

select * from (select g, count(*) as n from t group by g) grouped
where random() < 0.5;
-- expected: each group is kept or dropped as a whole, with its full count
-- got: the filter ran on the rows of t, so groups came out with a part of their rows counted
```

The same holds for any impure predicate that only reads group keys, for example a user-defined
function that is not declared `IMMUTABLE`.

## Cause

`LogicalAgg::predicate_pushdown` (`src/frontend/src/optimizer/plan_node/logical_agg.rs`) pushed
below the aggregation every conjunct that does not read an aggregate. Below the aggregation the
predicate is evaluated once per input row instead of once per group: for a predicate that is not
a function of its inputs, this changes the result.

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#26830, commit `f717661298`): an impure
conjunct stays above the aggregation. Branch `fork/upstream-udf-purity` (the planner tests of the
UDF purity options rely on it), cherry-pick `34af581b95`, applied without conflict; adaptation `8dc39a445a`.

**Fork adaptation, same branch**: a conjunct whose only impurity is `NOW()` is still pushed.
Upstream counts `NOW()` as impure, so its fix also keeps temporal filters such as
`ts > now() - interval '1 hour'` above the aggregation. `NOW()` has one value for a whole batch
query and one value per epoch in a streaming job, so evaluating it per row or per group gives the
same result; and above the aggregation, a streaming job would keep the state of every expired
group instead of only the groups that pass the filter. `ExprImpl::is_pure_or_now`
(`src/frontend/src/expr/pure.rs`) implements the test. `PROCTIME()`, `random()`, volatile
user-defined functions and the other impure functions stay above the aggregation, and so does a
conjunct that mixes `NOW()` with one of them.

Not taken: upstream #27810, which extends the same rule to over windows, hop windows and project
sets. It needs the same exemption for `NOW()` and a review of the temporal filters it would stop
pushing.

## Tests

- Planner: `predicate_pushdown.yaml`, upstream case "impure filter should not transpose grouped
  agg" and four fork cases (filter and `HAVING` on `NOW()` pushed below the aggregation in batch
  and streaming plans; a volatile conjunct next to it, or mixed with it, stays above);
  `udf_purity.yaml`, upstream case of a volatile user-defined function in `HAVING`.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/26830> (merged
2026-08-27), not in `v3.1.2`. The exemption of `NOW()` is specific to the fork.
