# An aggregation without `GROUP BY` over a provably empty input returned no row

- **Kind**: upstream bug (optimizer, cardinality inference; wrong results). Found by the review
  of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc10 included. Fixed on upstream `main` on 2026-10-30, not backported to the 3.1
  release line.

## Symptom

An aggregation without `GROUP BY` returns exactly one row, even over no input row. When the
optimizer could prove the input empty and the outer query did not read the aggregate, the row
disappeared.

```sql
create table t (v int);
select 1 from (select sum(v) as s from t where false) as q;
-- wrong: no row      correct: 1
select null::int from (select sum(distinct 822) as s where false) as q;
-- wrong: no row      correct: NULL
```

## Cause

`CardinalityVisitor` gave such an aggregation the cardinality `min(1)` of its input, 0 rows for
an empty input, instead of exactly 1. A projection of constants above it was then replaced by
the empty set (`TrivialProjectToValuesRule` builds as many rows as the input is proven to have).

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27717, commit `1286f38a92`). Branch
`fork/upstream-backports`, cherry-pick `56aeffea41`, applied without conflict.

The rules of the fork that fold provably empty inputs (`EmptyRelationPropagateRule`,
`EmptyInputSimplifyRule`, the contradiction rules) already keep the single row of such an
aggregation; they produce more empty inputs than upstream does, hence more exposure to this bug.

## Tests

- Planner: the cardinality of two upstream outputs (`dynamic_filter.yaml`,
  `functional_dependency.yaml`). End to end: `e2e_test/batch/aggregate/empty_input.slt.part`
  (upstream).
- GitHub runs of 2026-11-30: 46397956593 (`fork/upstream-backports` alone on `v3.1.2`): planner
  tests and the SLT in local and distributed mode; 46419125659 (merged into the plan reduction
  pre-assembly: planner outputs unchanged, frontend, common and batch unit tests), and the same SLT.
  All passed.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27717> (merged
2026-10-30, upstream issue 27666), not in `v3.1.2`.
