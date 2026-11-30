# "At most one row" inferred from any predicate on all the columns of a unique key

- **Kind**: upstream bug (optimizer, cardinality inference; wrong results). Found by the review
  of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc10 included. Fixed on upstream `main` on 2026-11-02, not backported to the 3.1
  release line.

## Symptom

A scalar subquery whose filter reads every primary-key column of a table without fixing them
(`pk > x`, `BETWEEN`, `pk = 1 OR pk = 2`, `pk = other_column`) lost its "at most one row" check:
it returned several rows instead of an error, in batch queries and in materialized views.

```sql
create table t_pk (pk int primary key, v int);
insert into t_pk values (1, 10), (2, 20), (3, 30);

select (select v from t_pk where pk > 1);
-- wrong: two rows (20, 30)
-- correct: error "Scalar subquery produced more than one row"
create materialized view m as select (select v from t_pk where pk > 1) v;
-- wrong: created      correct: error "Scalar subquery might produce more than one row"
```

## Cause

`CardinalityVisitor` (`src/frontend/src/optimizer/plan_visitor/cardinality_visitor.rs`) bounded a
filter or a scan to one row when the columns *referenced* by its predicate covered a unique key,
whatever the predicate did with them. `MaxOneRowEliminateRule` then removed the run-time check
of the scalar subquery. The scan also compared the indexes of the table columns with those of the
output columns.

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27665, commit `e536bf0851`): a column
counts only when a conjunct fixes it to one value (`=`, `IS NOT DISTINCT FROM`, a single-item
`IN` with a constant, a parameter or a correlated column, a row equality field by field, a
boolean column used as a predicate), directly or through a lossless cast. Branch
`fork/upstream-backports`, cherry-pick `71567aba64`; the conflicts are limited to the test files,
where `v3.1.2` already holds the tests of risingwavelabs/risingwave#28003.

In the fork the same bound feeds the cost based join ordering, the broadcast of a side "proven
small" (`ConstantKeyJoinRule`) and the conversion of inner joins into semi joins: they used the
wrong bound as an estimate or as a guard, never as a proof of their own rewrite, and now see the
table cardinality instead.

Behaviour change: a materialized view with such a scalar subquery is now refused at creation
("Scalar subquery might produce more than one row"), and a batch query fails when the subquery
does return several rows. An existing materialized view keeps its plan without the check until it
is recreated.

## Tests

- Planner: `subquery.yaml` (upstream cases: range, disjunction, column equality, casts, row
  equality, single-item `IN`, boolean key).
- End to end: `e2e_test/batch/subquery/scalar_subquery.slt.part` (upstream).
- GitHub runs of 2026-11-30: 46397956593 (`fork/upstream-backports` alone on `v3.1.2`): planner
  tests and the SLT in local and distributed mode; 46419125659 (merged into the plan reduction
  pre-assembly: planner outputs unchanged, frontend, common and batch unit tests), and the same SLT.
  All passed.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27665> (merged
2026-11-02), not in `v3.1.2`.
