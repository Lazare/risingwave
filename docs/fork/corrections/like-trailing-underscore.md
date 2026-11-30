# `LIKE` with a trailing `_` lost its filter in batch queries

- **Kind**: upstream bug (optimizer, rewrite of `LIKE` into a range; wrong results). Found by the
  review of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc10 included. Fixed on upstream `main` on 2026-11-18.

## Symptom

```sql
create table t (v varchar);
insert into t values ('ABC'), ('ABCx'), ('ABCxx'), ('ABC_'), ('ABC_x'), ('ABD');

select v from t where v like 'ABC_';
-- wrong: ABC, ABCx, ABCxx, ABC_, ABC_x      correct: ABCx, ABC_
```

## Cause

`RewriteLikeExprRule` (`src/frontend/src/optimizer/rule/rewrite_like_expr_rule.rs`) replaces a
pattern that ends with its only wildcard by the range of its prefix (`col >= 'ABC' AND col <
'ABD'`) and drops the `LIKE`. That is right for a trailing `%`; a trailing `_` matches exactly
one character, so the `LIKE` must stay. The test of "the wildcard is the last character" was
also done on the pattern before unescaping.

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#28002, commit `4084d83963`): the `LIKE`
is only dropped when the last character is an unescaped `%`. Branch `fork/upstream-backports`,
cherry-pick `56bf13a176`, applied without conflict.

## Tests

- Planner: `index_selection.yaml` (upstream). End to end:
  `e2e_test/batch/functions/like.slt.part` (upstream).
- GitHub runs of 2026-11-30: 46397956593 (`fork/upstream-backports` alone on `v3.1.2`): planner
  tests and the SLT in local and distributed mode; 46419125659 (merged into the plan reduction
  pre-assembly: planner outputs unchanged, frontend, common and batch unit tests), and the same SLT.
  All passed.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/28002> (merged
2026-11-18), not in `v3.1.2`.
