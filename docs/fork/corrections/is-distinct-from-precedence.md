# `IS [NOT] DISTINCT FROM` swallowed the `AND` / `OR` that followed it

- **Kind**: upstream bug (SQL parser, operator precedence; wrong results). Found by the review
  of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc10 included. Fixed on upstream `main` on 2026-10-28, not backported to the 3.1
  release line.

## Symptom

The right operand of `IS [NOT] DISTINCT FROM` was parsed as a whole expression, so
`a IS DISTINCT FROM b AND c` meant `a IS DISTINCT FROM (b AND c)`. When `b` is not a boolean the
statement failed to bind; when it is, the result was silently wrong.

```sql
select null is distinct from true and false;
-- wrong: t  (null IS DISTINCT FROM (true AND false))      correct: f
select null is not distinct from false or true;
-- wrong: f                                                correct: t
```

## Cause

`Parser::parse_infix` (`src/sqlparser/src/parser.rs`) read the right operand with `parse_expr`,
at the lowest precedence, instead of the precedence of `IS`.

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27694, commit `f9f50e79a0`): the right
operand is parsed at the precedence of `IS`, and, as in PostgreSQL where `IS` is not associative,
another `IS`, `ISNULL` or `NOTNULL` right after it is a syntax error
(`a IS DISTINCT FROM b IS NULL` must be written with parentheses). Branch
`fork/upstream-backports`, cherry-pick `08e2adef6e`, applied without conflict.

Behaviour change for stored definitions: a view is bound again from its SQL text at each use, so
a view written without parentheses changes meaning with the upgrade (to the meaning that
PostgreSQL gives it), while a materialized view keeps the plan it was created with until it is
recreated. No statement of the tests of the fork or of the planner test inputs is in that case
(searched on the integration branch).

## Tests

- Parser: `src/sqlparser/tests/testdata/precedence.yaml` (upstream). End to end:
  `e2e_test/batch/basic/precedence.slt.part` (upstream).
- GitHub runs of 2026-11-30: 46397956593 (`fork/upstream-backports` alone on `v3.1.2`): parser tests
  and the SLT in local and distributed mode; 46419125659 (merged into the plan reduction
  pre-assembly): the same SLT. All passed.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27694> (merged
2026-10-28), not in `v3.1.2`.
