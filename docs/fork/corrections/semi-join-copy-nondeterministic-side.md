# Semi join copy of a side that two evaluations may compute differently

- **Kind**: fork bug (optimizer, wrong result), in the rule `JoinBelowGroupOpRule` with
  `batch_semi_join_below_group_ops` (TF1 of the streaming plan reduction note). Found by a review
  of the rule.
- **Affected versions**: prototype branches `proto/plan-reduction-topn-followups` and
  `proto/plan-reduction-int10` only, with the variable on (default off); not in a fork release
  candidate.

## Symptom

The rule copies an inner join with a side `T` as a semi join with `T` below a top-n per group, a
deduplication, a window or an aggregation of the other side, so `T` is evaluated twice. It only
checked the join condition for impure functions, never `T`. When two evaluations of `T` differ,
the copy may drop a group that the join above matches: a result that no single evaluation of `T`
gives.

```sql
create table e (id varchar primary key, k varchar, ts timestamptz, v int);
create table t (id varchar primary key, u varchar, kind varchar);
create table t2 (id varchar primary key, g varchar, u varchar, kind varchar);
create view latest as select distinct on (k) k, v, ts from e order by k, ts desc;
create view tt as select distinct on (g) g, u, kind from t2;  -- unordered
set batch_semi_join_below_group_ops = true;
-- (a) LIMIT without ORDER BY: the copy and the join may read different rows of t
select l.k, l.v from latest l join (select u from t where kind = 'x' limit 5) s on l.k = s.u;
-- (b) unordered DISTINCT ON read through a column that is not its key
select l.k, l.v from latest l join (select u from tt where kind = 'x') s on l.k = s.u;
-- (c) random() evaluated twice
select l.k, l.v from latest l join (select u from t where kind = 'x' and random() < 0.5) s
  on l.k = s.u;
```

Wrong: with the copy, the result may hold fewer rows than any single evaluation of the subquery
gives (for (a), keys of the five rows read by the join above whose groups the copy dropped
because it read five other rows). Correct: the rows of `latest` joined with one evaluation of the
subquery. The rule even counted the `LIMIT` of (a) as a restriction that makes the copy worth it.

## Cause

The proof of the copy assumes that every row `r` of the evaluation of `T` read by the join above
has a row with the same compared values in the copy's evaluation. That holds only when `T` is
deterministic on the compared columns.

## Fix

`unstable_columns` computes the columns of `T` whose values may differ between two evaluations,
and `None` when the rows themselves may differ: an impure expression anywhere in `T`, a limit or a
top-n of the whole input, a filter, a join condition or a group key reading an unstable column, or
an operator it does not know (sources, system tables, table functions). Unstable columns: those of
a top-n per group without a total order (and without `WITH TIES`), of a deduplication without a
key, but their group columns; a window function that depends on the order of a partition that is
not total; an order-sensitive aggregate (`first_value`, `string_agg`, a sum of floats...). The copy
only compares stable columns, and is not made when `T` is `None`. `is_restricted` no longer counts
a limit (nor `IS NOT NULL`). The same analysis also keeps the join rule
(`batch_push_join_below_group_ops`) from putting a join on every branch of a `UNION ALL` (one
evaluation of `T` per branch) unless `T` is stable on all its columns. Branch
`proto/plan-reduction-tf-guards`.

## Tests

Planner cases in `batch_semi_join_below_group_ops.yaml` (the three queries above, kept). The
differential test `e2e_test/batch/topn_followups` compares deterministic queries only; a
nondeterministic query has no single expected result to compare with.

## Upstream status

Not applicable (fork code).
