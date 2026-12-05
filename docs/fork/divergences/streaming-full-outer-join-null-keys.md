# A streaming full outer join drops the rows whose stream key is all `NULL`

| | |
|---|---|
| Kind | upstream behaviour, known divergence between streaming and batch (not fixed) |
| Affected versions | upstream `v3.1.2`; every fork build |
| Found | by the differential test of the keys of full outer joins (`e2e_test/streaming/key_reduction.slt`) |

## Symptom

A materialized view over a full outer join does not hold the rows whose stream key columns are
all `NULL`, which the same query returns in batch. The stream key of the join is made of the keys
of both sides and of the compared columns: when both sides are keyed by the join columns, a row
without match whose join column is `NULL` has `NULL` in every key column.

```sql
create table l (k int, v int);
create table r (k int, v int);
insert into l values (1, 10);
insert into r values (2, 20), (null, 30);
create materialized view m as
  select a.k as lk, b.k as rk, a.s as ls, b.s as rs
  from (select k, sum(v) as s from l group by k) a
  full join (select k, sum(v) as s from r group by k) b on a.k = b.k;

select * from m order by lk, rk;         -- streaming: 2 rows
--  1 | NULL | 10 | NULL
--  NULL | 2 | NULL | 20
select a.k, b.k, a.s, b.s                -- batch: 3 rows, as PostgreSQL
  from (select k, sum(v) as s from l group by k) a
  full join (select k, sum(v) as s from r group by k) b on a.k = b.k;
--  1 | NULL | 10 | NULL
--  NULL | 2 | NULL | 20
--  NULL | NULL | NULL | 30
```

## Cause

`LogicalJoin::logical_rewrite_for_stream` puts a filter above a full outer join
(`LogicalFilter::filter_out_all_null_keys`: one of the stream key columns `IS NOT NULL`). Two rows
padded with `NULL` on opposite sides would otherwise have the same stream key when their own key
columns are `NULL`; the filter removes every row whose key is all `NULL` instead.

## Status

Not fixed: the behaviour is upstream's, and a fix needs a stream key that tells the two padded
rows apart. The differential tests of the fork compare such views with the rows of the batch query
whose merged key is set. A consequence used by the design of the reduced stream keys: in
streaming, a full outer join on one column never outputs a row whose `coalesce(l.k, r.k)` is
`NULL`.
