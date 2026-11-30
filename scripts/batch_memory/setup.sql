-- Synthetic data for the batch memory reproduction: event tables with wide JSON documents,
-- deduplicated through views (top-1 per key over a union), joined and grouped like the data tests
-- of a dbt project (`select key, count(*) ... group by key having count(*) > 1`).
-- Sizes are scaled by ROWS (rows of the large tables), replaced by run.sh.

create table t1 (id varchar primary key, k varchar, ts timestamptz, doc jsonb);
create table t2 (id varchar primary key, k varchar, ts timestamptz, doc jsonb);
create table t3 (id varchar primary key, k varchar, ts timestamptz, doc jsonb);
create table t4 (k varchar primary key, ts timestamptz, doc jsonb);
create table t5 (id varchar primary key, grp varchar, ref_id varchar, doc jsonb);
create table t6 (id varchar primary key, grp varchar, doc jsonb);
create table t7 (id varchar primary key, kind varchar, doc jsonb);

-- About 1.5 KB of compressible JSON per row (FACT is expanded by run.sh, in terms of x).
insert into t1 select 'a' || i, 'e' || (i / 2), '2026-01-01'::timestamptz + i * interval '1 second', FACT
  from (select i, i as x from generate_series(1, ROWS) i) s;
insert into t2 select 'b' || i, 'e' || (i / 3), '2026-01-01'::timestamptz + i * interval '2 second', FACT
  from (select i, i + 7 as x from generate_series(1, ROWS / 2) i) s;
insert into t3 select 'c' || i, 'e' || (i * 2), '2026-01-01'::timestamptz + i * interval '3 second', FACT
  from (select i, i + 11 as x from generate_series(1, ROWS / 2) i) s;
insert into t4 select 'e' || i, '2026-01-01'::timestamptz + i * interval '1 second', FACT
  from (select i, i + 13 as x from generate_series(1, ROWS / 2) i) s;
insert into t5 select 'r' || i, 'e' || (i % (ROWS / 2)), 'k' || (i % 1000), FACT
  from (select i, i + 17 as x from generate_series(1, ROWS) i) s;
insert into t6 select 'q' || i, 'e' || (i % (ROWS / 3)), FACT
  from (select i, i + 19 as x from generate_series(1, ROWS / 2) i) s;
insert into t7 select 'k' || i, 'kind' || (i % 5), FACT
  from (select i, i + 23 as x from generate_series(0, 999) i) s;
flush;

-- Deduplication of the events of an entity: the latest row per key over a union.
create view v_events as
  select k, doc->>'src' as src, ts, doc->>'status' as status
    from t1 where k ~ '^[a-z0-9_]{1,32}$'
  union all
  select k, 'p2', ts, coalesce(doc->'nested'->>'a', 'x') from t2
    where k ~ '^[a-z0-9_]{1,32}$'
  union all
  select k, 'p3', ts, upper(substr(doc->>'payload', 1, 40)) from t3
    where k ~ '^[a-z0-9_]{1,32}$';

create view v_latest as
  select k, src, ts, status from (
    select *, row_number() over (partition by k order by status = 'failed' desc, ts desc) as rn
      from v_events) as w where rn = 1;

create view v_firsts as
  select k, ts from (
    select k, ts, row_number() over (partition by k order by ts desc) as rn from (
      select k, ts from t4
      union all
      select k, ts from v_latest where src in ('p1', 'p2')
        and k not in (select k from t4)
    ) as u) as w where rn = 1;

create view v_joined as
  select c.k, c.ts, s.k as side_k
  from v_firsts c
  left join (
    select distinct grp as k from t6
    union all
    select l.k from v_latest l
      left join t5 on t5.grp = l.k
      left join t7 on t7.id = t5.ref_id
      where l.k not in (select grp from t6) and t7.kind is distinct from 'none'
  ) s on c.k = s.k;

-- A large join and an aggregation on a computed key, like a uniqueness test on derived ids.
create view v_keyed as
  select md5(t5.id || '-' || coalesce(t6.id, '') || '-' || (t5.doc->>'amount') || (t6.doc->>'payload')) as dk
  from t5 join t6 on t5.grp = t6.grp;
