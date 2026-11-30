# Postgres CDC: a NULL written to a column with a DEFAULT arrived as the default value

- **Kind**: upstream bug (connector node, Debezium based CDC engine; wrong values). Found by the
  review of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc10 included, for the tables of shared CDC sources read by the Debezium engine. The
  native engine of the fork (`cdc.engine = 'native'`) is not affected: it copies the NULL of the
  replication stream as it is. Fixed on upstream `main` on 2026-11-16.

## Symptom

```sql
-- upstream Postgres
create table t (id int primary key, v int, c_text text default 'x',
                c_jsonb jsonb default '{}'::jsonb, c_ts timestamp default now());
insert into t values (1, 0, null, null, null);      -- before the table is created in RisingWave

-- RisingWave
create source s with (connector = 'postgres-cdc', ...);
create table t_rw (*) from s table 'public.t';
select * from t_rw;      -- 1 0 NULL NULL NULL      (snapshot: correct)

-- upstream Postgres, afterwards
insert into t values (2, 0, null, null, null);
update t set v = 1 where id = 1;

select * from t_rw order by id;
-- wrong:   1 1 x {} <default timestamp>     correct: 1 1 NULL NULL NULL
--          2 0 x {} <default timestamp>              2 0 NULL NULL NULL
```

The rows read by the snapshot keep their NULLs; the rows that arrive as change events get the
default of the column, so that the same upstream row changes value in RisingWave when any of its
columns is updated.

## Cause

The change events are serialized by the `JsonConverter` of Kafka Connect, whose option
`replace.null.with.default` is on by default: a NULL field whose schema carries a default value
(Debezium copies the column default into the schema) is written as that default.

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#28004, commit `ab28399dd6`): the
converter of a shared source is configured with `replace.null.with.default = false`
(`DbzChangeEventConsumer.java`). Branch `fork/upstream-backports`, cherry-pick `ce09f9bd4b`,
applied without conflict. Sources that are not shared (a table created directly `WITH (connector
= '...-cdc')`) keep the previous behaviour, as upstream.

The values already ingested are not corrected: a row keeps the default until it is changed again
upstream. To repair a table, create it again from its source (new snapshot).

## Tests

- `e2e_test/source_inline/cdc/postgres/postgres_null_with_default.slt` (upstream).
- `DbzCdcEngineRunnerTest` (upstream unit test of the connector node, adapted by the commit).
- GitHub run of 2026-11-30: 46397956593 (`fork/upstream-backports` alone on `v3.1.2`): the connector
  node built from the branch, the unit test, and the SLT against a Postgres 15 with the Debezium
  engine, passed.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/28004> (merged
2026-11-16), not in `v3.1.2`.
