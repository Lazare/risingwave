# Columns of `PRIMARY KEY (..) INCLUDE (..)` taken for primary key columns by `postgres-cdc`

- **Kind**: upstream bug (connector: schema discovery and validation of `postgres-cdc` tables,
  validation of the Postgres sink), fixed upstream by #27173 and backported; and fork bug of the
  same class in the native engine (`cdc.engine = 'native'`), which has its own primary key
  queries that the upstream fix does not touch. Found on 2026-11-30 by the review of the upstream
  commits since `v3.1.2`.
- **Affected versions**: upstream `v3.1.2` (fixed on `main` on 2026-11-17, commit `1ee6e12cd0`);
  every fork build before rc12 (the first one with both commits below), with both engines.

## Symptom

Only for an upstream table whose primary key is declared with an `INCLUDE` clause. RisingWave
takes the INCLUDE columns for key columns: `CREATE TABLE .. (*)` derives the key `(a, b)`, a
table declared with the key `(a, b)` is accepted and one declared with the actual key `(a)` is
rejected (`Primary key mismatch`). The table then misses the changes that leave the upstream key
unchanged:

```sql
-- PostgreSQL
create table t (a int not null, b text, c int, primary key (a) include (b));
insert into t values (1, 'one', 10), (2, 'two', 20), (3, 'three', 30);

-- RisingWave
create table t_rw (*) from pg_source table 'public.t';   -- primary key (a, b) instead of (a)

-- PostgreSQL
update t set b = 'TWO' where a = 2;
delete from t where a = 3;

-- RisingWave
select a, b, c from t_rw order by a, b;
-- wrong:   (1, one, 10), (2, TWO, 20), (2, two, 20), (3, three, 30)
-- correct: (1, one, 10), (2, TWO, 20)
```

What is wrong depends on the engine and on the replica identity of the upstream table (observed
on a build without the fixes, GitHub Actions run 46397956671, job "INCLUDE primary key, before
the fixes"):

| Engine | Replica identity | Update of an INCLUDE column | Delete |
|---|---|---|---|
| Debezium | default | the previous row stays | the row stays |
| Debezium | `FULL` | the previous row stays | correct |
| native | default | the previous row stays | the row stays |
| native | `FULL` | correct | correct |

An update is applied as an upsert on the key of the RisingWave table: with `b` in that key, the
new row does not replace the previous one. With the default replica identity, a delete only
carries the upstream key (`a`): the key `(a, NULL)` matches no row. The rows of the native engine
with `FULL` were right only because its reader made the same mistake (see Cause) and sent the
update as a delete of the previous row followed by an insert.

The validation of an upsert Postgres sink compares the primary key of the sink with the same
query, so that a sink into a table with such a primary key should be rejected unless it declares
the INCLUDE columns in its key (from the code, not reproduced).

## Cause

`pg_index.indkey` lists every column stored in the index, the INCLUDE columns after the key
columns (the first `indnkeyatts`). Four queries read it as the list of the key columns:

- `DISCOVER_PRIMARY_KEY_QUERY` (`src/connector/src/connector_common/postgres.rs`), used by
  `CREATE TABLE .. (*)` with either engine and by the validation of the Postgres sink;
- `postgres.pk` (`validate_sql.properties` of the connector node), the validation of a table of
  the Debezium based engine;
- the validation of a table of the native engine
  (`src/connector/src/source/cdc/native/validate.rs`);
- the reader of the native engine (`src/connector/src/source/cdc/native/reader.rs`), which reads
  the primary key from the catalog when the replica identity is `FULL`, because all the columns
  are then flagged as key columns in the replication stream, to tell an update of the key (a
  delete and an insert) from an update.

With the default replica identity, the native reader uses the key columns flagged by `pgoutput`,
which do not include the INCLUDE columns (checked in the same run).

## Fix

All four read `pg_constraint.conkey` of the primary key constraint, which holds the constrained
columns only.

- Upstream #27173, commit `1ee6e12cd0`, cherry-picked unchanged as `0c048db2b3` on branch
  `fork/upstream-backports` (second batch of backports): the first two.
- Commit `8dd1199cfd` ("fix(cdc): exclude PostgreSQL INCLUDE columns from the primary key in the
  native engine") on branch `fork/pg-cdc-native-engine`: the last two, with one shared query.

**Existing tables are not repaired by the upgrade**: a table created from such an upstream table
keeps the key `(a, b)` and the rows it failed to replace or delete. After the upgrade, drop and
create again every CDC table whose upstream primary key has INCLUDE columns, together with what
depends on it (materialized views, sinks); the shared source, its slot and its publication are
kept. Until then, a table of the native engine on an upstream table with the replica identity
`FULL`, which was right, starts to keep the previous row at each update of an INCLUDE column,
like the other three cases. To list the upstream tables concerned:

```sql
select i.indrelid::regclass from pg_index i where i.indisprimary and i.indnatts > i.indnkeyatts;
```

## Tests

- `e2e_test/source_inline/cdc/postgres/postgres_primary_key_include.slt` (upstream): key and
  order of the key columns derived by `(*)`, rejection of a key with the INCLUDE column, with the
  Debezium based engine.
- `e2e_test/source_inline/cdc/postgres/postgres_native_engine_primary_key_include.slt`:
  validation, snapshot and streaming (updates of the INCLUDE column, delete, update of the key)
  with the native engine, with the default replica identity and with `FULL`.
- Both fail without the fixes and pass with them (run 46397956671), and are part of the step
  "Postgres CDC with both engines (SLT)" of the fork validation.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27173> for the upstream
code. The native engine only exists in the fork.
