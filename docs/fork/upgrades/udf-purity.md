# Upgrading a cluster created by rc4 to rc11: purity of user-defined functions

Applies to the first start of a build that contains `fork/upstream-udf-purity` (rc12 and later) on
a meta store written by a build that contained `fork/udf-volatility` (rc4 to rc11). A cluster that
never ran such a build, or a new cluster, is not concerned: nothing is translated.

See [the evolution note](../evolutions/udf-purity.md) for the feature itself.

## Why an upgrade step is needed

rc4 to rc11 stored the volatility declared in `CREATE FUNCTION` as an enum, in a proto field whose
number upstream now uses for something else (`unsafe_skip_materializing_exprs`). Read by the new
code without translation, a function declared `IMMUTABLE` would silently become impure again, and
any declared volatility, `VOLATILE` included, would read as "do not store the results". Nothing
would fail: only the plans of new streaming jobs would change. The meta node therefore translates
what is stored, once, when it applies the migration that introduces the upstream format.

## What the migration does

It runs inside `m20261103_000000_function_purity_options`, at the first start of the new meta
node, before the node serves anything.

1. Stored expressions. Every blob that can hold the call of a function is read:
   `fragment.stream_node` (the plans of all streaming jobs), the columns of tables, sources and
   sinks (generated columns, defaults), `index.index_items`, `source.watermark_descs`,
   `source.source_info`, `table.webhook_info`. A call of a function declared `IMMUTABLE` becomes
   `is_immutable` + `unsafe_skip_materializing_exprs`; a call with another declared volatility
   loses the old field. Nothing else in a blob changes, and a blob without such a call is not
   written.
2. Upstream's part: the columns `is_immutable` and `unsafe_skip_materializing_exprs` are added to
   the `function` table.
3. Function rows, from the entry `volatility` of the column `options`, which is removed:

| Declared with rc4 to rc11 | `is_immutable` | `unsafe_skip_materializing_exprs` | Behavior |
|---|---|---|---|
| scalar, WASM / JavaScript / Python / Rust / external, `IMMUTABLE` | true | true | unchanged: pure, results not stored |
| table function, same languages, `IMMUTABLE` | true | false | unchanged: pure (a table function has no result to store) |
| `LANGUAGE sql`, any clause | false | false | unchanged: inlined, the columns are not used |
| `STABLE`, `VOLATILE` or no clause | false | false | unchanged: impure |
| aggregate, any clause | false | false | unchanged: the clause was never used |

Streaming jobs that already run keep their plan and their state. New jobs that call the migrated
functions get the same plans as before for the same definitions.

The meta node logs, at INFO, one line per table and column with the number of rows read, the
number of rows rewritten and the number of calls translated
(`translated the user-defined function calls of the old volatility format`), and one line for the
functions (`translated the functions declared with the old volatility format`). No SQL text and
no object name is logged. The step is not applied again at the next start.

Cost: the blobs are read one at a time, twice for those that change (every blob is checked before
anything is written), so memory stays around three times the largest stream plan. That only
matters for plans that call WASM functions, since each call embeds the compressed module. The
walk itself is fast, even on a debug build: about 0.1 ms for a plan of 3 KiB with 22 calls, 5 ms
for a plan of 8 MiB with 8 calls of a WASM function of 1 MiB each. The time is dominated by the
round trips to the meta store: one statement per fragment and per table (internal state tables
included), two more for each one that changes. In the upgrade test (debug build, 20 fragments, 32
tables) the whole step takes 0.1 s; a cluster with a few thousand fragments and tables should
expect seconds to a few tens of seconds, once.

## Procedure

1. With the old binaries still running, take a meta backup (`risectl meta backup-meta`) **and** a
   dump of the SQL database of the meta store (`pg_dump`, or a copy of the sqlite file once the
   meta node is stopped). The dump is the rollback path.
2. Stop every node of the cluster. Do not upgrade node by node: see "Mixed versions" below.
3. Start the new binaries, the meta node first. Check its log for the lines above, or for an
   error.
4. Check the result, for instance (counts only):

```sql
SELECT type, language, is_immutable, unsafe_skip_materializing_exprs, count(*)
FROM rw_catalog.rw_functions GROUP BY 1, 2, 3, 4 ORDER BY 1, 2;
```

## If the migration fails

The migration refuses to guess: a blob that it cannot read (truncated, or not shaped like the
message it should be) is an error that names the table, the column and the id of the row, and the
meta node does not start.

- Postgres meta store: all the migrations of one start run in one transaction. After a failure
  the store is exactly as before, and the old binaries can be started again on it.
- sqlite and MySQL meta stores: there is no transaction. Every blob is checked before the first
  write, so a blob that cannot be read leaves the store untouched and the old binaries can be
  started again. A crash during the writes (power loss, kill) leaves a store that is partly
  translated: start the new meta node again, the migration resumes where it makes sense (it only
  touches what is still in the old format, and only adds the columns that are missing). Do not go
  back to the old binaries from that state other than by restoring the dump.

## Rolling back after a successful migration

The old binaries do not start on a migrated meta store (they do not know the migration that was
applied). Restore the dump of step 1 and start the old binaries. A meta backup taken by rc4 to
rc11 can only be restored by those binaries, not by the new ones: restore with the old binary,
then upgrade in place.

## Mixed versions

The old and the new formats use the same field number with different meanings, so nodes of both
kinds must not exchange function declarations or plans:

- a frontend of rc4 to rc11 connected to a new meta node would send declarations and plans in the
  old format after the migration has run. The new meta node refuses `CREATE FUNCTION` with a
  declared volatility from such a frontend ("the frontend is older than the meta node"), but it
  cannot check the plans of new streaming jobs;
- so: replace all the nodes together, and run no DDL until every frontend is on the new build.

Moving later to a build of upstream that contains #26733 needs nothing more, provided the cluster
went through a fork build with this migration first. Going from rc4 to rc11 straight to an
upstream build would skip the translation.

## What changes for SQL users

- `rw_catalog.rw_functions.volatility` no longer exists. Use `is_immutable` and
  `unsafe_skip_materializing_exprs`. `STABLE` and `VOLATILE` are accepted and not recorded: both
  show as `is_immutable = false`.
- New rejections at `CREATE FUNCTION` / `CREATE AGGREGATE`, all from upstream:
  - `IMMUTABLE` on an aggregate function (it was accepted and unused);
  - `WITH (always_retry_on_network_error = true)` on a WASM, JavaScript, Python or Rust function,
    and on a table function of an external server (the option was accepted and unused);
  - `IMMUTABLE` on a scalar function of an external UDF server without
    `always_retry_on_network_error = true`;
  - `unsafe_skip_materializing_exprs` on a SQL function or a table function, and
    `unsafe_skip_materializing_exprs = true` without `IMMUTABLE`.

## Declarations after the upgrade

Only the functions that existed at the upgrade are translated. A function created or created again
afterwards follows upstream's rule: `IMMUTABLE` alone no longer means "do not store the results".

| Function | What to write | Notes |
|---|---|---|
| `LANGUAGE sql` | nothing to change | inlined; do not add `unsafe_skip_materializing_exprs`, it is rejected |
| WASM, JavaScript, Python, Rust, scalar, `IMMUTABLE` | add `WITH (unsafe_skip_materializing_exprs = true)` | keeps the state size of rc11; without it the function is still pure, and its results are stored |
| table function, `IMMUTABLE` | nothing to change | accepted by this fork only; upstream rejects the clause. No option: a table function has no result to store |
| external UDF server, scalar, `IMMUTABLE` | add `WITH (always_retry_on_network_error = true, unsafe_skip_materializing_exprs = true)` | without the retry option the declaration is rejected |
| not `IMMUTABLE` (no clause, `STABLE`, `VOLATILE`) | nothing to change | the option cannot be set |

### A function created again without the option

A tool or a script that drops a function and creates it again with the statement used on rc11
(`CREATE FUNCTION ... IMMUTABLE`, no `WITH`) gets `is_immutable = true`,
`unsafe_skip_materializing_exprs = false`: pure, with stored results.

- Nothing fails: the statement is accepted, and the function is accepted wherever it was (filters,
  join conditions, aggregations, select lists).
- Materialized views, sinks and indexes that already exist keep their plan and their state: a
  plan holds its own copy of the calls, with the options they had when the job was created.
- A materialized view or a sink created afterwards, over a table that receives updates or
  deletes, stores the results of the calls that its plan evaluates in a projection (select list,
  grouping key, join key, argument of an aggregate) in an additional state table
  (`StreamMaterializedExprs` in its plan): more state, and one more operator, than the same
  definition had on rc11. Results are the same. A call evaluated inside a filter is not stored
  either way.
- To go back to the former plan, declare the function with the option and create the job again.

Which functions are in that case:

```sql
SELECT count(*) FROM rw_catalog.rw_functions
WHERE is_immutable AND NOT unsafe_skip_materializing_exprs AND type = 'SCALAR' AND language <> 'sql';
```
