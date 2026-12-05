# Sink groups for Postgres sinks

| | |
|---|---|
| Kind | feature (connector) |
| Branch | `fork/postgres-sink-group` |
| Status | integrated (`integration/v3.1.2`), present in rc4 to rc8; `write_mode` in rc18 |
| Configuration | `CREATE CONNECTION ... (type = 'postgres', pool.max_size = '4', log_function = '<schema>.<function>', write_mode = 'batch')`, sink options `connection`, `sink_order = 'last'`, `write_mode` |
| Design note | [`docs/dev/src/design/sink-group.md`](../../dev/src/design/sink-group.md) |

## Summary

Postgres sinks that reference the same Postgres connection form a group: they share one bounded
connection pool per compute node, and a sink of the group may be declared `last`, in which case it
writes the data of an epoch only after every other sink of the group has committed that epoch.

## Motivation

Several sinks often write into the same Postgres database. Upstream, each sink actor opens its own
connection (many connections for many sinks times their parallelism), a broken connection fails
the sink, and nothing orders the sinks: a reader of the target database cannot tell whether the
tables are complete up to some point. A marker table written last gives readers that point.

## What it does

```sql
CREATE CONNECTION pg_target WITH (
    type = 'postgres', host = '...', port = '5432', user = '...', password = '...',
    database = 'target', pool.max_size = '4');

CREATE SINK s_f FROM f WITH (
    connector = 'postgres', connection = pg_target, table = 'f',
    type = 'upsert', primary_key = 'id');

CREATE SINK s_marker FROM marker WITH (
    connector = 'postgres', connection = pg_target, table = 'marker',
    type = 'upsert', primary_key = 'id', sink_order = 'last');
```

- Pool (`sink/postgres_pool.rs`): one pool per process, group and settings; a writer takes a
  connection for one chunk; broken connections are replaced and the chunk is retried up to 5 times
  with backoff before the sink fails.
- Ordering (`sink/sink_group.rs`): each sink actor has a frontier (epochs strictly below it are
  committed in Postgres); a `last` sink waits, without polling, until every other member's
  frontier passes the epoch it is about to write.
- Placement: the sinks of a group get their own fragment and are placed on one compute node chosen
  by rendezvous hashing and remembered by the meta node, because the pool and the frontiers are
  local to a process.
- The Postgres sink checks its target table on a connection of the pool.
- Log function (`sink/postgres_log.rs`, since rc15): when the connection sets `log_function`,
  every sink of the group calls `SELECT <log_function>('info', <content>)` after each committed
  batch, where the content is a JSON object with the target table and the number of rows written
  by kind, zero counters left out: `inserts` for an append-only sink, `upserts` and `deletes` for
  an upsert sink (which cannot tell new rows from updated ones). No call when the batch wrote
  nothing. The call runs after the commit, outside the transaction of the batch, because a log
  function may write even when its transaction is rolled back; a failed call is only a warning.
  The same function logs events: `initialization` when the connection is created (an error
  refuses the connection), `created` first when a sink is created (an error refuses the sink;
  for a sink without connection, which may set `log_function` itself, this is the test of the
  function), `creation_failed` (severity `error`) when a later check of the sink fails, and
  `dropped` when a sink is dropped, also by a cascade (an error is only a warning).
- Upsert batches (since rc16): an upsert sink sends, for each key of the target table, only the
  last operation of a batch on it: no `DELETE` of a key written again in the batch; non-sink
  columns keep their value on such an update; the log counters count the statements sent.
- Write mode (since rc18): `write_mode = 'batch'` (in the sink or its connection, the value of the
  sink winning; default `row`) writes a chunk with one statement per kind of write instead of one
  per row: `INSERT .. SELECT * FROM unnest($1::type1[], ..)` with the `ON CONFLICT` clause of the
  row statement for upserts, `DELETE .. = ANY($1)` (one-column key) or a join with `unnest`
  (composite key) for deletes, deletes first, in the transaction of the chunk. The arrays have the
  types of the parameters of the row statement and the values are converted as in row mode; a
  column that is not a scalar (an array column) is refused when the sink is created. Same rows,
  same log counters, same retries.

## Configuration

- Connection type `postgres` with `host`, `port`, `user`, `password`, `database`, `ssl_mode`,
  `ssl.root.cert`, `tcp.keepalive.*`, `pool.max_size` (default 4), `log_function` (optional:
  `function` or `schema.function`, written as in SQL, arguments `(text, text)`; called at
  creation with an initialization message, which must succeed), `write_mode` (`row` or
  `batch`, since rc18; a sink may set its own value).
- Sink option `connection = <name>`; the frontend adds the reserved option `sink_group`.
- Sink option `sink_order = 'last'`, which requires a connection and a decoupled sink
  (`sink_decouple`, the default).
- A sink without connection keeps its behavior, with a private pool of one connection.

## Correctness / safety argument

The ordering is at-least-once: when a `last` sink writes epoch `E`, every other sink of the group
has committed `E` at least once. Members are registered when the actors are spawned, before any of
them reads its log, so a `last` sink also waits for sinks that replay their log after a recovery.
A sink being created is registered as a *joining* member and ignored by the `last` sinks until it
has caught up with the group (its frontier reaches its registration time and the highest frontier
of the members in the ordering); before this rule, a sink created with snapshot backfill stopped
the `last` sinks of its group for its whole creation. A `last` sink must be decoupled, so that its
wait never holds the barriers of the graph.
See the design note, sections "Ordering", "Membership" and "Guarantee and limitations".

## Status and versions

Integrated in `integration/v3.1.2`; present in rc4 to rc8.

## Tests

- Unit tests of the registry (`sink_group.rs`), the pool (`postgres_pool.rs`) and the placement
  (`src/meta/src/controller/scale.rs`).
- `scripts/sink_group/sink_group_test.py`: end-to-end test with a Postgres target (connections,
  placement, ordering under kills of the compute node, delay of a `last` sink, no writes without
  traffic; `--no-last` as a control run).
- `e2e_test/streaming/sink_group/creating_member.slt`: a `last` sink keeps writing while a new
  member of its group is created with a slow snapshot backfill.
- Unit tests of the log function (`postgres_log.rs`) and
  `e2e_test/streaming/sink_group/log_function.slt` (name checks, counters of an upsert and of an
  append-only sink, severity, no zero counter, no log without `log_function`, the
  `initialization`, `created`, `creation_failed` and `dropped` events, refusals by the function).
- Unit tests of the batch statements, an ignored live test comparing row and batch writes of the
  same chunks (every supported type, `NULL`s, an enum, a domain, a composite key), and
  `e2e_test/streaming/sink_group/batch_writes.slt` (the same comparison through `CREATE SINK`, the
  mode of the connection overridden by a sink, a wrong value and an array column refused).

## Limits and risks

- After a recovery a sink may replay epochs the `last` sink has already written: a strict order
  would need one transaction across all sinks of the group.
- All sinks of a group run on one compute node: the write throughput of the group is that node's.
- The log function adds one statement per committed batch and table. A batch written twice after a
  connection failure during its commit may be logged twice; a failed log call is not retried.
- Members are compared by epoch: same database. The table of a sink being created is not covered
  by the ordering until the sink has caught up.
- A slow or late sink that is not being created (slow or failing target, rate limit 0) holds back
  the `last` sinks of its group, and only them (a warning is logged after 30 s without progress in
  the group).
- Sinks created before the feature keep their placement until recreated; altering a connection
  does not move its sinks to another group.

## Upstream relation

Not proposed upstream. Upstream v3.1.2 has Postgres sinks with a connection per actor and no
ordering between sinks.
