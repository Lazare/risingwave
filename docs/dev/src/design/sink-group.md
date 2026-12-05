# Sink groups: shared connection pool and `last` sinks

Status: first version on branch `fork/postgres-sink-group` (base `v3.1.2`, independent of selective
barriers), Postgres sink only.

## Goal

Several sinks often write to the same Postgres database. Today each sink actor opens its own
connection, and the sinks are independent: nothing says in which order they write the data of an
epoch.

A sink group provides:

- **a shared connection pool**: the sinks of a group take their connections from one bounded pool
  per compute node, which also replaces broken connections;
- **`last` sinks**: a sink of the group can be declared last. It writes the data of an epoch only
  after every other sink of the group has committed that epoch. Typical use: a marker table that
  tells readers of the target database that the other tables are complete up to some point.

## Usage

```sql
CREATE CONNECTION pg_main WITH (
    type = 'postgres', host = '...', port = '5432', user = '...', password = '...',
    database = '...', pool.max_size = '4');

CREATE SINK orders_sink FROM orders WITH (
    connector = 'postgres', connection = pg_main, table = 'orders',
    type = 'upsert', primary_key = 'id');

CREATE SINK marker_sink FROM marker WITH (
    connector = 'postgres', connection = pg_main, table = 'marker',
    type = 'upsert', primary_key = 'id', sink_order = 'last');
```

- The group of a sink is its connection: the frontend adds the option `sink_group` (reserved,
  rejected when given by the user) to a sink that references a Postgres connection.
- Connection properties: `host`, `port`, `user`, `password`, `database`, `ssl_mode`,
  `ssl.root.cert`, `tcp.keepalive.*`, `pool.max_size` (default 4), `log_function` (see
  [Log function](#log-function)), `write_mode` (see [Write mode](#write-mode)). They cannot be
  repeated in the sink, except `write_mode`, whose value in the sink wins.
- `sink_order = 'last'` requires a connection. Several sinks of a group can be last; they are not
  ordered between themselves.
- A sink without connection behaves as before, with a private pool of one connection (it gains
  the reconnection described below).

## Connection pool

`sink/postgres_pool.rs`. One pool per process, group and connection settings, kept alive by the
sink writers that use it.

- A writer takes a connection for one chunk (one transaction) and gives it back. At most
  `pool.max_size` transactions run at the same time on a compute node for the group; the other
  writers wait.
- Statements are prepared once per connection and cached.
- A closed connection is dropped when it is taken from the pool and a new one is opened.
- When a write fails because the connection broke (or cannot be opened), the chunk is written
  again on another connection, up to 5 times with an exponential backoff (about 6 s), before the
  sink fails as before. The failed transaction is rolled back by Postgres, unless the failure
  happened during the commit: the chunk may then be written twice, which the sink already allowed
  (at-least-once).

## Write mode

`write_mode` (rc18), in the sink or in its connection (the value of the sink wins): `row` (the
default) or `batch`; any other value is refused when the connection or the sink is created.

- `row`: one prepared statement per row (`INSERT`, `INSERT .. ON CONFLICT`, `DELETE .. WHERE
  (pk) IN ((..))`), all pipelined in the transaction of the chunk. Postgres executes them one by
  one: about 0.75 ms per row was measured on a production workload, about 1300 rows/s per sink
  actor.
- `batch`: one statement per chunk and per kind of write, prepared once per connection, with one
  array parameter per column, in the same transaction:
  - append-only: `INSERT INTO t (cols) SELECT * FROM unnest($1::type1[], $2::type2[], ..)`;
  - upsert: the same `INSERT .. SELECT`, followed by the `ON CONFLICT` clause of the row statement
    (`DO UPDATE SET c = EXCLUDED.c, ..`, or `DO NOTHING` when every column is in the primary key);
  - delete: `DELETE FROM t WHERE k = ANY($1::type[])` for a primary key of one column,
    `DELETE FROM t AS "__rw_target" USING unnest($1::t1[], $2::t2[]) AS "__rw_keys"(k1, k2)
    WHERE "__rw_target".k1 = "__rw_keys".k1 AND ..` otherwise.

  The deletes run before the upserts, as in row mode. The rows of a chunk are those of row mode:
  for an upsert sink, the last operation of each key (see [Log function](#log-function)), so the
  keys of the upsert statement are distinct, as `ON CONFLICT DO UPDATE` requires; the counters of
  the log function are the same. An empty kind of write sends no statement. The reconnection and
  retry of a chunk are unchanged.
- **Types.** The array of a column has the type that Postgres gives to the parameter of that
  column in the row insert statement (the same type that binds the values in row mode; the base
  type of a domain, whose constraints are then checked by the insert), written
  `"schema"."type"[]`: built-in types (`int2/4/8`, `float4/8`, `numeric`, `bool`, `text`,
  `varchar`, `bytea`, `date`, `timestamptz`, `jsonb`, `uuid`, ...) and enums. Each value is
  converted exactly as in row mode, and a `NULL` is a `NULL` element. A column whose type is not a
  scalar (an array column: `unnest` would also expand the nested arrays; a composite type) is
  refused when the sink is created, with the advice to use `write_mode = 'row'`; there is no
  silent fallback.
- **Cost.** One execution per chunk and per kind of write instead of one per row; the arrays of a
  chunk are built in memory once, about the size of the chunk.

## Log function

`sink/postgres_log.rs`. When the connection sets `log_function`, every sink of the group calls it
after each committed batch (one chunk, one transaction):

```sql
CREATE CONNECTION pg_main WITH (..., log_function = 'audit.sink_log');
-- the sink then runs, after each commit:
SELECT "audit"."sink_log"($1::text, $2::text);  -- $1 = 'info', $2 = the content below
```

- First argument: the severity, `info`. Second argument: a JSON object with the target table
  (`<schema>.<table>`) and the number of rows of the batch by kind:
  `{"table": "public.orders", "upserts": 120, "deletes": 3}`.
  - An append-only sink counts `inserts`.
  - An upsert sink writes new and updated rows with `INSERT .. ON CONFLICT DO UPDATE` and cannot
    tell them apart: it counts `upserts` (inserted rows and the new version of updated rows) and
    `deletes`.
  - An upsert sink sends, for each key of the target table, only the last operation of the batch
    on it: an update that reaches the sink as a delete and an insert of the same key is one
    upsert, with no `DELETE`; a key inserted then deleted in the batch is one `DELETE`. The
    statements of a batch therefore touch each row at most once, and the counters count the
    statements sent. A column of the target table that the sink does not write keeps its value
    on such an update (it was reset by the `DELETE` before).
  - A counter that is zero is left out; a batch whose counters are all zero is not logged.
- The call runs after the commit, in its own statement: a log function may write even when the
  transaction that calls it is rolled back, so calling it inside the transaction of the batch
  could log a batch that is then rolled back. A failed call is reported as a warning in the
  RisingWave log; the sink does not fail (the batch is committed, and writing it again would
  duplicate it). A batch written twice after a connection failure during its commit (see above)
  may also be logged twice.
- The name is written as in SQL: `function` or `schema.function`, unquoted parts folded to lower
  case, double quotes around a part that is not a plain identifier; its syntax is checked at
  creation. The function takes `(text, text)`. Its arguments are bound parameters, never inlined
  in the statement.
- Events, logged with the same function and a content `{"event": ..., ...}`:
  - `CREATE CONNECTION` / `ALTER CONNECTION` (meta node, `validate_connection`) calls it once
    with `{"event": "initialization", "connection": "<name>"}` (the name is absent on `ALTER`).
    Any error of the Postgres server (missing function, error raised by the function) refuses
    the connection.
  - `CREATE SINK` (meta node, `Sink::validate`) calls it first, before any other check, with
    `{"event": "created", "sink": "<name>", "table": "<schema>.<table>"}`; an error refuses the
    sink. A sink without connection may set `log_function` in its own options: this call is then
    the test of its function. If a later check of the sink fails, it logs
    `{"event": "creation_failed", "sink": ..., "table": ..., "error": "<message>"}` with the
    severity `error`. A failure after the validation (later in the DDL) is not logged.
  - `DROP SINK`, and a sink dropped by a cascade, calls it with `{"event": "dropped", "sink": ...,
    "table": ...}` from the meta node, after the catalog deletion and before the actors of the
    sink are stopped. An error is a warning: the drop is not refused. A sink cancelled while it is
    still being created does not log its drop.
- The options of a connection are copied into its sinks when they are created: changing
  `log_function` with `ALTER CONNECTION` does not change the function of existing sinks.
- Without `log_function`, nothing is called.

## Ordering

`sink/sink_group.rs`. Each sink actor of a group is a member with a **frontier**: all its data of
epochs strictly lower than the frontier is committed in Postgres. The Postgres sink commits each
chunk before reading the next item of its log, so the frontier follows the log reader:

- a chunk of epoch `E` is read: the frontier becomes `E`;
- the barrier of epoch `E` is read: the frontier becomes `E + 1`.

Before writing a chunk of epoch `E`, a last sink waits until the frontier of every member that is
not last is greater than `E`. It is woken up by a notification when a frontier moves; there is no
polling.

Consequences:

- **A sink without data costs nothing and does not delay the last sinks.** It still receives every
  barrier from the in-memory buffer of its log store (even though the barrier of an empty epoch is
  no longer persisted), so its frontier advances in memory at every barrier, without any write to
  the state store or to Postgres.
- **A last sink writes after the end of the epoch.** It cannot know that the other sinks have
  nothing more for epoch `E` before they see the barrier of `E`: its data is delayed by at most
  one barrier interval when the others are idle, and by the time the slowest sink of the group
  needs to commit the epoch otherwise.
- A last sink without data does nothing.

### Membership

A last sink must also wait for the sinks that have not started consuming their log, in particular
after a recovery, where every sink replays the end of its log. The members are therefore
registered when the actors are spawned (`StreamActorManager::spawn_actor`), from the `sink_group`
option of the sink nodes of the fragment, with an empty frontier. All the actors of a recovery, or
of a reschedule, are spawned from the same barrier request, before any of them can read its log.
The registration is dropped with the actor.

**A sink being created does not hold back the last sinks.** The actors of a job being created
(added by their first barrier, or running in the partial graph of a snapshot backfill job, also
after a recovery) are registered as *joining* members, ignored by the last sinks until they have
caught up with the group: their frontier reaches both the time of their registration (`floor`) and
the highest frontier of the members already in the ordering. They take part in the ordering from
then on. Without this rule, a sink created with snapshot backfill, whose epochs are fake epochs
during the snapshot and committed (hence late) epochs while it consumes the upstream log, stopped
the last sinks of its group for its whole creation. The ordering does
not cover the table of a sink while it is being created: its rows are incomplete anyway.

**A last sink must be decoupled** (`sink_decouple`, the default for the Postgres sink): the
frontend rejects `sink_order = 'last'` otherwise. The wait of a last sink then only delays its own
log reader; it never holds the barriers. With the in-memory log store of a coupled sink, the
checkpoint barrier waits for the reader, so a last sink waiting for a member behind would stop the
barriers of the whole graph, and deadlock with a member that needs the epochs of the group to be
committed to progress (snapshot backfill).

A member late for any other reason (slow or failing target, sink rate limit 0, pause) holds back the
last sinks of its group until it has caught up, without stopping anything else. A warning is logged
when a last sink has waited 30 s without any member of its group making progress, with the sink and
the actor it waits for. A last sink that waits while the other members advance logs nothing.

## Placement

The pool and the ordering only work between sink actors of the same process, so the sinks of a
group always run on the same compute node:

- **Own fragment.** The `Sink` node of `CREATE SINK ... FROM t` normally shares its fragment with
  the scan of `t`, which is no-shuffle with `t` and therefore placed with the actors of `t` on all
  the nodes (the `resource_group` of the sink does not apply to it). For a sink of a group, the
  planner adds a shuffle before the sink (`StreamSink::create`), so that the sink has
  its own fragment.
- **Single worker.** When the meta node places a fragment that holds a sink of a group
  (`EnsembleActorTemplate::render_new`, used when the job is created, rescheduled or recovered),
  it only considers one worker of the resource group of the sink, chosen by
  `choose_sink_group_worker`:
  - the first time a group is placed, the worker is chosen by hashing the group with each worker
    (rendezvous hashing), so that the groups are spread over the workers;
  - the choice is remembered by the meta node and kept as long as the worker is available. A
    choice computed only from the set of workers could not both spread the groups and stay the
    same when a worker is added, and the sinks of a group are not always placed at the same time
    (a new sink, a reschedule of one job);
  - when the worker is lost, the recovery places every sink of the group again; the first one
    chooses another worker and the others follow;
  - the choice is only kept in memory: after a restart of the meta node, the recovery places all
    the jobs again with the same set of workers, so the sinks of a group agree again (possibly on
    another worker than before).

The parallelism of the sink is unchanged: its actors all run on that node. To choose the node,
give the sinks of the group a `resource_group` with a single compute node. The sinks of a group
must use the same resource group: the choice is made per group and resource group.

Not covered: a sink created before this rule keeps its placement until it is recreated.

## Guarantee and limitations

- **At-least-once ordering.** When a last sink writes epoch `E`, every other sink of the group has
  committed `E` at least once. After a recovery, a sink may replay epochs that the last sink has
  already written: its target table goes back in time for the keys of these epochs, then catches
  up. A strict order would require writing all the sinks of the group in one transaction.
- **One compute node per group.** The registry and the pool are local to a process, so the sinks
  of a group are all placed on one compute node, see [Placement](#placement). The write throughput
  of the group is the one of this node.
- **Same epochs.** Members are compared by epoch, so they must receive the same barriers: same
  database (a connection belongs to a database). A sink created with snapshot backfill only joins
  the ordering once it has caught up with the group (see [Membership](#membership)).
- **Sinks that sleep.** Sinks receive every barrier, also with selective barriers. If sinks were
  allowed to sleep, the registry would have to learn, for every barrier, that a sleeping sink is
  not part of it.
- Altering a connection does not move its sinks to another group or pool.

## Tests

- Unit tests of the registry (`sink_group.rs`) and of the pool sharing (`postgres_pool.rs`).
- Unit tests of the log function (`postgres_log.rs`): name parsing, counters, content.
- `e2e_test/streaming/sink_group/log_function.slt`: `CREATE CONNECTION` refused for a bad name, a
  missing function or a function that raises an error, and its initialization message; the
  `created` messages, a sink without connection refused by its function, a `creation_failed`
  message; the counters of an upsert sink, of a sink without connection and of an append-only
  sink after inserts, an update and a delete; the severity, no zero counter, no log for the sink
  of a connection without log function; the `dropped` messages of `DROP SINK` and of a cascade.
- Unit tests of the statements of `write_mode = 'batch'` and of the option (`postgres.rs`), and an
  ignored live test that writes the same chunks (every supported type, `NULL`s, an enum, a domain,
  a composite key, inserts, updates and deletes of the same keys in one chunk, an append-only
  sink) in row and batch mode into two tables and compares them, and checks that an array column
  is refused in batch mode.
- `e2e_test/streaming/sink_group/batch_writes.slt`: the same comparison through `CREATE SINK`, with
  the mode set in the connection and overridden by a sink, an aggregation (updates and deletes of
  the same keys in one chunk), an append-only sink, a wrong value and an array column refused.
- `e2e_test/streaming/sink_group/creating_member.slt` (run by the streaming SLT of the validation
  workflow, which has a Postgres server): a `last` sink receiving data keeps writing, and a
  materialized view keeps updating, while a new member of its group is created with a slow snapshot
  backfill; the creation completes and the `last` sink catches up; a coupled `last` sink is
  rejected.
- `scripts/sink_group/sink_group_test.py`: end-to-end test with a Postgres target. It checks the
  number of connections, the placement of the sinks on one compute node, the order (a trigger on the marker table records, for every marker
  write, whether the rows of the batch are present in the other tables, with a slow sink and kills
  of the compute node), the delay added to a last sink when the others are idle, and that nothing
  is written without traffic. `--no-last` is a control run where violations are expected.

### Results

One compute node (parallelism 4, debug build), local Postgres, barrier interval 1 s, 5 sinks (2
data sinks of the same table, one of them slowed down by 0.3 s per statement, 1 marker sink, 2
ping sinks), `pool.max_size = 3`.

| Check | Result |
|---|---|
| Postgres connections, sinks without / with the connection | 20 / 3 |
| Markers written before the rows of their batch, with `last` (30 to 41 batches per run, 1 to 5 kills of the compute node, selective barriers on and off) | 0 |
| Same, control run without `last` (16 batches) | 16 |
| Delay of a `last` sink after a normal sink of the same table, other sinks idle | p50 1 to 50 ms, max 1.0 s (one barrier interval) |
| Connections closed in Postgres, idle or in a transaction | sinks go on, no recovery of the graph |
| 30 s without traffic | 0 write to Postgres, 0 checkpoint with writes out of 30 |

With two compute nodes (parallelism 4 each): the upstream tables run on both nodes and the sinks
of the group on one, before and after the kills; 40 connections without the connection, 3 with it;
0 marker out of 33 written before its rows.

Loss of the compute node that runs the sinks (killed and not restarted, two nodes): all the sinks
of the group moved together to the other node about 64 s after the kill, then 5 batches were
written with no marker ahead of its rows; when the node came back, the sinks were again all on
one node.

Unit tests of the placement in `controller/scale.rs`: the choice is kept when workers are added
or come back, changes when the worker is lost, spreads the groups, and two sinks of a group
rendered with other jobs get the same single worker.

`scripts/selective_barriers/sink_chaos_test.py` (a sink without connection) still passes.
