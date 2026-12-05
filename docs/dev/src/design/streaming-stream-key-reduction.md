# Reducing the physical stream key of streaming jobs

Status: decided on 2026-12-05 (section 9). A first version is implemented behind
`streaming_reduce_stream_key`: R2, R3 and the constants of R1, at the top of the plan of a
materialized view only (see `docs/fork/evolutions/stream-key-reduction.md` and
`rule/stream_key_reduction.rs`). The rest of this note describes the design as proposed. The keys and functional
dependencies of `streaming_extended_unique_keys`, `streaming_expand_branch_keys`,
`streaming_full_outer_join_keys` and `streaming_mv_functional_dependencies` are *planning facts
that hold at barriers*; this note is about the *stream key* that operators, exchanges and the
table of a materialized view physically rely on.

## 1. What a stream key must guarantee

The stream key `K` of a plan node is used by: the primary key of the table of a materialized view
or sink (`StreamMaterialize`, conflict behaviour `NoCheck`: an insert and a delete of the same key
are applied in the order received); the state tables of the operators above (a hash join stores
its input rows under `join key + input stream key`, a materialized-input aggregate and a top-n use
it to tell rows apart); every exchange (the hash dispatcher turns an update whose two halves go to
different actors into a delete and an insert).

Write `m[K]` for the value of the columns `K` in a message. `K` is a valid stream key of a stream
when, for every value `v`, the messages with `m[K] = v`, **in the order in which any consumer
receives them**, alternate insert, delete, insert... starting with an insert. A fragment runs as
several actors whose outputs are merged without any order between actors inside an epoch (barriers
align the epochs, and vnodes only move between actors at a barrier). The property therefore splits
into two conditions on the fragment that produces the stream:

- **(A) instant key, per actor.** In the output of one actor, at every instant, no two live rows
  have the same `K`, and when a row replaces another one with the same `K` the delete is emitted
  first.
- **(B) one actor per key value and epoch.** All the messages with `m[K] = v` inside one epoch are
  emitted by the same actor. With a fragment whose input is hash-distributed by columns `D`, this
  holds when `K` determines `D` *message by message*; it also holds for a singleton fragment and
  for an append-only stream (no delete to order).

Upstream RisingWave obtains (B) syntactically: the stream key of a join holds the join key, the
key of an aggregation is its group key, and `StreamExchange::new` asserts that the distribution
key of its input is within the stream key of that input ("the changes on the same stream key might
already be on different parallelism"). It obtains (A) by concatenation (the keys of both sides of
a join, the keys of every branch of a union and a branch number).

Two consequences frame everything below:

1. **A superset of a valid stream key is valid** (the classes are refined; a delete carries the
   columns of the row it deletes). Widening is always exact; it is what upstream does.
2. **A subset is valid only if (A) and (B) are re-proven for it.** A unique key proven "at
   barriers" gives neither: a row that moves between two actors inside an epoch is, for a moment,
   present twice or absent, and its delete and insert reach the consumer in any order.

## 2. Two kinds of facts

- **Message facts** hold for every message taken alone, whatever the time: a column is a pure
  expression of other columns of the same row (`c = e(K')`), a constant, an argument of a call of
  an injective function whose result is in the row, a column equal to another one because a filter
  or an inner join condition says so (`l.fk = r.k` in every output row of an inner join). If
  `K' -> c` is a message fact, the messages with the same `K'` are exactly the messages with the
  same `K' + c`: replacing `K' + c` by `K'` changes neither (A) nor (B).
- **State facts** hold for the rows live at one instant (or only at barriers): the primary key of
  a table determines its other columns, a side of a join is unique on the join columns, the group
  key of an aggregation determines its results. `pk -> x` does not make `pk` a valid key of a
  stream keyed by `(pk, x)` and distributed by `x`: an update of `x` is split between two actors.

A new plan property is needed: the **message dependencies** of a stream node, derived per
operator from message facts only (section 3). The existing `functional_dependency()` mixes both
kinds and cannot be used to reduce a stream key.

## 3. Where a reduction holds

For each case: the reduced key, why (A) and (B) hold, and what it saves.

| # | Operator | Reduction | Argument |
|---|---|---|---|
| R1 | any | drop from `K` a column that the rest of `K` determines by message dependencies: constants (a literal column grouped by, a filter `c = 1`), columns made equal by a filter or by the conditions of inner joins (transitively: `a.k = b.k AND b.k = c.k` keeps one of the three), pure expressions of other key columns | same message classes as `K` |
| R2 | `Project` | replace the key columns by an output column that is an injective call of them (`f(id, 'k1')`), or keep them hidden only if no such column exists | bijection between the values of `K` and of the call, message by message: same classes |
| R3 | `Union`, `Expand` + `Project` | use a column that tells the branches apart by a message fact (a different constant per branch, a call of an injective function with a different constant argument) instead of the added `$src` column or the `flag` | bijection with the branch number |
| R4 | full outer `HashJoin` + `Project` | `coalesce(l.k, r.k)` instead of `(l.k, r.k)` when the stream key of each side is within its join columns, the condition holds only the equalities, and no pair compared with `=` can be `NULL` on both sides | (B): a row with `coalesce = v` has `l.k = v` or `r.k = v`, and both sides are hashed by `k` to the same actor. (A): in that actor at most one row of each side has `k = v` at every instant (their own stream keys), so at most one output row; the executor emits the delete of the padded row before the insert of the matched row and conversely |
| R5 | append-only stream | any unique key proven for the rows (including the keys of sections 1 to 3 of the chantier, which hold at barriers) | no delete: (B) is void, and a set of rows that only grows and is unique at every barrier is unique at every instant |
| R6 | `Union` below an operator that needs a hash distribution | **widen** the stream key of the union with the required columns when they are not in it, so that its inputs are shuffled directly by them (`streaming_distributed_union` is blocked today when the required key is not within the stream key) | consequence 1: a superset is valid, and (B) holds for the new distribution because the key contains it. Costs a wider key between the union and the operator above; free when that operator is an aggregation or a top-n, whose output key is its group key |

Note on R4 and `NULL`s. The stream key that a full outer join has today is not a key either when
a left row whose join columns are all `NULL` and a right row whose join columns are all `NULL` are
both present and both sides are keyed by their join columns: both padded rows hold `NULL` in every
key column. For a join on one column compared with `=`, `coalesce(l.k, r.k)` collides in exactly
the same case, so it is as valid as the current key without any knowledge of `NULL`s; with several
columns it collides in more cases (`l = (1, NULL)`, `r = (1, NULL)`), and the condition on `NULL`s
is needed. The planner knows that a column is never `NULL` only from `NOT NULL` constraints of
tables and from filters: recording the columns of a materialized view that are never `NULL` in its
catalog (planning metadata, as its functional dependencies) would make R4, and the keys of full
outer joins, apply to joins of views.

## 4. Where it does not hold

- **A join on a column that is not in the key of its side.** `l JOIN r ON l.fk = r.k`, `r` keyed by
  `k`: the output key is `(l.pk, l.fk)`. `l.pk -> l.fk` is a state fact. An update of `l.fk`
  reaches the join as a delete in the actor of the old value and an insert in the actor of the new
  one; with `l.pk` alone as the key the consumer may see the insert first, and a materialized view
  keyed by `l.pk` would then lose the row. The join key must stay in the key. This is the main
  source of wide keys in chains of lookups (one more column per lookup), and it cannot be removed
  without changing the executors (see section 7).
- **Both sides' keys of an inner or outer join** when a side is unique on the join columns only at
  barriers (a proven key of a view, a union told apart by a column): (A) fails inside an epoch.
- **`coalesce` of a full outer join with another conjunct in its condition, or whose sides are not
  keyed by the join columns**: two unmatched rows with the same value, or two rows of one side with
  the same value in flight.
- **A unique key derived through an aggregation removed by `streaming_simplify_on_unique_key`**
  when the group key is not a message function of the input key (the projection keeps the input
  key, as today).
- **Any reduction across an exchange that is not determined by the reduced key**: (B).
- **Window functions, temporal and as-of joins, dynamic filters, `EMIT ON WINDOW CLOSE`**: left
  unchanged in a first version (their state and watermark handling use the key).

## 5. What it gives to `streaming_preserve_mv_key`

The top aggregation grouped by an injective call over merged union branches is kept today because
removing it changes the key of the view. With R2 and R3 the projection that replaces it is keyed
by the injective call itself (the call determines the key of the table and the constant of the
branch, message by message, hence the flag): `key_operator_depth` sees a group key that *is* the
stream key of the input, the aggregation is removed and the view keeps the same primary key. The
guard itself does not change; a proven-unique group key is still not enough.

## 6. Consequences

- **Primary key of new views.** With the variable on, a new materialized view may get a narrower
  primary key and fewer hidden columns. Its distribution key must be within the new key: the
  exchange before `StreamMaterialize` hashes by the reduced key (valid by (B) as restated: the
  assertion of `StreamExchange::new` becomes "the stream key determines the distribution key by
  message dependencies" instead of "contains").
- **State tables.** Join, top-n and materialized-input aggregate states of the same job are keyed
  by the reduced key: smaller keys, same number of rows. No executor change.
- **Backfill.** A job that reads a view backfills it in the order of its primary key and merges
  upstream changes by that key: unchanged logic, a shorter key. The reduced key is a real key of
  the table at every instant, which the backfill requires (a barrier-level key would not do).
- **Existing jobs and upgrade.** The plan and the tables of an existing job are stored by the meta
  node and never planned again: existing views keep their key. A new job that reads an old view
  uses the key in its catalog. The catalog format does not change. Dropping and recreating a view
  with the variable on changes its key, and with it what consumers see: `SELECT` by key, indexes,
  an upsert sink whose key is derived from the view, and batch lookup joins on the old key.
- **Sinks.** An upsert sink without an explicit `primary_key` derives its key from the stream key:
  left unreduced in a first version, unless the user asks for it.
- **Recovery, scaling.** Unchanged: vnodes move at barriers, which (B) already assumes.

## 7. Out of scope: order-insensitive consumers

The lookup-chain case of section 4 could only be reduced by making the consumer insensitive to the
order of a delete and an insert of the same key inside an epoch (a `StreamMaterialize` that buffers
an epoch and applies deletes that match the stored row, or an operator that re-keys with state).
This changes executors and what downstream jobs observe inside an epoch; it is a separate design.

## 8. Proposed implementation, behind `streaming_reduce_stream_key` (default false)

1. Property `message_dependency()` on logical and stream nodes, derived from message facts only
   (scan: none besides its predicate; filter: `a = b`, `a = const`; project: pure expressions and
   injective calls; inner join: its equalities; union and expand: per-branch constants; everything
   else: what passes through unchanged). A unit test per operator.
2. A function `reduce_stream_key(node)` applying R1 (closure under message dependencies, keeping
   the columns of the distribution key when the node is not followed by an exchange), used by
   `generic::*::stream_key()` behind the variable.
3. R2 and R3 in `Project::stream_key()` and in the stream rewrite of `Union` (no `$src` column when
   a discriminating column exists).
4. R4 in the stream rewrite of a full outer join followed by the projection of its merged columns.
5. R5 in `StreamMaterialize` only (the key of an append-only view).
6. R6 in `LogicalUnion::distributed_target` (its own variable: it widens a key).
7. The assertion of `StreamExchange::new` restated on message dependencies.
8. Tests: planner tests per case and per negative case of section 4; differential tests with
   updates of join keys, rows crossing branches, both sides of full outer joins, under several
   actors per fragment and with `streaming_parallelism` 1 and 4; the chaos and recovery suites of
   the fork validation; an in-place upgrade test (views created before keep their key).

Order proposed: 1, 2, 7, then R2+R3 (unblocks the top aggregation of section 5), R6, R4, R5.

## 9. Open questions for a decision

1. Scope of a first version: R1 to R3 only (pure relabelling of the same message classes, the
   lowest risk), or also R4 to R6?
2. R6 widens keys to save exchanges: acceptable although the chantier is about narrower keys?
3. Restating the upstream assertion (step 7) instead of keeping distribution keys syntactically
   inside stream keys: acceptable for a fork that tracks upstream?
4. Sinks: reduce the derived key of upsert sinks or leave them?
5. R4 on a single compared column without knowing that it is never `NULL` (as valid as the
   current key, see the note under section 3), or only with the proof?
6. Record the never-`NULL` columns of materialized views in the catalog (needed by R4 and by the
   keys of full outer joins over views)?

Decisions (2026-12-05): 1. R1 to R3 first, R4 to R6 later. 2. R6 accepted later, behind its own
variable. 3. The validity of an exchange is restated on message facts, never on
`functional_dependency()`. 4. The derived key of upsert sinks is not reduced. 5. No R4 without the
proof that a compared column is never `NULL`. 6. The never-`NULL` columns of materialized views are
recorded in the catalog.

Differences between the first version and section 8: no plan property was added. The facts are
computed where they are needed, on the logical plan rewritten for streaming, by one function
(`key_determined`), and a single projection at the top of the plan carries the reduced key; the
stream keys inside the plan are unchanged. The equalities of R1 are not used yet.

## 10. Joins whose side is keyed by its join columns up to constants (`streaming_reduce_join_stream_key`)

Approved on 2026-12-05, implemented in `rule::with_stream_key_without_constants`. (This is not R4
of section 3, the merged column of a full outer join, which is still not done.)

### What is not sound

"The other side is unique on the join columns" is a state fact when it comes from a key proven at
barriers, and it stays insufficient when all its messages come from one upstream actor in order.
A stream keyed by `(k, x)` may carry `+(k, x2)` before `-(k, x1)` inside an epoch: two different
values of its stream key, which nothing orders (the row of `k` was computed by two actors of the
job that made it, or by one actor that emitted them in that order). A join on `k` then holds two
live rows for `k` for a moment and emits `+(l, x2)` before `-(l, x1)`: with `l` as the key of its
output, a consumer keyed by it (`StreamMaterialize`, conflict behaviour `NoCheck`) writes the row
and then deletes it. The side must have a **valid stream key within its join columns**: rules (A)
and (B) of section 1 for that key, in the stream of that side.

### What is done

`generic::Join::stream_key` (upstream) already drops the stream key of a side from the key of the
join when it is made of join columns: for each compared pair it removes the column of one side
from the key and adds the column of the other one (`add_which_join_key_to_pk`). The only new
thing is to see that a side is keyed by its join columns when its stream key holds, besides them,
columns that hold **one constant in every message**: a table read with `id = 'x'` on its key, a
literal. `LogicalJoin::logical_rewrite_for_stream` then wraps that side in a projection of all its
columns whose stream key is the old one without the constant columns
(`generic::Project::reduced_stream_key`), and the upstream rule does the rest.

### Proof

Write `K` for the stream key of the side `r`, `C` for its constant columns, `J` for its join
columns, with `K \ C` within `J`.

1. **`K \ C` is a valid stream key of `r`.** Two messages agree on `K \ C` exactly when they agree
   on `K` (every message holds the same values in `C`: a conjunct `c = <constant>` of a filter or
   of the predicate of a scan that every row passed, a literal of a projection;
   `column_facts`, restricted to the simple types whose equal values are indistinguishable). The
   classes of messages are the same, so (A) and (B) hold for `K \ C` as they do for `K`. This is
   R1 of section 3, at a side of a join.
2. **(B) for the join.** Both inputs of a `StreamHashJoin` are hash-distributed by their join
   columns (`LogicalJoin::to_stream`, the exchanges enforced on `HashShard(join key)`): all the
   messages of both sides with one value `j` of the join columns reach the actor of `j`. The
   output key holds the join columns of the other side, as before.
3. **(A) in the actor of `j`.** The messages of `r` with `K \ C = v` reach the join in order (step
   1 and the exchange, which keeps the order of one upstream actor and, by (B) for `r`, receives
   one key value from one actor per epoch), so at every instant at most one row of `r` is live per
   value of `K \ C`, hence per value of `J` up to the join columns outside the key, which are in
   the output key through the other side. The state table of that side is keyed by its join
   columns then its stream key (`StreamHashJoin::infer_internal_and_degree_table_catalog`): one
   row per key, which the instant uniqueness guarantees.
4. **Deletes before inserts.** The executor handles one input chunk at a time, of one side, row by
   row in order (`HashJoinExecutor::eq_join_oneside`). For an update of the row of `r` (a delete
   then an insert of the same key): the delete emits `-(l, r_old)` for every matching `l`, and for
   an outer join `-(l, r_old)` then `+(l, NULL)` (`JoinChunkBuilder::with_match_on_delete`); the
   insert emits `+(l, r_new)`, and for an outer join `-(l, NULL)` then `+(l, r_new)`
   (`with_match_on_insert`). For one output key the sequence alternates, starting with the delete
   of the live row. A change of `l` is one delete or one insert of its own key. The two sides
   never interleave inside a chunk.
5. **Scaling and recovery.** Vnodes move between the actors of the join at a barrier
   (`barrier.as_update_vnode_bitmap` in `HashJoinExecutor`), so inside an epoch one actor owns a
   join value, which is all that (B) needs. After a recovery the job restarts from the state of a
   checkpoint barrier, at which every key holds at most one row; nothing in flight is kept.

### Consumers

A materialized view over such a join no longer has the key columns of that side as hidden columns
of its primary key. With `streaming_reduce_stream_key`, the constant join column that remains (a
join `ON 1 = 1`) is dropped too, and since rows distributed by constant columns are all on one
virtual node, the view is then distributed by its key (one exchange). The views that read it are
keyed accordingly; the prediction used by `streaming_preserve_mv_key`
(`key_determined(.., rewritten = false)`) goes through inner and left outer joins for that.
