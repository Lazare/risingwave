# Locality backfill through joins and computed columns

| | |
|---|---|
| Kind | optimizer rule (streaming) |
| Branch | `work/locality-backfill-precise-rule` (merged into the plan-reduction line) |
| Status | prototype in rc14 |
| Variables | `locality_backfill_through_joins` (true), `locality_backfill_through_expressions` (`order_preserving`) |

## Summary

Locality backfill (upstream, `enable_locality_backfill`, on by default, `locality_backfill_mode`
`auto` from 10 GiB of scanned tables or `always`) puts a locality provider above every operator
whose state is keyed by some columns (an aggregation by its group key, a join by its key, an over
window or a top-n by its partition), unless its input already delivers its rows grouped by those
columns. A provider buffers its whole input in a state table and re-emits it in the order of the
columns once everything below it has finished its backfill: the operator above then writes its
state in order instead of at random.

Upstream, only scans (by their primary key or an index), unions of such inputs and projections of
one column count as delivering that order: every operator above a join gets a provider that
buffers the whole output of the join. The fork adds two rules:

1. **A join delivers the order of its key.** A hash join already requires the locality of its key
   on both inputs (providers below it, or scans that have it), and it emits its rows in the order
   of that key. An operator above it whose columns **start with the join key, column by column in
   the order of the key**, uses that order instead of a provider above the join. A key column can
   be taken from either side for matched rows (they are equal), or be a column of the same side
   that is equal to it (each determines the other, for instance made equal by a join below). Rows
   padded with `NULL`s by an outer join are ordered by the columns of their other side only:
   those must start with the key, or be absent (all padded rows then form one group). Semi and
   anti joins use the columns of their kept side. Joins on a join on the same key, a `UNION ALL`
   of such joins (the upstream union rule then applies), aggregations, top-n and over windows by
   the join key lose the provider between them.
2. **Computed columns keep the order only when the planner proves it.** Upstream lets any
   deterministic expression of one column through (`k % 100`, `md5(k::varchar)`), although the
   rows of one value of `k % 100` come from many places of the order of `k`, and a hash scatters
   that order. With `order_preserving` only expressions proven strictly monotone in one column keep
   it: casts of integers to wider integers or to `numeric`, of `date` to a timestamp, adding,
   subtracting or multiplying an integer by a non-zero constant, negation, a constant prefix of a
   string. A provider goes above the others. The same test decides whether an index gives the
   order (upstream picks an index on `ts` for an aggregation grouped by `ts::date`): a
   monotone expression that is not strict, such as a cast of a timestamp to a date or
   `date_trunc`, does not qualify, so such an aggregation scans the table instead, with the
   default settings too (no provider placed).

## Configuration

| Variable | Values | Default |
|---|---|---|
| `locality_backfill_through_joins` | `true`, `false` (the upstream plans) | `true` |
| `locality_backfill_through_expressions` | `order_preserving`; `single_column` (the upstream behaviour); `none` (only plain columns) | `order_preserving` |

Both carry `SESSION_INIT` (see [Enabling a session variable](../README.md#enabling-a-session-variable))
and act when a streaming job is created; existing jobs keep their plans until they are recreated.
**Both defaults change plans of new jobs** (unlike most rules of this line, which are off by
default): with locality backfill, the join rule removes providers and the expression rule adds one
above an expression of a column that upstream let through and that is not strictly monotone; the
expression rule also stops the choice of an index for such an expression, whether or not
providers are placed. Set `true` /
`single_column` back to get the upstream plans.

## Why: measurements

Synthetic tables, a single node with 4 parallel units on a GitHub runner, release build, local
file system (`ci/scripts/locality_rule_bench.sh` on the scratch branch `proto/locality-rule-ci`,
runs 46844711337 and 46844899952, with a first version of the join rule that gives the same plans
for these views). Duration of `CREATE MATERIALIZED VIEW` (snapshot backfill, small changes running
on the tables meanwhile); "upstream" is the plan with a provider above the join, "fork" the plan
of the defaults, "off" no locality backfill:

| View | upstream | fork | off |
|---|---|---|---|
| aggregation by the join key over a join, 1.6 M rows | 25 to 29 s | 20 to 23 s | 39 to 47 s |
| the same, about 8 M rows | 153 s | 138 to 142 s | about 1100 s |
| aggregation by the key over a `UNION ALL` of two joins on it | 241 to 264 s | 228 to 232 s | over 40 min (stopped) |

The largest epochs were smaller with the fork plan too (for instance 81 k to 86 k rows against
149 k at 8 M rows). Every view was compared with its batch query at the end: no difference.

Order, not just grouping: a first version accepted any columns that determine the join key (a
unique key of one side). On an aggregation by such a key over a join on another column, that plan
took 575 to 597 s against 370 to 408 s with the upstream provider (and 527 to 570 s without
locality backfill): the groups were contiguous but arrived in the order of the join key, so the
aggregation wrote its state at random. Hence the rule on the order of the key.

Computed columns, on a node with little memory (aggregation by an expression of the join key over
a join, 2 runs each): `k % M` with few groups took 169 to 175 s with `single_column` (no provider)
against 63 to 65 s with a provider above it, 2.7 times slower; `md5(k::varchar)` was slower
without a provider too. `k * 2` (order-preserving: same plan with `single_column` and
`order_preserving`) took 117 s against 137 to 146 s with a provider.

## Correctness / safety argument

A locality provider forwards its input unchanged, only later and in another order; removing or
adding one changes when rows arrive, never which rows. The rules only decide where providers go;
the operators and their states are the same.

## Tests

Planner `locality_backfill_joins.yaml` (join types, key orders, padded sides, multi-column keys,
semi/anti, temporal and as-of joins, joins on joins, unions, rule off) and
`locality_backfill_expressions.yaml` (each expression family with the three values). Upstream
tests: `index_selection.yaml` "stream index selection with casted group key" no longer reads the
index (the cast to a date is not strictly monotone, see above); `explain_dot_format.yaml` only
changes in the ids it prints; no other planner test changes. End to end
`e2e_test/backfill/locality_backfill/through_joins.slt`: 13 views whose providers above joins are
removed, created during a rate-limited backfill with inserts, updates and deletes running, each
compared with its batch query (release, run 46859781749).

## Limits and risks

- `order_preserving` rejects monotone expressions that are not strict (`ts::date`,
  `date_trunc('day', ts)`, `k / 1000`): with hash distribution the rows of one of their values
  come from every vnode holding one of its source values, one run per vnode. Upstream accepts
  them, and also uses an index on the column for them; this case was not measured apart.

- Measured on a local file system only; with a remote object store the cost of random writes of
  the upstream plans is expected to be larger, not measured.
- A union where only some branches deliver the order still gets one provider above the whole union
  (a provider per failing branch is not implemented).
- The decision stays per job (`auto` / `always`): no estimate per provider of what it buffers
  against what it saves.

## Upstream relation

Not in upstream RisingWave v3.1.2. The join rule extends the upstream `try_better_locality` of
joins (which only handled the temporal filter); the expression rule restricts the upstream rule of
projections, behind a variable.
