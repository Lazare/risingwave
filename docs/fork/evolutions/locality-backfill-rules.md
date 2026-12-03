# Locality backfill through joins and computed columns

| | |
|---|---|
| Kind | optimizer rule (streaming) |
| Branch | `work/locality-backfill-precise-rule`, `work/locality-backfill-rule-refine`, `work/locality-provider-below-agg` (merged into the plan-reduction line) |
| Status | prototype in rc14 (refinements, monotone expressions and the aggregation rule in rc15) |
| Variables | `locality_backfill_through_joins` (true), `locality_backfill_through_expressions` (`order_preserving`), `locality_backfill_through_monotone_expressions` (true), `locality_backfill_skip_provider_below_materialized_agg` (false) |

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
   that is equal to it (made equal below: the same column through projections, an equality of a
   filter or of an inner join condition, a group key, equal in every branch of a union). Rows
   padded with `NULL`s by an outer join are ordered by the columns of their other side only:
   those must start with the key, or be absent (all padded rows then form one group). Semi and
   anti joins use the columns of their kept side. Joins on a join on the same key, a `UNION ALL`
   of such joins (the upstream union rule then applies), aggregations, top-n and over windows by
   the join key lose the provider between them.
2. **Computed columns keep the order only when the planner proves it.** Upstream lets any
   deterministic expression of one column through (`k % 100`, `md5(k::varchar)`), although the
   rows of one value of `k % 100` come from many places of the order of `k`, and a hash scatters
   that order. With `order_preserving` only expressions proven monotone in one column keep it.
   Strictly monotone: casts of integers to wider integers or to `numeric`, of `date` to a
   timestamp, adding, subtracting or multiplying an integer by a non-zero constant, negation, a
   constant prefix of a string. Monotone but not strictly (on by default,
   `locality_backfill_through_monotone_expressions`): `left(s, n)`, `substr(s, 1, n)`,
   `date_trunc`, a timestamp or timestamptz cast to a date, `floor`/`ceil`/`round`/`trunc`, an
   integer divided by a positive constant, `numeric` and float arithmetic with a finite constant
   that keeps the order. A provider goes above the others (hashes, `%`, casts to strings, `c - x`
   on numeric/float...). The same test decides whether an index gives the order: with the
   defaults, an aggregation grouped by `ts::date` reads an index on `ts`, as upstream does.

Refinements (rc15, `work/locality-backfill-rule-refine`):

- **Prefix of the columns** (`order_preserving` only): when only the first columns asked of a
  projection keep the order through it (plain columns or accepted expressions), the projection
  asks its input for that prefix instead of getting a provider. Every group of the full columns
  lies inside one run of the prefix, as for an operator grouped by a join key then other
  columns (`group by k, x + y` over a join on `k` no longer gets a provider, as `group by k, x`).
- **Constant columns** (whatever the variables): columns proven constant (literals, `c = const` filters and
  the other column facts of the fork) are left out of the columns asked; when all are constant
  (one group, such as the key of a cross join `on 1 = 1`), no provider is placed.
- **Shared sub-plans** (with `locality_backfill_through_joins`): a share passes the request to its
  input and keeps the locality when the input has it as it is (an aggregation, a join, a scan in
  the order of its key); otherwise a provider goes above the share as before, since a different
  input would change what every consumer of the share reads.

### No provider below an aggregation with materialized inputs

`locality_backfill_skip_provider_below_materialized_agg`, default false (opt-in per job). A hash
aggregation with a call that keeps its input in a state table (a materialized input: `min` or
`max` on an input that may retract rows, `first_value`, `last_value`, `string_agg`, `array_agg`,
`jsonb_agg`, percentiles, `mode`...) gets no locality provider when the one it would get buffers
anything else than a table scan (a join, a union, an aggregation, an expand...): the aggregation
then receives its input as the operators below produce it, at the pace of the barriers, instead of
the sorted re-emission of the whole buffered input in a few large epochs once every backfill below
is done. Only that aggregation loses the locality; the operators below keep their own.
`internal_last_seen_value` and value states (`count`, `sum`...) do not trigger it; top-n and over
window are not concerned.

Measured on GitHub runners (runs 46963824015, 46974436657, 46974957417; release build with the
read skip of new groups of the hash aggregation, see
[hash-agg-new-group-state-reads](hash-agg-new-group-state-reads.md); 2 runs per cell; synthetic
views: an aggregation with materialized inputs over a join, and over a `UNION ALL` of joins):

| Scale | Without provider (rule on) | With provider (default) |
|---|---|---|
| small (join of 2 M rows, union of 2.4 M rows, 6 GB node) | 0 to 20 % faster | median barrier latency 4 to 6 times lower; memory equal |
| heavy, join (4 M rows, 128-character strings, 3 GB compute node, state larger than memory) | 333 to 384 s, median barrier latency 1.1 s | 337 to 417 s, median barrier latency 0.2 s |
| heavy, union (4.8 M rows, same node) | 833 to 1015 s, median barrier latency 6 s, 2.7 to 2.9 M reads of the aggregation state | 458 to 657 s, median barrier latency 0.2 to 0.3 s, 0.64 M reads |

Without locality backfill at all, the same views took 12 to 17 times longer than either. The
provider is never much worse and much better on the union at scale, hence the default false:
turn the variable on for one job whose barrier latency does not matter and whose input is a join
of a modest size.

## Configuration

| Variable | Values | Default |
|---|---|---|
| `locality_backfill_through_joins` | `true`, `false` (the upstream plans) | `true` |
| `locality_backfill_through_expressions` | `order_preserving`; `single_column` (the upstream behaviour); `none` (only plain columns) | `order_preserving` |
| `locality_backfill_through_monotone_expressions` | `true`; `false` (only strictly monotone expressions, a provider above `ts::date`, `date_trunc`, `k / c`...) | `true` |
| `locality_backfill_skip_provider_below_materialized_agg` | `false`; `true` (no provider below a hash aggregation with materialized inputs when it would buffer anything else than a scan) | `false` |

All four carry `SESSION_INIT` (see [Enabling a session variable](../README.md#enabling-a-session-variable))
and act when a streaming job is created; existing jobs keep their plans until they are recreated.
**The defaults of the first three change plans of new jobs** (unlike most rules of this line,
which are off by default): with locality backfill, the join, prefix, constant and share rules
remove providers, and the expression rule adds one above an expression of a column that upstream
let through and that is not monotone. Set
`locality_backfill_through_joins = false` and `locality_backfill_through_expressions =
single_column` to get the upstream plans, except for constant locality columns, which are left out
whatever the variables (a provider on constant columns only would buffer its whole input as one
group).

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
`locality_backfill_expressions.yaml` (each expression family with the three values, each
monotone family with `locality_backfill_through_monotone_expressions` on and off),
`locality_backfill_constants.yaml` (constant columns, prefixes, shares) and
`locality_backfill_materialized_agg.yaml` (the aggregation rule). Upstream tests:
`index_selection.yaml` unchanged (the cast to a date is monotone, so the index is still read);
`explain_dot_format.yaml` only changes in the ids it prints; no other planner test changes. End
to end `e2e_test/backfill/locality_backfill/through_joins.slt`: 13 views whose providers above
joins are removed (release, run 46859781749), then views on the refinements and 2 more on monotone
expressions (`m_monotone_div`, `m_monotone_floor`; run 46946633889), created during a rate-limited
backfill with inserts, updates and deletes running, each compared with its batch query;
`materialized_agg.slt`: aggregations with materialized inputs over joins, a union of joins and an
expand, without a provider, compared with their batch queries.

## Limits and risks

- Monotone expressions that are not strict (`ts::date`, `date_trunc('day', ts)`, `k / 1000`)
  keep the locality by default: with hash distribution the rows of one of their values come from
  every vnode holding one of its source values, so behind a provider the operator may get a group
  in up to one run per vnode. Not measured apart; `locality_backfill_through_monotone_expressions
  = false` puts a provider above them. `date_trunc` from a day up and `timestamptz::date` are
  monotone except where a daylight saving change sets the clocks back across midnight (one group
  may then come back once).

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
