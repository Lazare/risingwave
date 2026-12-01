# Purity of user-defined functions

| | |
|---|---|
| Kind | feature (SQL): upstream backport, with one fork extension |
| Branch | `fork/upstream-udf-purity` (replaces `fork/udf-volatility`) |
| Status | candidate for rc12; `fork/udf-volatility` was in rc4 to rc11 |
| Configuration | `IMMUTABLE` clause and `WITH (unsafe_skip_materializing_exprs = true)` of `CREATE FUNCTION` (false by default) |
| Upgrade | [from rc11 or earlier](../upgrades/udf-purity.md) |

## Summary

The fork used to store the `IMMUTABLE | STABLE | VOLATILE` clause of `CREATE FUNCTION` as an enum
of its own (`UdfVolatility`). Upstream then added its own mechanism
([#26733](https://github.com/risingwavelabs/risingwave/pull/26733)), which the fork now uses
instead: two booleans per function, shown in `rw_catalog.rw_functions`.

- `is_immutable`: the function was declared `IMMUTABLE`. Its calls are pure when their arguments
  are, so they are accepted where an impure expression is refused on a retract stream (a filter,
  an aggregate `FILTER`, a join condition) and the optimizer may move or duplicate them.
- `unsafe_skip_materializing_exprs`: the results of the function are not stored by the streaming
  job. A call in the select list of a job on a retract stream is otherwise evaluated once and its
  result kept in a state table (`StreamMaterializedExprs`), so that the retraction of a row
  carries the value that was inserted. False unless written, and only accepted on an `IMMUTABLE`
  function.

This differs from the former fork feature on one point: there, `IMMUTABLE` alone also meant that
the results were not stored. Now `IMMUTABLE` alone gives a pure function whose results are stored,
and `IMMUTABLE ... WITH (unsafe_skip_materializing_exprs = true)` gives the former behavior.
Functions declared before the upgrade keep the former behavior (see the upgrade note).

`STABLE` and `VOLATILE` are accepted and have no effect; they are no longer recorded. The column
`rw_functions.volatility` of the former fork feature is gone.

## What comes from upstream

Backported on the tag, upstream authorship kept:

- #26733 itself, the mechanism above, with its meta migration
  `m20261103_000000_function_purity_options` (two boolean columns in the `function` table);
- the planner test harness of #27263 (`CREATE FUNCTION` in planner tests), without its optimizer
  change.

Also on the branch: #26830 ("do not pushdown volatile predicate into aggregate"), which one planner
case of #26733 relies on, with one fork adaptation. Upstream keeps every impure predicate above an
aggregation, and counts `now()` as impure: a temporal filter on a group key would stay above the
aggregation, whose state would then no longer be bounded by the filter. In the fork a predicate
whose only impurity is `now()` is still pushed below the aggregation, as in v3.1.2; see the
correction note `volatile-predicate-pushed-below-aggregation.md`.

Upstream rules that come with it:

- `unsafe_skip_materializing_exprs = true` requires `IMMUTABLE`;
- an `IMMUTABLE` function of an external UDF server must set
  `always_retry_on_network_error = true`, and that option is rejected for the embedded languages
  (JavaScript, Python, WASM), which do not use it;
- SQL functions are inlined when they are bound: their purity is the one of their body, both
  columns stay `false`, and the option is rejected for them;
- aggregate functions reject `IMMUTABLE`.

## What the fork adds

Two things on top of the backport, each one removable on its own.

### 1. `IMMUTABLE` is accepted for table functions

Upstream rejects `IMMUTABLE` on a table function and treats every user-defined table function as
impure. Fork: the declaration is accepted and stored in `is_immutable`, and a call of such a
function is pure when its arguments are, as with the former enum. It can then be called in the
select list of a job on a retract stream.

Where: one commit, two match arms. `should_reject_function_behavior` in
`src/frontend/src/handler/create_function.rs` (the arm `(Immutable, Table)` no longer rejects) and
`ImpureAnalyzer::visit_table_function` in `src/frontend/src/expr/pure.rs` (the arm `UserDefined`
visits the arguments when the function is immutable). `unsafe_skip_materializing_exprs` has no
meaning for a table function (its results are never stored): it is rejected as upstream, and
stored as `false`.

If the commit is dropped: `CREATE FUNCTION ... RETURNS TABLE ... IMMUTABLE` fails, and a table
function already declared `IMMUTABLE` is impure again: a new job that calls it in a select list on
a retract stream is refused ("using an impure expression (user-defined table function ...)").
Jobs that already run are not affected.

### 2. Upgrade of the catalog written with the former enum

See the [upgrade note](../upgrades/udf-purity.md). The translation is part of the upstream
migration, so that a cluster created by this build has exactly the upstream meta store: same
columns, same proto fields, no migration that upstream does not know.

Where: `src/meta/model/migration/src/fork_udf_volatility_compat.rs`, called from
`m20261103_000000_function_purity_options.rs`; the encoded proto descriptors in `risingwave_pb`
(`FILE_DESCRIPTOR_SET`); a check in the meta node (`create_function` in
`src/meta/src/controller/catalog/create_op.rs`) that refuses a function sent by a frontend of an
older build. All of it can be removed once no cluster created by rc4 to rc11 remains to be
upgraded.

## How to declare a function

| Function | Declaration | Result |
|---|---|---|
| SQL (`LANGUAGE sql`), scalar or table | unchanged; `IMMUTABLE` is accepted and unused | inlined; purity of the body; `WITH (unsafe_skip_materializing_exprs ...)` is rejected |
| WASM, JavaScript, Python, Rust: scalar, deterministic | `IMMUTABLE ... WITH (unsafe_skip_materializing_exprs = true)` | pure, results not stored (what `IMMUTABLE` alone meant before) |
| same, results stored | `IMMUTABLE` | pure, results stored |
| same, not deterministic | no clause, `STABLE` or `VOLATILE` | impure: results stored in a select list, refused in a filter on a retract stream |
| table function, deterministic | `IMMUTABLE` (fork only) | pure; no option |
| external UDF server, scalar, deterministic | `IMMUTABLE ... WITH (always_retry_on_network_error = true, unsafe_skip_materializing_exprs = true)` | as the embedded languages; `IMMUTABLE` without the retry option is rejected |
| aggregate | no `IMMUTABLE` | rejected otherwise |

## Correctness / safety argument

`IMMUTABLE` is a promise of the user, as in PostgreSQL, and the planner cannot check it. If a
function declared `IMMUTABLE` is not deterministic and its results are not stored, a streaming job
can emit a retraction that does not match the row it inserted. This is why upstream calls the
option "unsafe" and leaves it off by default. A function whose determinism is in doubt should not
be declared `IMMUTABLE`, or at least should not set the option.

## Tests

- Unit tests: `test_udf_purity`, `test_udtf_purity` (`expr/pure.rs`), the tests of
  `fork_udf_volatility_compat` (on blobs encoded by rc11), `test_create_function` (meta catalog).
- Planner tests: `udf_purity.yaml` (upstream, with a fork case marked `(fork)`).
- SLT: `e2e_test/streaming/impure_expr_materialize.slt` (upstream),
  `e2e_test/streaming/udf_purity_fork.slt` (table functions),
  `e2e_test/udf/tests/scalar/wasm_volatility.slt` (WASM functions; the file kept its name).
- Upgrade in place from rc11 (`ci/scripts/udf_purity_upgrade.sh` and the workflow "UDF Purity
  Check", on the scratch branch `proto/udf-purity-ci`), with sqlite and Postgres meta stores:
  functions of every language and kind declared with every volatility by the rc11 binary, then
  the new binary on the same data. It checks the function catalog, the calls stored in the stream
  plans, that every job keeps running and its state tables, that the same definitions get the
  same plans, a generated column and a sink into its table, and functions declared again with and
  without the option.

## Limits and risks

- A wrong `IMMUTABLE` declaration is not detected.
- A function declared again after the upgrade with `IMMUTABLE` alone has its results stored by
  new jobs: more state than before, nothing fails.
- `STABLE` and `VOLATILE` are not recorded any more.

## Upstream relation

The mechanism is upstream's. `IMMUTABLE` table functions were left out of #26733 on purpose
("only supported for scalar functions"); the extension is not proposed upstream.
