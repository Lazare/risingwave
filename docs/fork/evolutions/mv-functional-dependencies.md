# Functional dependencies of materialized views in the catalog

| | |
|---|---|
| Kind | optimizer (functional dependencies), catalog |
| Branch | `work/keys-catalog-fds` (on `work/keys-full-outer-join`) |
| Status | prototype in rc18 |
| Variables | `streaming_mv_functional_dependencies`, `batch_mv_functional_dependencies` (false) |

## Summary

A job that reads a materialized view knew its primary key and, with
`streaming_extended_unique_keys`, the unique keys proven when the view was created. It did not
know the functional dependencies of the view: `g` determines `label` in a view that joins a
dimension on its key, a column computed by an injective function determines the key of the view
without being recorded as a key, a column is constant.

With `streaming_mv_functional_dependencies`, the functional dependencies of the plan of a new
materialized view are recorded in its catalog (at most 256, without those that its primary key
gives), next to its cardinality and its proven unique keys, by column id. The scans of the view
then get them when they read all the determining columns, in streaming plans (the same variable)
and batch plans (`batch_mv_functional_dependencies`): `*_reduce_group_keys` removes determined
columns from group keys, and with the extended unique keys a set of columns that determines a
key of the view is unique.

One derivation is added with it (under `*_extended_unique_keys`): in a left or right outer join
whose condition holds nothing but equalities and whose optional side is determined by its
compared columns, the compared columns of the other side alone determine the columns of the
optional side (two rows with the same values match the same row, or none). Before, only all the
columns of the other side together did. This is the dependency `g -> label` of a view that joins
a dimension on its key.

## Planning metadata only

The primary key, the distribution and the storage of the view do not depend on what is recorded.
The dependencies are stored in the cardinality of the table (`Cardinality`, field 1002), which
the meta node keeps as a protobuf blob: no schema migration, and a view created by another
version has none. A dependency that refers to a column that the table no longer has is dropped
when the catalog is read.

## Correctness

A recorded dependency is one that the planner derived for the rows of the view: it holds at
every barrier, as the proven unique keys do, and is used by the same rules, which replace an
operator with something equal at every barrier. Recording fewer dependencies (the limit) or
reading fewer (a scan that does not output a determining column) is always safe.

As for the proven unique keys, a job planned with the dependencies of a view relies on the
definition that the view had: replacing the query of a view (`ALTER MATERIALIZED VIEW .. AS`)
records the dependencies of the new query but does not plan the downstream jobs again.

## Tests

- Unit: `test_proven_unique_keys_round_trip` (the dependencies go through the cardinality).
- Planner: `mv_functional_dependencies.yaml`.
- Differential: `e2e_test/streaming/key_reduction.slt` (cases `m_*`).
