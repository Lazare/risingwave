# Panic on a stored definition that no longer parses

- **Kind**: upstream bug (meta and frontend; panic). Found by the review of the upstream commits
  after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc10 included. Fixed on upstream `main` on 2026-11-05, not backported to the 3.1
  release line.

## Symptom

The SQL text of a relation is stored in the catalog and parsed again later: when a relation is
renamed (its own definition and those of the relations that refer to it), when a view is read,
and when the name of the upstream table of a CDC table is extracted. A definition written by an
older version, or with a syntax that the parser no longer accepts (see
`is-distinct-from-precedence.md`), made these paths panic: the meta node or the frontend, hence
the whole process of a single node deployment.

## Cause

`alter_relation_rename` and `alter_relation_rename_refs` (`src/meta/src/controller/rename.rs`),
`extract_external_table_name_from_definition` (`src/meta/src/controller/utils.rs`) and
`Binder::resolve_view_relation` (`src/frontend/src/binder/relation/table_or_source.rs`) used
`expect` / `unwrap` on the result of the parser.

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27823, commit `d603a76cf7`): these
paths return an error that names the relation, without the SQL text nor the message of the
parser, which quotes it (a definition may hold connector secrets). Branch
`fork/upstream-backports`, cherry-pick `720795a457`, applied without conflict.

## Tests

- Unit tests (upstream): `controller::rename::tests::test_rename_with_unparsable_definition`
  (meta), `binder::relation::table_or_source::tests::test_view_with_unparsable_sql` (frontend).
- GitHub runs of 2026-11-30: 46397956593 (`fork/upstream-backports` alone on `v3.1.2`): both unit
  tests passed; 46419125659 (merged into the plan reduction pre-assembly): the frontend one passed.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27823> (merged
2026-11-05), not in `v3.1.2`.
