# Initial snapshot of a CDC table lost after a recovery before its first chunk

- **Kind**: upstream bug (streaming, CDC backfill; the whole initial snapshot of a table is
  silently skipped). Found by the review of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc10 included, with the Debezium engine as with the native engine of the fork (the
  backfill executor is shared). Fixed on upstream `main` on 2026-10-15, not backported to the 3.1
  release line.

## Symptom

A table is created from a shared CDC source (`CREATE TABLE ... FROM source TABLE '...'`). A
checkpoint is taken before the backfill has read its first snapshot chunk (the snapshot is
paused or rate limited, the upstream database is slow to answer, or the fragment is held by the
selective barriers of the fork), then the cluster recovers. After the recovery the backfill is
reported as finished and the table holds only the rows changed upstream since then: the rows
that existed before are missing, without any error.

## Cause

At each barrier the backfill persisted its state row, even without a snapshot cursor: the
primary-key cells of the row were then NULL (`CdcBackfillState::mutate_state`,
`src/stream/src/executor/backfill/cdc/state.rs`). `restore_state` rebuilt a cursor from those
cells, a row of NULLs, and the snapshot resumed with `WHERE (pk) > (NULL)`, which returns no
row: the end of the snapshot stream, so the backfill was marked as finished.

## Fix

Subset of the upstream fix (risingwavelabs/risingwave#27269, commit `5a2ba99659`), limited to
`state.rs`: an unfinished backfill without a cursor no longer persists a state row, and a state
row whose primary-key cells are all NULL (written before the fix) is restored as "no cursor", so
that the snapshot starts again from the beginning. The other part of the upstream commit, the
rebuild of the snapshot reader after a read error, is not taken: it rewrites the backfill loop
that the selective barriers of the fork also change, and its parallel variant depends on
risingwavelabs/risingwave#27055.

Branch `fork/upstream-backports`: commit `fc813e705f` (the subset, upstream author kept) and
commit `50865ca4a4` (fork tests).

A table whose backfill is still unfinished with such a state row repairs itself at the next
restart. A table whose backfill was already declared finished with an empty snapshot is not
repaired: it has to be created again (compare its row count with the upstream table).

## Tests

- Unit tests `executor::backfill::cdc::state::tests` (fork): no state row without a cursor, a
  row of the previous version restored as "no cursor". The upstream unit test of this case needs
  the mock snapshot errors of the reader rebuild and is not included.
- GitHub run of 2026-11-30: 46397956593 (`fork/upstream-backports` alone on `v3.1.2`): the two unit
  tests passed with the library tests of `risingwave_stream`.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27269> (merged
2026-10-15), not in `v3.1.2`.
