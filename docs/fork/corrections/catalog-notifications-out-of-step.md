# Catalog of the frontend out of step with the DDL that changed it

- **Kind**: upstream bug (meta node and frontend; DDL errors and a partly applied catalog under
  concurrent DDL). Found by the review of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build before rc12. Fixed on upstream
  `main` on 2026-10-11, not backported to the 3.1 release line.

## Symptom

From the code, not reproduced. The meta node sends each catalog change to the frontends as
notifications, each with a version, and returns the version of the change to the frontend that
ran the DDL, which waits until it has applied that version before it returns to the client. Two
gaps:

- `CREATE MATERIALIZED VIEW` in the background (`SET BACKGROUND_DDL = true`) did not wait at
  all: the next statement of the session could fail with "not found" on the new view, or not
  see it in `rw_catalog` / `SHOW`.
- A change sent as several notifications (a relation and the default privileges of its owners,
  the delete and the add of a sink replaced by `ALTER`, a database and its `public` schema)
  took one version per notification, outside of a lock
  common to the change. The notifications of a concurrent DDL could come in between, so the
  frontends applied, and showed to queries, a catalog with half of a change.

## Cause

- `CatalogWriterImpl::create_materialized_view` (`src/frontend/src/catalog/catalog_service.rs`)
  only waited for the version of a foreground job.
- `CatalogController` (`src/meta/src/controller/catalog/*.rs`,
  `src/meta/src/controller/streaming_job.rs`, `src/meta/src/controller/user.rs`) called
  `notify_frontend` once per part of a change. The notifications to the storage nodes
  (`notify_hummock`, `notify_compactor`) also took versions from the same counter.

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27408, commit `642a453c61`), applied
without conflict: the parts of a change are published as one batch
(`FrontendNotificationBatch`) with consecutive versions, under the lock of the version
generator; the notifications to the storage nodes, and those of the worker nodes to the
frontends, carry the last published version instead of taking a new one (the observers of the
storage nodes accept a version equal to the previous one); the background
`CREATE MATERIALIZED VIEW` waits for its version. Branch `fork/upstream-backports`, cherry-pick
`d72f68d554`.

The fork changes no catalog notification of the meta node, so no fork code is left with one
version per part.

## Tests

- Unit tests (upstream), meta: `manager::notification::tests::test_frontend_notification_batch_assigns_consecutive_versions`,
  and the existing notification tests updated for the versions of the storage notifications.
- GitHub run 46498787089 (branch alone on `v3.1.2`, and merged into the plan reduction branch).

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27408> (merged
2026-10-11), not in `v3.1.2`.

**Upgrade**: no change of the protocol or of what the meta store holds, but the compute nodes and
the compactors must not run an older build than the meta node: their observers before this fix
panic on a notification whose version equals the previous one. Upgrade (and roll back) all the
nodes together, which a single-process deployment does anyway.
