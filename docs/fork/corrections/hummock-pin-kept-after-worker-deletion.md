# Hummock version pin of a deleted worker kept until the next restart of the meta node

- **Kind**: upstream bug (meta node; resource leak of the storage). Found by the review of the
  upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build before rc12. Fixed upstream on
  2026-11-30, on `main` and on the 3.1 release line (after `v3.1.2`).

## Symptom

From the code, not reproduced. Every worker (compute node, frontend, compactor) pins a Hummock
version while it runs. When a worker is deleted (it stops, or its heartbeat expires) and the
refresh of the cluster resources that follows fails (an error of the meta store), the pin of the
worker is never released while the meta node runs: the minimum pinned version stays where that
worker left it, so the objects that this version references are not collected even once
compaction has replaced them. The storage used in the object store grows until the meta node
restarts. The deletion of the worker
itself succeeds; the call only returns the error of the refresh.

## Cause

`ClusterController::delete_worker` (`src/meta/src/controller/cluster.rs`) refreshed the cluster
resources of the license manager (`update_cluster_resource_for_license`, which reads the meta
store and can fail) and returned on its error with `?` **before** sending the local notification
`WorkerNodeDeleted`. That notification is what makes the Hummock manager release the contexts
(pinned versions) of the worker. A restart of the meta node releases them
(`release_invalid_contexts` at startup).

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#28177, commit `9c6c6d0f15` of the 3.1
release line, the backport of #28174 `6bd970c54a` on `main`): the notification is sent first, the
refresh of the resources afterwards; an error of the refresh is still returned. Branch
`fork/upstream-backports`, cherry-pick `ac64a0f3ae`, applied without conflict.

## Tests

- Unit test (upstream): `controller::cluster::tests::test_delete_worker_notifies_on_resource_refresh_error`
  (meta), which makes the refresh fail with a trigger of the test database after the deletion
  and checks that the pin is released without a restart.
- GitHub run 46498787089 (branch alone on `v3.1.2`, and merged into the plan reduction branch).

## Upstream status

Fixed by <https://github.com/risingwavelabs/risingwave/pull/28174> (`main`) and
<https://github.com/risingwavelabs/risingwave/pull/28177> (release 3.1, after `v3.1.2`).

**After the upgrade**: nothing to do. The pins of the workers deleted before the upgrade are
released when the new meta node starts.
