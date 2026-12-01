# Panic of a node that subscribes to the meta node during DDL

- **Kind**: upstream bug (meta node; panic of the frontend or of another subscriber). Found by
  the review of the upstream commits after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build before rc12. Fixed on upstream
  `main` on 2026-11-17, not backported to the 3.1 release line.

## Symptom

From the code, not reproduced. A node that subscribes to the notifications of the meta node (at
its start, or when it reconnects after a restart of the meta node) first receives a snapshot of
the catalog, then the changes. When DDL ran at that moment, the snapshot could reach the node
before notifications that it already covers. The node then applied them a second time, and the
frontend observer panics on a catalog version that does not increase
(`resp version=.., current version=..`): the process aborts, which brings down every component
of a single-process deployment.

## Cause

`NotificationManager::notify_snapshot` (`src/meta/src/manager/notification.rs`) wrote the
snapshot directly into the channel of the subscriber, while the other notifications go through
the queue of the notification manager and are written by its task. A notification taken from
the database before the snapshot was read, but still in the queue, was written after the
snapshot. The observer of the subscriber only drops the notifications that the snapshot covers
when they arrive before it.

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27834, commit `5d7a0e1194`), applied
without conflict on top of #27408 (see `catalog-notifications-out-of-step.md`): the snapshot goes
through the same queue, behind every notification published before it was read. Branch
`fork/upstream-backports`, cherry-pick `e8ea83c707`.

Not taken: upstream #28014 (`f8887c9096`, merged on 2026-11-30, with a change of
`meta.proto`), which filters each part of the snapshot (catalog, worker nodes, mappings, Hummock
version, ...) on the meta node instead of the subscriber. Until it is taken, the parts other
than the catalog may keep a narrower form of this race (not analysed).

## Tests

- Unit test (upstream), meta:
  `manager::notification::tests::test_snapshot_arrives_after_notification_it_covers`.
- GitHub run 46498787089 (branch alone on `v3.1.2`, and merged into the plan reduction branch).

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27834> (merged
2026-11-17), completed by <https://github.com/risingwavelabs/risingwave/pull/28014>; neither is in
`v3.1.2`.
