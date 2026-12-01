# A dashboard request with worker type 0 stopped the meta node

- **Kind**: upstream bug (meta dashboard; panic). Found on 2026-12-01 on a test node: one HTTP
  request to the dashboard port restarted the whole node.
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc12 included. Fixed on upstream `main` on 2026-09-02, not backported to the 3.1
  release line.

## Symptom

```
GET http://<meta node>:5691/api/clusters/0
-- expected: an error, 0 is not a worker type
-- got: panic `unspecified worker type`; the meta node exits
```

In a `standalone` or `single_node` deployment the meta node is the process of the whole node:
every streaming job goes through a recovery, and the jobs in creation restart their backfill.
The dashboard port needs no authentication.

## Cause

`list_clusters` (`src/meta/src/dashboard/mod.rs`) accepted every value of the protobuf enum of
the worker types, `UNSPECIFIED` (0) included, and passed it to the catalog, whose conversion to
the type of the meta store is `unreachable!` for that value (`src/meta/model/src/worker.rs`).

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#26908, commit `593a736c55`): the handler
answers with an error for `UNSPECIFIED` as it does for an unknown number. Branch
`fork/upstream-backports`, cherry-pick `5231eaf7d9`, applied without conflict.

The other handlers of the dashboard that take a parameter in the path were read on 2026-12-01:
a value that does not parse is rejected by the HTTP layer, and none converts an enum this way.

## Tests

None specific (upstream added none): the change is covered by the build and by the review of
the handler.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/26908> (merged
2026-09-02), not in `v3.1.2`.
