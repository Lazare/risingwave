# Scan ranges on the primary key: rows returned twice, rows missing, and a panic

- **Kind**: upstream bug (optimizer and storage table, scan range pushdown of batch scans and of
  the snapshot backfill; wrong results and a panic). Found by the review of the upstream commits
  after `v3.1.2` (2026-11-30).
- **Affected versions**: upstream `v3.1.2` and every fork build up to the plan reduction release
  candidate rc10 included. Fixed on upstream `main` on 2026-11-04, not backported to the 3.1
  release line.

## Symptom

```sql
create table t (a int, b int, primary key (a, b));
insert into t values (0, 0), (1, 3), (1, 5), (1, 6), (2, 0), (null, 1);

-- overlapping OR arms: a row was returned once per arm
select * from t where (a = 1 and b > 5) or (a between 0 and 100);
-- wrong: (1, 6) twice      correct: 5 rows, each once

-- a row comparison longer than the primary key, or with a NULL field
create table s (a int primary key, b int);
insert into s values (0, 9), (1, 4), (2, 0);
select * from s where (a, b) > (1, 3);
-- wrong: (2, 0) only       correct: (1, 4), (2, 0)

-- IS NULL arm in a materialized view created with the snapshot backfill
create table n (a int, b int, c int, d int, primary key (a, b, c));
create materialized view m as select * from n where a is null or a = 1;
-- wrong: the rows with a NULL `a` missing from `m`

-- nothing comes after the largest key of a descending primary key
create table d (a int, b int, c int, primary key (a, b));
insert into d values (-2147483648, -2147483648, 1);
create materialized view md as select a, b, c from d order by a desc, b desc;
select * from md where a < -2147483648;
-- wrong: panic (assertion in `serialize_pk_bound`)      correct: no row
```

Also: for a range over the whole domain of a `smallint` or `bigint` key (`BETWEEN` its smallest
and its largest value), the width of the range, computed in the type of the key to decide whether
to split the range into points, overflowed.

## Cause

`Condition::split_to_scan_ranges` (`src/frontend/src/utils/condition.rs`) merged the ranges of
the arms of an `OR` only when their equality prefixes were identical, and its merge of bounds
compared prefixes of different lengths as if they were equal: overlapping ranges were scanned
twice, and a merged range could be too narrow. A row comparison was turned into a range over
fields that are not in the primary key or that are NULL (with a key shorter than the row, the
comparison itself was dropped and the boundary key excluded). The branch that the index selection
of streaming scans builds for a NULL key value was `= NULL`, which no row satisfies. In the storage table
(`src/storage/src/table/batch_table/mod.rs`), an excluded start bound was replaced by the next
key, which does not exist for a key encoded as all `0xff` bytes (the smallest value of a
descending column).

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27767, commit `c407b5907f`): scan
ranges are ordered and merged with a comparison of their bounds that handles prefixes and NULLs
(`ScanRange::cmp_start`, `ScanRange::union` in `src/common/src/util/scan_range.rs`), a row
comparison only bounds the prefix that belongs to the key and stops before a NULL field,
`IS NULL` arms become `IS NULL` branches, and an empty range replaces the missing next key.
Branch `fork/upstream-backports`, cherry-pick `2751331f5c`, applied without conflict; the merge
with the storage table of the fork (memory accounting of batch scans) is automatic and no fork
code builds key bounds by itself.

The rules of the fork that produce `OR` and `IN` predicates on key columns
(`OrRestrictionDeriveRule` and the related ones) go through the same function and get the
corrected ranges.

A materialized view created by a snapshot backfill with an `IS NULL` arm or a row comparison
pushed down on its key may lack rows: recreate it.

## Tests

- Unit tests of `scan_range.rs` (upstream).
- Planner: `range_scan.yaml`, `row_filter.yaml`, `backfill.yaml` (upstream).
- End to end: `e2e_test/batch/basic/range_scan.slt.part`,
  `e2e_test/batch/basic/row_filter.slt.part`,
  `e2e_test/backfill/snapshot_backfill/pk_predicate_pushdown.slt` (upstream).
- GitHub runs of 2026-11-30: 46397956593 (`fork/upstream-backports` alone on `v3.1.2`): unit and
  planner tests, the batch SLT in local and distributed mode, the snapshot backfill SLT; 46419125659
  (merged into the plan reduction pre-assembly: planner outputs unchanged, frontend, common and
  batch unit tests), and the same SLT. All passed.

## Upstream status

Fixed on `main` by <https://github.com/risingwavelabs/risingwave/pull/27767> (merged
2026-11-04), not in `v3.1.2`.
