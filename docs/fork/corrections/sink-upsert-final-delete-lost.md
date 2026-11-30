# Upsert sink: the delete of a row updated in the same epoch was lost (stale row downstream)

- **Kind**: upstream bug (streaming, sink executor and chunk compaction), wrong result in the
  target of a sink. Found on 2026-11-30 by the review of the upstream commits that are not in
  `v3.1.2`; the situation it needs (a sink that reads its log store back from the storage) is
  the one of a sink that lags, is back-pressured or recovers.
- **Affected versions**: upstream `v2.7.0` (upstream #23581, 2025-11, "produce `Upsert` chunk
  in compaction for `SinkType::Upsert`") to `v3.1.2`, and every fork build before the backport.
  Fixed on upstream `main` on 2026-11-06, not backported to the 3.1 release line.

## Symptom

A row deleted upstream stays for ever in the target of an upsert sink, with the values it had
before its last update. It needs all of:

- a sink of type `upsert` (also the default of a sink without `type` over a non-append-only
  input) with a `primary_key` that contains the stream key of its input, without
  `force_compaction` (any connector; seen as a risk for the Postgres sinks);
- a log store (`sink_decouple`), read back from its storage: the sink lags by more rows than
  the log store buffers in memory (65536 per actor), or the job recovers before the sink
  consumed its log;
- an `UPDATE` then a `DELETE` of the same key in the same epoch, arriving at the sink in two
  chunks (two change events of a CDC table, two outputs of a join, two statements).

```sql
create table t (id int primary key, grp int, v int);
create materialized view m as select id, grp, v from t;
-- target table in Postgres: (id int, grp int, v int, primary key (id, grp))
create sink s from m with (connector = 'postgres', ..., type = 'upsert', primary_key = 'id,grp');
insert into t select i, 1, 0 from generate_series(1, 100) as s(i);
-- ... the sink stalls (its target is locked, or more than 65536 rows are waiting) ...
update t set v = v + 1 where id <= 100;     -- same epoch,
delete from t where id <= 100;              -- next chunk
-- ... the sink catches up, or the cluster recovers ...
select count(*) from m;                     -- 0
-- in Postgres: select count(*) from target;   wrong: 100 (with v = 0)   correct: 0
```

Only deletes are lost, and only the final one of a key: the rows of the target whose key still
exists upstream are right.

## Cause

The sink executor compacts twice. Before the log store, each chunk is compacted on the primary
key of the sink with upsert output, where an update becomes the insert of the new row (`U-`
`U+` gives `+ new`) and a delete stays `- row`. After the log store, the reader compacts each
chunk again (`NonAppendOnlyBehavior::should_compact_in_log_reader`), because the log store does
not keep the chunk boundaries: what it reads back from its storage merges the chunks of an
epoch (`LogStoreBufferItem::Flushed` ranges, and the whole log after a recovery).

The second compaction treated its input as a retract stream, where an insert followed by a
delete of the same key cancel out. But its input is the upsert output of the first one: the
insert `+ new` may overwrite a row that the target already holds, so `+ new` then `- new` is a
delete, not a no-op. Both were dropped, and the target kept the old row. Read from the memory
buffer of the log store, the two chunks stay apart and each is compacted alone, which is why a
sink that keeps up is not affected.

The same compaction with retract semantics was applied to inputs that are upsert streams
themselves (a sink or a keyed changelog over a CDC table source with `snapshot = 'false'`).

## Fix

Backport of the upstream fix (risingwavelabs/risingwave#27756, commit `98261fea9b`) and of its
prerequisite risingwavelabs/risingwave#26770 (commit `6659c8b5f9`, which also removes a
`static mut` shared between threads in the chunk compaction), on branch
`fork/upstream-sink-fixes` (from `v3.1.2`): commits `f29c9e2193` and `bdada6ec6d`. Fork builds
from rc11 of the plan reduction line.

`StreamChunkCompactor` takes the stream kind of its input. For an upsert input,
`ChangeBuffer::apply_upsert_op_row` keeps the final operation of each key, so a final delete
is always kept. The log reader of an upsert sink declares its input as upsert (the output of
the writer-side compaction), and the writer-side compactions and the keyed changelog pass the
kind of their own input.

The backport changes one accepted syntax: the planner now rejects `WITH c AS CHANGELOG FROM
<input> KEY (<columns>)` when `<input>` is an upsert stream (a CDC table source or another
non-append-only source read without materialization, a scan without snapshot, a union of such
inputs) and a `KEY` column is outside its stream key, since the deletes of an upsert stream
only carry the stream key ("KEY must be the same as or a subset of the stream key. Materialize
the input first to use other key columns."). `v3.1.2` accepted it, and tested it for a CDC scan
(`test_changelog_on_cdc_scan_enforces_hash_distribution`, adapted in commit `ad1a257edf`).
Existing jobs keep their plan, but such a statement can no longer be created. The replacement
is the one of the error message: materialize the input first (a table or a materialized view
over the source) and take the changelog of that, which accepts any `KEY`. A `KEY` equal to the
stream key or a subset of it, and a changelog without `KEY`, are accepted as before.

Adapted to `v3.1.2` where its code differs (keyed changelog without `DISTRIBUTED BY`, Iceberg
writer that compacts one chunk at a time, test helpers): see the message of `bdada6ec6d`.

Upgrade: no state or log store format changes, so the fix applies on restart without any
action, including to the log entries written before the upgrade and not consumed yet. It does
not repair a target that already holds stale rows. These are exactly the rows of the target
whose primary key no longer exists in the input of the sink (the materialized view or table it
reads); the rows whose key still exists are right. To detect them, compare the keys of the
target with the keys of that input (for example export the keys of the input and anti-join them
in the target database, or read the target from RisingWave with `postgres_query`). To repair,
delete those rows from the target once the sink has caught up, or empty the target and create
the sink again so that it writes its snapshot.

The same branch carries two CPU fixes of the same code: risingwavelabs/risingwave#27953
(commit `a2cf7b8f36`, cancelling a key in `ChangeBuffer` was linear in the size of the buffer,
quadratic for the epoch compaction of sinks whose primary key differs from the stream key or
with `force_compaction`) and risingwavelabs/risingwave#27514 (commit `848486d177`, the metrics
of the kv log store buffer were recomputed by a scan of its queues on every operation,
quadratic when a sink lags).

Merged with the fork's own change of `ChangeBuffer`
([upsert-equal-values-lost.md](upsert-equal-values-lost.md)): the no-op filter of
`into_records` keeps comparing with `identical`. It only sees keys that hold both an old and a
new row, which an upsert input never produces, so the two fixes do not interact: an upsert
input forwards every final insert, equal values included.

`fork/sink-append-only-force-compaction` is merged with this branch (merge `ee6e5b330b`): its
`force_compaction` path of append-only sinks passes the stream kind of its input to the
compactor; what such a sink emits is unchanged.

## Tests

- Upstream unit tests of the backport (`risingwave_stream`):
  `test_upsert_input_retains_final_operation` and `test_upsert_compaction_composes`
  (`common/compact_chunk.rs`, every sequence of up to four operations on two keys, compacted
  once or twice, against every initial state of the target),
  `test_recompact_writer_upsert_output_after_chunk_merge` (kv log store),
  `test_upsert_input_retains_delete` (sink executor, with and without `force_compaction`),
  `test_keyed_changelog_upsert_retains_delete` and
  `test_keyed_changelog_upsert_subset_key_preserves_distinct_changes`; planner tests
  `changelog.yaml` (upsert cases) and `iceberg_pk_index_input.yaml`.
- Fork end-to-end tests (commit `0795612e66`), on a native Postgres upsert sink whose primary
  key is a superset of the stream key of its materialized view, five rounds of 100 rows updated
  then deleted in one epoch: `e2e_test/sink/bug_fixes/upsert_final_delete_lagging.slt` (the
  target is locked until the log store only writes to its storage, then the sink catches up)
  and `e2e_test/sink/bug_fixes/upsert_final_delete_recovery.slt.serial` (the target is locked,
  then the cluster recovers).
- GitHub runs of temporary workflows (2026-11-30), branch alone on `v3.1.2`:
  - 46404922674: with the fix, both fork tests pass, as do the upstream `postgres_sink.slt`,
    `force_compaction_sink.slt` and `sink_into_table/*.slt`; with the sources of the commit
    before the fix (`f29c9e2193`), both fork tests fail on their last check (500 of the 500
    deleted rows still in Postgres for the lagging sink, 444 of 500 after the recovery); the
    unit tests of the backported code, the planner tests (upstream outputs) and the storage
    tests pass.
  - 46418261085: on the final head of the branch (`ad1a257edf`), the library tests of the main
    crates (2234), the planner tests and the storage tests pass.
  - 46406561804: `fork/sink-append-only-force-compaction` merged with this branch
    (`ee6e5b330b`): the unit tests of the stream crate (396) and `force_compaction_sink.slt`
    pass.
- The fork validation runs both fork tests in its step `sink-final-delete`
  (`scripts/selective_barriers/ci_validate.sh`).

## Upstream status

Fixed on `main` by risingwavelabs/risingwave#27756, merged on 2026-11-06, after the 3.1 release
branch; `v3.1.2` (2026-11-23) does not contain it.
