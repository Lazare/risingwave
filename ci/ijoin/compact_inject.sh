#!/usr/bin/env bash
# Usage: compact_state_table.sh <state table id>
#
# Runs an exclusive manual compaction (L0, then L6) of the compaction group that holds the
# given state table, so that a test can then check that the rows below the watermark were
# reclaimed. Fails if no compaction of the table's SSTs could be observed.
#
# Why not `let <group> = ...` once and `./risedev ctl hummock trigger-manual-compaction -c
# <group>` later: the meta node merges small compaction groups periodically (every 600 s by
# default). When a merge removes the group between the lookup and the trigger, meta answers
# "No compaction_task is available" for a group that no longer exists, risectl only logs that
# error and exits with 0, no compaction runs, and the test fails later on rows that were never
# compacted. So the group is looked up right before each trigger, and the trigger counts as done
# only when the group is still the same afterwards and the SSTs that held the table were
# rewritten (or the table had none). Otherwise it is tried again, for about 20 seconds.
set -euo pipefail

table_id=${1:?state table id}

sql() {
  psql -h "${SLT_HOST:-${RISEDEV_RW_FRONTEND_LISTEN_ADDRESS:-localhost}}" \
    -p "${SLT_PORT:-${RISEDEV_RW_FRONTEND_PORT:-4566}}" -U root -d "${SLT_DB:-dev}" -X -Atc "$1"
}

group_of_table() {
  sql "SELECT id FROM rw_catalog.rw_hummock_compaction_group_configs WHERE member_tables @> '[$table_id]'::jsonb"
}

ssts_of_table() {
  sql "SELECT coalesce(string_agg(sstable_id::varchar, ',' ORDER BY sstable_id), '') FROM rw_catalog.rw_hummock_sstables WHERE table_ids @> '[$table_id]'::jsonb"
}

for attempt in $(seq 1 20); do
  group=$(group_of_table)
  ssts=$(ssts_of_table)
  if [[ -z "$group" ]]; then
    echo "table $table_id is in no compaction group" >&2
    exit 1
  fi
  if [[ $attempt == 1 ]]; then e2e_test/ijoin_race/merge_group.sh "$group" "$table_id"; fi
  output=$(./risedev ctl hummock trigger-manual-compaction --exclusive -c "$group" -t "$table_id" -l 0,6 2>&1) || {
    echo "$output" | tail -20 >&2
    exit 1
  }
  group_after=$(group_of_table)
  ssts_after=$(ssts_of_table)
  if [[ "$group_after" == "$group" && ( -z "$ssts" || "$ssts_after" != "$ssts" ) ]]; then
    exit 0
  fi
  echo "attempt $attempt: group $group -> $group_after, SSTs of table $table_id [$ssts] -> [$ssts_after]; triggering again" >&2
  echo "$output" | grep -a -E 'message:|Level [0-9]+:' | head -4 >&2 || true
  sleep 1
done
echo "no manual compaction of table $table_id could be observed" >&2
exit 1
