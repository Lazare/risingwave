#!/usr/bin/env bash
# Triage of `e2e_test/streaming/join/interval_join.slt.part:182` (the left state row older than
# the watermark survives the manual compaction). Runs `e2e_test/streaming/join/main.slt` on a
# fresh risedev cluster, several times, and after each failure dumps the Hummock version and
# tries the manual compaction once more, to tell a missed compaction from a broken cleaning.
#
# Usage: ijoin_triage.sh <profile> <runs> <out dir> [mode]
#   mode `single` (default): only `join/main.slt` on each fresh cluster.
#   mode `prefix`: every streaming SLT file sorted before `join/main.slt` first (the load of the
#   validation run), then `join/main.slt`, once.
set -uo pipefail

PROFILE=${1:?profile}
RUNS=${2:?runs}
OUT=${3:?out}
MODE=${4:-single}
PORT=4577
mkdir -p "$OUT"
SUMMARY="$OUT/summary.txt"

psql_rw() { psql -h localhost -p $PORT -d dev -U root -X -Atq "$@"; }

fresh() {
  ./risedev k >/dev/null 2>&1 || true
  tmux -L risedev kill-server >/dev/null 2>&1 || true
  sleep 3
  rm -rf risingwave-test .risingwave/data/sqlite .risingwave/log/*.log
  ./risedev d "$PROFILE" >"$OUT/dev.log" 2>&1
}

# After a failure: what the version holds for the state table, then one more manual compaction.
diagnose() {
  local dir=$1 tid tname gid
  tid=$(psql_rw -c "SELECT id FROM rw_catalog.rw_internal_table_info WHERE job_name = 'interval_join_mv' AND name LIKE '%hashjoinleft%' ORDER BY id LIMIT 1")
  tname=$(psql_rw -c "SELECT name FROM rw_catalog.rw_internal_table_info WHERE job_name = 'interval_join_mv' AND name LIKE '%hashjoinleft%' ORDER BY id LIMIT 1")
  gid=$(psql_rw -c "SELECT id FROM rw_catalog.rw_hummock_compaction_group_configs WHERE member_tables @> ('[' || $tid || ']')::jsonb")
  {
    echo "table_id=$tid table=$tname group=$gid"
    echo "== rows"; psql_rw -c "SELECT * FROM $tname"
    echo "== watermark"; psql_rw -c "SELECT * FROM rw_catalog.rw_hummock_table_watermark WHERE table_id = $tid"
    echo "== groups"; psql_rw -c "SELECT id, member_tables FROM rw_catalog.rw_hummock_compaction_group_configs"
    echo "== ssts of the group"
    psql_rw -c "SELECT compaction_group_id, level_id, level_type, sub_level_id, sstable_id, min_epoch, max_epoch, total_key_count, stale_key_count, table_ids FROM rw_catalog.rw_hummock_sstables WHERE compaction_group_id = $gid ORDER BY level_id, sub_level_id"
    echo "== ssts holding the table (any group)"
    psql_rw -c "SELECT compaction_group_id, level_id, sub_level_id, sstable_id, table_ids FROM rw_catalog.rw_hummock_sstables WHERE table_ids @> ('[' || $tid || ']')::jsonb ORDER BY 1, 2, 3"
    echo "== retrigger"
    ./risedev ctl hummock trigger-manual-compaction --exclusive -c "$gid" -t "$tid" -l 0,6 2>&1 \
      | grep -a -E 'Level [0-9]:|message:' | head -8
    sleep 5
    echo "== rows after retrigger"; psql_rw -c "SELECT * FROM $tname"
  } >"$dir/diagnose.txt" 2>&1
  cat "$dir/diagnose.txt"
}

files=(e2e_test/streaming/join/main.slt)
if [[ $MODE == prefix ]]; then
  mapfile -t prefix < <(find e2e_test/streaming -name '*.slt' | LC_ALL=C sort | awk '$0 < "e2e_test/streaming/join/main.slt"')
  files=("${prefix[@]}" e2e_test/streaming/join/main.slt)
  echo "prefix of ${#prefix[@]} files"
fi

pass=0 fail=0
for i in $(seq 1 "$RUNS"); do
  dir="$OUT/run-$i"
  mkdir -p "$dir"
  start=$(date +%s)
  if ! fresh; then
    echo "run $i: cluster did not start" | tee -a "$SUMMARY"
    tail -30 "$OUT/dev.log"
    continue
  fi
  rc=0
  timeout 150m ./risedev slt -p $PORT -d dev "${files[@]}" >"$dir/slt.log" 2>&1 || rc=$?
  if grep -a -q 'interval_join.slt.part:182' "$dir/slt.log" && [[ $rc -ne 0 ]]; then
    verdict="FAIL at interval_join:182"
    fail=$((fail + 1))
    diagnose "$dir"
  elif [[ $rc -ne 0 ]]; then
    verdict="FAIL elsewhere (rc=$rc): $(sed 's/\x1b\[[0-9;]*m//g' "$dir/slt.log" | grep -a -m1 -E '^at e2e_test' || true)"
    fail=$((fail + 1))
  else
    verdict="PASS"
    pass=$((pass + 1))
  fi
  retries=$(grep -a -c 'interval_join.slt.part:182' "$dir/slt.log" || true)
  echo "run $i ($PROFILE, $MODE): $verdict, retries at :182 = $retries, $(( $(date +%s) - start )) s" | tee -a "$SUMMARY"
  ./risedev k >/dev/null 2>&1 || true
  # Keep the logs of the cluster for failing runs only.
  if [[ $verdict != PASS ]]; then
    mkdir -p "$dir/logs"
    cp .risingwave/log/*.log "$dir/logs/" 2>/dev/null || true
  fi
done
echo "$PROFILE $MODE: pass=$pass fail=$fail" | tee -a "$SUMMARY"
