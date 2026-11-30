#!/usr/bin/env bash
# Creates mv1, a heavy materialized view with snapshot backfill on t1, while t1 keeps being
# updated and probe, another materialized view on t1, keeps reflecting the updates. Measures the
# latency of FLUSH, how often probe changes (the main graph keeps committing checkpoints) and the
# creation time of mv1, then checks that mv1 equals the same query run in batch.
#
# Usage: review_26776_handoff.sh <scenario> <binary> <binary after restart> <output dir>
#          <rows of t1> <updated rows per second> <rows generated per row of t1>
# scenario:
#   load             no restart
#   kill-snapshot    kill -9 the node during the snapshot phase of mv1, restart it with the second
#                    binary (a recovery, or an upgrade in place when the binaries differ)
#   kill-logstore    the same during the log store phase
#   kill-both        kill during the snapshot phase, then again during the log store phase
#   kill-finishing   kill while mv1 is handed off to its upstream (progress `Upstream` or
#                    `Finishing`), KILL_DELAY_S seconds after the phase is first seen
# RW_CONFIG: optional configuration file for both nodes.
set -uo pipefail

SCENARIO=$1
BIN1=$2
BIN2=$3
OUT=$4
ROWS=$5
UPDATES=$6
AMPLIFICATION=$7
MAX_CREATION_S=${MAX_CREATION_S:-1500}
mkdir -p "$OUT"
CONFIG=()
if [ -n "${RW_CONFIG:-}" ]; then
  cp "$RW_CONFIG" "$OUT/rw.toml"
  CONFIG=(--config-path "$OUT/rw.toml")
fi

NODE=
PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null; kill -9 $NODE 2>/dev/null; true; }
trap cleanup EXIT

PSQL=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q)
start_node() {
  # <binary> <log name>
  "$1" single-node --store-directory "$OUT/store" "${CONFIG[@]}" > "$OUT/$2.log" 2>&1 &
  NODE=$!
  for _ in $(seq 1 180); do
    "${PSQL[@]}" -c 'select 1' > /dev/null 2>&1 && return 0
    sleep 1
  done
  echo "node did not start" >&2
  return 1
}
log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }

start_node "$BIN1" node1 || exit 1
"${PSQL[@]}" <<EOF
alter system set barrier_interval_ms = 1000;
alter system set checkpoint_frequency = 10;
create table t1 (id int primary key, k int, v int);
insert into t1 select g, g % 1000, 0 from generate_series(1, $ROWS) g;
flush;
create materialized view probe as select count(*) c, sum(v) s from t1;
flush;
EOF

# Updates of t1: one statement per second whatever the previous one does, so that the load is the
# same in every variant. A statement blocks while t1 is back-pressured.
(off=0; while [ ! -f "$OUT/stop_updates" ]; do
   (t0=$(date +%s.%N)
    timeout 300 "${PSQL[@]}" -c "update t1 set v = v + 1 where id > $off and id <= $((off + UPDATES));" > /dev/null 2>&1
    echo "$(date +%s) $(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN{printf "%.2f", b-a}') $?" >> "$OUT/update.log") &
   off=$(( (off + UPDATES) % ROWS ))
   sleep 1
 done) &
PIDS+=($!)
# FLUSH waits for a checkpoint barrier of the whole database, which t1 must collect.
(while true; do
   (t0=$(date +%s.%N)
    timeout 600 "${PSQL[@]}" -c "flush;" > /dev/null 2>&1
    echo "$(date +%s) $(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN{printf "%.2f", b-a}') $?" >> "$OUT/flush.log") &
   sleep 5
 done) &
PIDS+=($!)
# probe changes each time the main graph commits a checkpoint with updates of t1.
(while true; do
   echo "$(date +%s) $(timeout 10 "${PSQL[@]}" -t -A -c "select s from probe" 2>/dev/null)" >> "$OUT/probe.log"
   sleep 1
 done) &
PIDS+=($!)
(while true; do
   echo "$(date +%s) $(timeout 10 "${PSQL[@]}" -t -A -c "select progress from rw_catalog.rw_ddl_progress" 2>/dev/null | tr '\n' ' ')" >> "$OUT/progress.log"
   sleep 1
 done) &
PIDS+=($!)

sleep 30
MV1="select k, count(*) c, sum(v + g) s from (select k, v, generate_series(1, $AMPLIFICATION) g from t1) s group by k"
SET="set streaming_parallelism = 2; set streaming_use_snapshot_backfill = true;"
BACKGROUND=false
[ "$SCENARIO" != load ] && BACKGROUND=true
"${PSQL[@]}" -c "$SET explain create materialized view mv1 as $MV1;" > "$OUT/explain.txt" 2>&1
START=$(date +%s)
log "create mv1 background=$BACKGROUND"
"${PSQL[@]}" -c "$SET set background_ddl = $BACKGROUND; create materialized view mv1 as $MV1;" >> "$OUT/ddl.log" 2>&1 &
DDL=$!

# Waits until the progress of mv1 matches a pattern. Returns 1 when mv1 is created before.
wait_phase() {
  # <regex> <seconds>
  local end=$(( $(date +%s) + $2 ))
  while [ "$(date +%s)" -lt "$end" ]; do
    local p
    p=$(tail -1 "$OUT/progress.log" | cut -d' ' -f2-)
    if echo "$p" | grep -Eq "$1"; then
      log "phase reached: $p"
      return 0
    fi
    if "${PSQL[@]}" -t -A -c "select count(*) from rw_catalog.rw_ddl_progress" 2>/dev/null | grep -qx 0 \
       && "${PSQL[@]}" -t -A -c "select count(*) from rw_catalog.rw_materialized_views where name = 'mv1'" 2>/dev/null | grep -qx 1; then
      log "mv1 created before the phase $1"
      return 1
    fi
    sleep 0.5
  done
  log "phase $1 not reached"
  return 1
}
kill_and_restart() {
  log "kill -9 the node"
  kill -9 $NODE
  wait $NODE 2>/dev/null
  RESTARTS=$((${RESTARTS:-0} + 1))
  start_node "$BIN2" "node$((RESTARTS + 1))" && log "node restarted"
}

case "$SCENARIO" in
  kill-snapshot)
    wait_phase 'Snapshot \[[0-9]*[2-9][0-9]\.' 900 && kill_and_restart ;;
  kill-logstore)
    wait_phase 'LogStore' 1200 && kill_and_restart ;;
  kill-both)
    wait_phase 'Snapshot \[[0-9]*[2-9][0-9]\.' 900 && kill_and_restart
    wait_phase 'LogStore' 1200 && kill_and_restart ;;
  kill-finishing)
    if wait_phase 'Upstream|Finishing' 1200; then
      sleep "${KILL_DELAY_S:-0}"
      log "progress at kill: $(tail -1 "$OUT/progress.log" | cut -d' ' -f2-)"
      kill_and_restart
      EXERCISED=yes
    else
      EXERCISED=no
    fi ;;
esac

CREATED=no
END_LIMIT=$((START + MAX_CREATION_S))
while [ "$(date +%s)" -lt $END_LIMIT ]; do
  if "${PSQL[@]}" -t -A -c "select count(*) from rw_catalog.rw_ddl_progress" 2>/dev/null | grep -qx 0 \
     && "${PSQL[@]}" -t -A -c "select count(*) from rw_catalog.rw_materialized_views where name = 'mv1'" 2>/dev/null | grep -qx 1; then
    CREATED=yes
    break
  fi
  sleep 1
done
END=$(date +%s)
log "creation done: created=$CREATED"
[ "$CREATED" = no ] && curl -s -m 20 http://localhost:5691/api/monitor/await_tree/ > "$OUT/await_tree_end.json"
kill $DDL 2>/dev/null
wait $DDL 2>/dev/null
sleep 15

# Stop the updates, then compare mv1 with the same query in batch.
touch "$OUT/stop_updates"
sleep 5
kill "${PIDS[@]}" 2>/dev/null
for _ in $(seq 1 60); do
  pgrep -f "update t1 set" > /dev/null || break
  sleep 1
done
"${PSQL[@]}" -c "flush;"
DIFF=n/a
if [ "$CREATED" = yes ]; then
  # mv1 is keyed by k: compare it with the batch result row by row.
  DIFF=$("${PSQL[@]}" -t -A -c "select count(*) from mv1 m full outer join ($MV1) b on m.k = b.k where (m.k is null) or (b.k is null) or (m.c is distinct from b.c) or (m.s is distinct from b.s);" 2>&1)
fi
MV1_ROWS=$("${PSQL[@]}" -t -A -c "select count(*) || ' ' || sum(c) from mv1" 2>&1)

{
  echo "scenario=$SCENARIO rows=$ROWS updates_per_s=$UPDATES amplification=$AMPLIFICATION config=${RW_CONFIG:-none}"
  echo "created=$CREATED creation_s=$((END - START)) restarts=${RESTARTS:-0} exercised=${EXERCISED:-n/a}"
  echo "recovery=$(grep -h -o -E 'recovered creating snapshot backfill job [0-9]+ catch up with upstream already|recovered creating snapshot backfill job' "$OUT"/node[2-9].log 2>/dev/null | sort | uniq -c | tr '\n' ';')"
  echo "phases=$(awk -v s="$START" '$1>=s {p=$2; if (p!=last) {printf "%s@%d ", p, $1-s; last=p}}' "$OUT/progress.log" | head -c 600)"
  awk -v s="$START" -v e="$END" '$1>=s && $1<=e+5 {n++; if ($3!=0) f++; if ($2>m) m=$2} END {printf "flushes=%d failed_flushes=%d max_flush_s=%.2f\n", n, f, m}' "$OUT/flush.log"
  awk -v s="$START" -v e="$END" '$1>=s && $1<=e+5 {n++; t+=$2; if ($2>m) m=$2} END {printf "updates=%d max_update_s=%.2f mean_update_s=%.2f\n", n, m, (n ? t/n : 0)}' "$OUT/update.log"
  awk -v s="$START" -v e="$END" '$1>=s && $1<=e && $2!="" {if ($2!=v) {if (c) {g=$1-c; if (g>m) m=g}; c=$1; v=$2; n++}} END {printf "probe_changes=%d max_probe_stall_s=%d\n", n, m}' "$OUT/probe.log"
  echo "mv1_rows=$MV1_ROWS mv1_vs_batch_diff=$DIFF"
} | tee "$OUT/summary.txt"
[ "$CREATED" = yes ] && [ "$DIFF" = 0 ] && [ "${EXERCISED:-yes}" = yes ]
