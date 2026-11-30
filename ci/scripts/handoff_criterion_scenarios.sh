#!/usr/bin/env bash
# Scenarios of the hand-off criterion of jobs created with snapshot backfill (scratch branch).
# Synthetic data only.
#
# Usage: handoff_criterion_scenarios.sh <scenario> <output dir>
# Runs `risingwave single-node` from $BIN, or from the image $IMAGE (docker, host network) when
# $BIN is empty. $RW_CONFIG_LINES is written to the configuration file.
#
# Scenarios:
#   join100   a materialized view of 99 chained full outer joins over an empty table, parallelism
#             1 (e2e_test/streaming/bug_fixes/stack_overflow_17342.slt): its graph processes
#             barriers slower than they come. Measures the creation time.
#   slowdb    the database graph is slow (a heavy materialized view on a table under constant
#             updates) and a light job on an idle table is created: it is caught up at once and
#             must be handed off although the barriers it collected wait for the commit of the
#             database graph.
#   overload  a slow job on a table under updates that it cannot follow, for LOAD_S seconds after
#             it enters the log store phase, then the updates stop: the lag warnings must appear
#             while the load lasts and stop after it.
set -uo pipefail

SCENARIO=$1
OUT=$(realpath -m "$2")
BIN=${BIN:-}
IMAGE=${IMAGE:-}
BARRIER_MS=${BARRIER_MS:-1000}
CKPT_FREQ=${CKPT_FREQ:-1}
MAX_CREATION_S=${MAX_CREATION_S:-900}
LOAD_S=${LOAD_S:-240}
mkdir -p "$OUT"
chmod 777 "$OUT"
printf '%s\n' "${RW_CONFIG_LINES:-}" > "$OUT/rw.toml"

PSQL=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q)
NODE=
PIDS=()
cleanup() {
  kill "${PIDS[@]}" 2> /dev/null
  if [ -n "$BIN" ]; then
    kill -9 "$NODE" 2> /dev/null
  else
    docker logs rw > "$OUT/node.log" 2>&1
    docker rm -f rw > /dev/null 2>&1
  fi
  true
}
trap cleanup EXIT
log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }

if [ -n "$BIN" ]; then
  "$BIN" single-node --store-directory "$OUT/store" --config-path "$OUT/rw.toml" > "$OUT/node.log" 2>&1 &
  NODE=$!
else
  docker rm -f rw > /dev/null 2>&1
  docker run -d --name rw --network host -v "$OUT:/out" "$IMAGE" single_node \
    --config-path /out/rw.toml --store-directory /data > /dev/null || exit 2
fi
for _ in $(seq 1 180); do
  "${PSQL[@]}" -c 'select 1' > /dev/null 2>&1 && break
  sleep 1
done
"${PSQL[@]}" -t -A -c 'select version()' | tee "$OUT/version.txt"
node_log() { if [ -n "$BIN" ]; then cat "$OUT/node.log"; else docker logs rw 2>&1; fi; }

"${PSQL[@]}" <<EOF || exit 1
alter system set barrier_interval_ms = $BARRIER_MS;
alter system set checkpoint_frequency = $CKPT_FREQ;
EOF

(while true; do
   echo "$(date +%s) $(timeout 10 "${PSQL[@]}" -t -A -c "select progress from rw_catalog.rw_ddl_progress" 2> /dev/null | tr '\n' ' ')" >> "$OUT/progress.log"
   sleep 1
 done) &
PIDS+=($!)
flush_probe() {
  (while true; do
     (t0=$(date +%s.%N)
      timeout 600 "${PSQL[@]}" -c "flush;" > /dev/null 2>&1
      echo "$(date +%s) $(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN{printf "%.2f", b-a}') $?" >> "$OUT/flush.log") &
     sleep 5
   done) &
  PIDS+=($!)
}
created() {
  "${PSQL[@]}" -t -A -c "select count(*) from rw_catalog.rw_ddl_progress" 2> /dev/null | grep -qx 0 \
    && "${PSQL[@]}" -t -A -c "select count(*) from rw_catalog.rw_materialized_views where name = '$1'" 2> /dev/null | grep -qx 1
}
wait_created() {
  # <name> <start>
  while [ "$(date +%s)" -lt $(($2 + MAX_CREATION_S)) ]; do
    created "$1" && return 0
    sleep 1
  done
  return 1
}

case "$SCENARIO" in
  join100)
    "${PSQL[@]}" -c "set streaming_parallelism to 1; create table t (v int);" || exit 1
    SQL="create materialized view mv as select count(*) from t"
    for i in $(seq 1 98); do SQL="$SQL full outer join t t$i using (v)"; done
    START=$(date +%s)
    log "create mv (foreground)"
    timeout "$MAX_CREATION_S" "${PSQL[@]}" -c "set streaming_parallelism to 1; $SQL;" >> "$OUT/ddl.log" 2>&1
    RC=$?
    END=$(date +%s)
    log "create returned rc=$RC after $((END - START)) s"
    RESULT="created=$([ $RC = 0 ] && echo yes || echo no) creation_s=$((END - START))"
    ;;
  slowdb)
    # `big` has a per-row amplification `amp`: 1 when `heavy` is created (cheap), then every
    # update sets it to AMP_UPDATE, so that each updated row changes AMP_UPDATE rows of `heavy`
    # and the barriers of the database graph become slow.
    ROWS=${ROWS:-100000}
    "${PSQL[@]}" <<EOF || exit 1
create table big (id int primary key, k int, amp int);
insert into big select g, g % 1000, 1 from generate_series(1, $ROWS) g;
create table small (id int primary key, v int);
insert into small select g, g from generate_series(1, 1000) g;
flush;
set streaming_use_snapshot_backfill = false;
create materialized view heavy as select k, count(*) c, sum(g) s from (select k, generate_series(1, amp) g from big) x group by k;
EOF
    (off=0; i=0; while true; do
       i=$((i + 1))
       timeout 600 "${PSQL[@]}" -c "update big set amp = ${AMP_UPDATE:-2000} + $((i % 2)) where id > $off and id <= $((off + ${UPDATES:-2000}));" > /dev/null 2>&1 &
       off=$(( (off + ${UPDATES:-2000}) % ROWS ))
       sleep 1
     done) &
    PIDS+=($!)
    flush_probe
    sleep 90
    log "flush latency before the creation: $(awk '{n++; t+=$2; if ($2>m) m=$2} END {printf "n=%d mean=%.2f max=%.2f", n, (n?t/n:0), m}' "$OUT/flush.log")"
    START=$(date +%s)
    log "create light (snapshot backfill, background)"
    "${PSQL[@]}" -c "set streaming_use_snapshot_backfill = true; set background_ddl = true; create materialized view light as select v % 10 r, count(*) c from small group by v % 10;" >> "$OUT/ddl.log" 2>&1
    if wait_created light "$START"; then C=yes; else C=no; fi
    END=$(date +%s)
    log "light created=$C after $((END - START)) s"
    RESULT="created=$C creation_s=$((END - START)) $(awk -v s="$START" -v e="$END" '$1>=s && $1<=e {n++; t+=$2; if ($2>m) m=$2} END {printf "flushes_during=%d mean_flush_s=%.2f max_flush_s=%.2f", n, (n?t/n:0), m}' "$OUT/flush.log")"
    ;;
  overload)
    ROWS=${ROWS:-50000}
    "${PSQL[@]}" <<EOF || exit 1
create table t1 (id int primary key, k int, v int);
insert into t1 select g, g % 1000, 0 from generate_series(1, $ROWS) g;
flush;
EOF
    rm -f "$OUT/stop_updates"
    (off=0; while [ ! -f "$OUT/stop_updates" ]; do
       timeout 300 "${PSQL[@]}" -c "update t1 set v = v + 1 where id > $off and id <= $((off + ${UPDATES:-3000}));" > /dev/null 2>&1 &
       off=$(( (off + ${UPDATES:-3000}) % ROWS ))
       sleep 1
     done) &
    PIDS+=($!)
    flush_probe
    sleep 20
    START=$(date +%s)
    log "create slow (snapshot backfill, background)"
    "${PSQL[@]}" -c "set streaming_parallelism = 2; set streaming_use_snapshot_backfill = true; set background_ddl = true; create materialized view slow as select k, count(*) c, sum(v + g) s from (select k, v, generate_series(1, ${AMPLIFICATION:-100}) g from t1) x group by k;" >> "$OUT/ddl.log" 2>&1
    for _ in $(seq 1 1800); do
      tail -1 "$OUT/progress.log" | grep -q LogStore && break
      created slow && break
      sleep 1
    done
    log "log store phase: $(tail -1 "$OUT/progress.log")"
    sleep "$LOAD_S"
    touch "$OUT/stop_updates"
    log "updates stopped"
    if wait_created slow "$START"; then C=yes; else C=no; fi
    END=$(date +%s)
    log "slow created=$C after $((END - START)) s"
    sleep 5
    RESULT="created=$C creation_s=$((END - START))"
    ;;
  *)
    echo "unknown scenario $SCENARIO"
    exit 2
    ;;
esac

node_log > "$OUT/node_snapshot.log"
{
  echo "scenario=$SCENARIO barrier_ms=$BARRIER_MS ckpt_freq=$CKPT_FREQ config=$(tr '\n' ' ' < "$OUT/rw.toml")"
  echo "$RESULT"
  echo "phases=$(awk -v s="${START:-0}" '$1>=s {p=$2; if (p!=last) {printf "%s@%d ", p, $1-s; last=p}}' "$OUT/progress.log" | head -c 800)"
  echo "hand-off lines:"
  grep -E 'start consuming upstream|start merging into database graph' "$OUT/node_snapshot.log" | cut -c1-260
  echo "lag warning lines: $(grep -c 'snapshot backfill job not catching up' "$OUT/node_snapshot.log")"
  grep -E 'snapshot backfill job (not catching up|catching up again|left the log store phase)' "$OUT/node_snapshot.log" | cut -c1-400
  echo "panics: $(grep -c panicked "$OUT/node_snapshot.log")"
} | tee "$OUT/summary.txt"
rm -rf "$OUT/store"
grep -q '^created=yes' "$OUT/summary.txt"
