#!/usr/bin/env bash
# Recovery of a job created with snapshot backfill that has caught up with its upstream.
#
# When the database recovers while the committed epoch of such a job equals the one of the
# database, the meta node recovers the job in the database graph, already connected to its upstream
# ("recovered creating snapshot backfill job <id> catch up with upstream already"), and waits for
# its backfill actors to report that they are done. The snapshot backfill executor must then report
# it on its first barrier, otherwise the job is never created.
#
# How the path is forced: the upstream table is idle, and the job only commits checkpoint epochs of
# the database once it replays its change log, so the job and the database can only have the same
# committed epoch when a periodic checkpoint of the database falls during the snapshot and the job
# is not handed off right after replaying it. Two knobs make this happen:
# - a backfill rate limit makes the snapshot last longer than a checkpoint interval (20 s: 1 s
#   barriers, checkpoint_frequency = 20);
# - `snapshot_backfill_finish_max_lagged_barriers = 0`: normally the job forces a checkpoint that
#   hands it off as soon as it collects a barrier with at most that many pending barriers; a
#   collected barrier counts itself, so with 0 the job is only handed off by the next periodic
#   checkpoint and stays caught up in the log store phase until then.
# The node is killed with kill -9 as soon as the progress shows the log store phase and every state
# table, the job's included, has the same committed epoch (`rw_hummock_snapshot`), which is the
# condition the meta node checks at recovery, then restarted. If the snapshot ends right before a
# checkpoint, the job is handed off before this state is seen: the job is dropped and created again
# (at most 3 attempts).
#
# Checks: (i) the restarted node took the path (log line above), (ii) the job is created within
# MAX_CREATION_S seconds after the restart, (iii) the materialized view equals the same query run in
# batch. Exits 0 only when all three hold.
#
# Usage: recovered_caught_up_job.sh <risingwave binary> <output dir>
# Needs `psql`. Starts `risingwave single-node` on the default ports.
set -uo pipefail

BIN=$1
OUT=$2
ROWS=${ROWS:-20000}
RATE_LIMIT=${RATE_LIMIT:-250}
MAX_CREATION_S=${MAX_CREATION_S:-180}
mkdir -p "$OUT"
printf '[streaming]\nsnapshot_backfill_finish_max_lagged_barriers = 0\n' > "$OUT/rw.toml"

NODE=
cleanup() { [ -n "$NODE" ] && kill -9 "$NODE" 2>/dev/null; true; }
trap cleanup EXIT

PSQL=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q)
log() { echo "$(date +%s) $*" | tee -a "$OUT/events.log"; }
start_node() {
  # <log name>
  "$BIN" single-node --store-directory "$OUT/store" --config-path "$OUT/rw.toml" > "$OUT/$1.log" 2>&1 &
  NODE=$!
  for _ in $(seq 1 180); do
    "${PSQL[@]}" -c 'select 1' > /dev/null 2>&1 && return 0
    sleep 1
  done
  echo "node did not start" >&2
  return 1
}
progress() {
  "${PSQL[@]}" -t -A -c "select progress from rw_catalog.rw_ddl_progress" 2>/dev/null | tr '\n' ' '
}
created() {
  "${PSQL[@]}" -t -A -c "select count(*) from rw_catalog.rw_ddl_progress" 2>/dev/null | grep -qx 0 \
    && "${PSQL[@]}" -t -A -c "select count(*) from rw_catalog.rw_materialized_views where name = 'mv1'" 2>/dev/null | grep -qx 1
}

start_node node1 || exit 1
"${PSQL[@]}" <<EOF || exit 1
alter system set barrier_interval_ms = 1000;
alter system set checkpoint_frequency = 20;
create table t1 (id int primary key, k int, v int);
insert into t1 select g, g % 100, g % 7 from generate_series(1, $ROWS) g;
flush;
EOF
TABLES_BEFORE=$("${PSQL[@]}" -t -A -c "select count(*) from rw_catalog.rw_hummock_snapshot")

MV1="select k, count(*) c, sum(v) s from t1 group by k"
SET="set streaming_parallelism = 2; set streaming_use_snapshot_backfill = true; set background_ddl = true; set backfill_rate_limit = $RATE_LIMIT;"
EXERCISED=no
for ATTEMPT in 1 2 3; do
  log "attempt $ATTEMPT: create mv1"
  "${PSQL[@]}" -c "$SET create materialized view mv1 as $MV1;" >> "$OUT/ddl.log" 2>&1 \
    || { log "create failed"; exit 1; }
  # Wait until the job is caught up in the log store phase. No statement that injects a barrier
  # (FLUSH, DDL) may run meanwhile, otherwise it forces a checkpoint that hands the job off.
  END_WAIT=$(( $(date +%s) + 600 ))
  while [ "$(date +%s)" -lt "$END_WAIT" ]; do
    P=$(progress)
    # distinct committed epochs, state tables
    E=$("${PSQL[@]}" -t -A -F' ' -c "select count(distinct committed_epoch), count(*) from rw_catalog.rw_hummock_snapshot" 2>/dev/null)
    echo "$(date +%s) $P| epochs, tables: $E" >> "$OUT/progress.log"
    if echo "$P" | grep -q 'LogStore' && [ "${E%% *}" = 1 ] && [ "${E##* }" -gt "$TABLES_BEFORE" ]; then
      log "caught up in the log store phase: $P, distinct committed epochs and state tables: $E"
      EXERCISED=yes
      break
    fi
    if created; then
      log "mv1 created before it was seen caught up in the log store phase"
      break
    fi
    sleep 0.5
  done
  [ "$EXERCISED" = yes ] && break
  "${PSQL[@]}" -c "drop materialized view if exists mv1;" >> "$OUT/ddl.log" 2>&1
done
[ "$EXERCISED" = yes ] || { log "the job was never seen caught up in the log store phase"; exit 1; }

log "kill -9 the node"
kill -9 "$NODE"
wait "$NODE" 2>/dev/null
RESTART=$(date +%s)
start_node node2 || exit 1
log "node restarted"

CREATED=no
while [ "$(date +%s)" -lt $((RESTART + MAX_CREATION_S)) ]; do
  echo "$(date +%s) $(progress)" >> "$OUT/progress.log"
  if created; then
    CREATED=yes
    break
  fi
  sleep 1
done
CREATION_S=$(( $(date +%s) - RESTART ))
log "creation done: created=$CREATED"
[ "$CREATED" = no ] && curl -s -m 20 http://localhost:5691/api/monitor/await_tree/ > "$OUT/await_tree_end.json"

PATH_TAKEN=no
grep -q 'recovered creating snapshot backfill job [0-9]* catch up with upstream already' "$OUT/node2.log" \
  && PATH_TAKEN=yes

DIFF=n/a
if [ "$CREATED" = yes ]; then
  DIFF=$("${PSQL[@]}" -t -A -c "select count(*) from mv1 m full outer join ($MV1) b on m.k = b.k where (m.k is null) or (b.k is null) or (m.c is distinct from b.c) or (m.s is distinct from b.s);" 2>&1)
fi

{
  echo "rows=$ROWS rate_limit=$RATE_LIMIT attempts=$ATTEMPT killed_caught_up_in_log_store=$EXERCISED"
  echo "path_taken=$PATH_TAKEN created=$CREATED creation_after_restart_s=$CREATION_S mv1_vs_batch_diff=$DIFF"
  echo "recovery_lines=$(grep -h -o -E 'recovered creating snapshot backfill job [0-9]+( catch up with upstream already)?' "$OUT/node2.log" | sort | uniq -c | tr '\n' ';')"
} | tee "$OUT/summary.txt"
[ "$PATH_TAKEN" = yes ] && [ "$CREATED" = yes ] && [ "$DIFF" = 0 ]
