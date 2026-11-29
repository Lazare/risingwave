#!/usr/bin/env bash
# Measures how long FLUSH takes on a table of the database graph while a job with a busy
# snapshot backfill reads that table. The snapshot backfill must not block its upstream during
# its snapshot: FLUSH should stay fast.
#
# Usage: snapshot_backfill_isolation.sh <risingwave binary> <output dir> <max flush seconds> [mode]
# mode: closed (default, the next write starts when the previous FLUSH returns), paced (one write
# and FLUSH every second whatever the previous one does, so that the load of the database is the
# same with and without the fix), idle (no write: only the creation of mv1 is timed).
set -euo pipefail

BIN=$1
OUT=$2
MAX_FLUSH=$3
MODE=${4:-closed}
mkdir -p "$OUT"

"$BIN" playground > "$OUT/node.log" 2>&1 &
NODE=$!
trap 'kill $NODE 2>/dev/null || true' EXIT

PSQL=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q)
for _ in $(seq 1 120); do
  "${PSQL[@]}" -c 'select 1' > /dev/null 2>&1 && break
  sleep 2
done

"${PSQL[@]}" <<'EOF'
create table t1 (id int primary key, v int);
insert into t1 select g, 0 from generate_series(1, 20000) g;
flush;
create materialized view probe as select count(*) c, sum(v) s from t1;
create table t2 (id int primary key, v int);
insert into t2 select g, 0 from generate_series(1, 100) g;
flush;
EOF

# Writes to t2 and times FLUSH in a loop. FLUSH waits for a barrier of the whole database, which
# the actors of t1 must collect too. t1 does not change, so that the change log that mv1 replays
# after its snapshot stays empty.
one_write() {
  t0=$(date +%s.%N)
  timeout 60 "${PSQL[@]}" -c "update t2 set v = v + 1 where id = $((RANDOM % 100 + 1)); flush;" > /dev/null 2>&1 || true
  t1=$(date +%s.%N)
  echo "$(date +%H:%M:%S) $(awk -v a="$t0" -v b="$t1" 'BEGIN{printf "%.2f", b-a}')" >> "$OUT/flush.log"
}
monitor() {
  if [ "$MODE" = idle ]; then
    while true; do sleep 60; done
  fi
  if [ "$MODE" = paced ]; then
    while true; do
      one_write &
      sleep 1
    done
  fi
  while true; do
    t0=$(date +%s.%N)
    "${PSQL[@]}" -c "update t2 set v = v + 1 where id = $((RANDOM % 100 + 1)); flush;" > /dev/null 2>&1 || true
    t1=$(date +%s.%N)
    echo "$(date +%H:%M:%S) $(awk -v a="$t0" -v b="$t1" 'BEGIN{printf "%.2f", b-a}')" >> "$OUT/flush.log"
    sleep 0.5
  done
}
monitor &
MON=$!
trap 'kill $MON $NODE 2>/dev/null || true' EXIT

sleep 10
echo "start $(date +%H:%M:%S)" > "$OUT/ddl.log"
# Two actors only, so that the job does not take every core of the runner: the measure is about
# back-pressure, not about CPU starvation.
"${PSQL[@]}" -c "set streaming_parallelism = 2; create materialized view mv1 as select id, count(*) c from (select id, generate_series(1, 15000) g from t1) s group by id;" >> "$OUT/ddl.log" 2>&1 &
DDL=$!
sleep 60
curl -s -m 20 http://localhost:5691/api/monitor/await_tree/ > "$OUT/await_tree_during.json" || true
wait $DDL
echo "end $(date +%H:%M:%S)" >> "$OUT/ddl.log"
sleep 5
kill $MON 2>/dev/null || true
curl -s -m 20 http://localhost:5691/api/monitor/await_tree/ > "$OUT/await_tree_after.json" || true

cat "$OUT/ddl.log"
start=$(awk '/^start/{print $2}' "$OUT/ddl.log")
end=$(awk '/^end/{print $2}' "$OUT/ddl.log")
echo "FLUSH durations during the creation of mv1 ($start - $end):"
touch "$OUT/flush.log"
awk -v s="$start" -v e="$end" '$1>=s && $1<=e' "$OUT/flush.log" | tee "$OUT/flush_during.log" | tr '\n' ' '
echo
max=$(awk 'BEGIN{m=0} {if ($2>m) m=$2} END{print m}' "$OUT/flush_during.log")
count=$(wc -l < "$OUT/flush_during.log")
echo "mode=$MODE creation_s=$(( $(date -d "$end" +%s) - $(date -d "$start" +%s) ))"
echo "flushes=$count max_flush_s=$max limit_s=$MAX_FLUSH"
grep -c 'progress update actor_id' "$OUT/node.log" | sed 's/^/progress_lines=/' || true
awk -v m="$max" -v l="$MAX_FLUSH" 'BEGIN{exit !(m <= l)}'
