#!/usr/bin/env bash
# Synthetic reproduction of a stall of the database graph while several materialized views are
# created concurrently with snapshot backfill on shared upstream tables, with a burst of changes
# on these upstream tables during the creation.
#
# It runs a single-node RisingWave from a container image and records, every few seconds:
# - the commit lag of the database graph (age of the newest committed row of a heartbeat table),
# - the resident memory of the process,
# - the progress of the jobs being created (`rw_ddl_progress`),
# - a filtered scrape of the metrics endpoint,
# and, while the commit lag is above a threshold: the await tree, the diagnose report and a heap
# profile.
#
# Usage: stall_root_cause.sh <image> <output dir>
# Knobs (environment): SELECTIVE (on|off), BARRIER_MS, CKPT_FREQ, ROWS_A, FANOUT, BURST_ROWS,
# BURST_DELAY, JOBSET (space separated list among h1 h2 l1 l2 l3), SINK (0|1), MAX_MINUTES,
# EXTRA_CONFIG (lines appended to the configuration file), SNAPSHOT_BACKFILL (true|false).
set -uo pipefail

IMAGE=$1
OUT=$(realpath -m "$2")
SELECTIVE=${SELECTIVE:-on}
BARRIER_MS=${BARRIER_MS:-2000}
CKPT_FREQ=${CKPT_FREQ:-15}
ROWS_A=${ROWS_A:-200000}
FANOUT=${FANOUT:-8}
BURST_ROWS=${BURST_ROWS:-200000}
BURST_PASSES=${BURST_PASSES:-2}
MAX_CREATING=${MAX_CREATING:-12}
BURST_DELAY=${BURST_DELAY:-30}
JOBSET=${JOBSET:-h1 h2 l1 l2 l3}
SINK=${SINK:-0}
MAX_MINUTES=${MAX_MINUTES:-60}
STALL_S=${STALL_S:-60}
SNAPSHOT_BACKFILL=${SNAPSHOT_BACKFILL:-true}
EXTRA_CONFIG=${EXTRA_CONFIG:-}
# A binary to run instead of the one of the image (same container, same libraries).
BIN_OVERRIDE=${BIN_OVERRIDE:-}
# `[streaming] snapshot_backfill_finish_max_lagged_barriers`: a job created with snapshot backfill
# is merged into the database graph once it has at most this number of uncollected barriers.
MAX_LAGGED=${MAX_LAGGED:-}
[ -n "$MAX_LAGGED" ] && EXTRA_CONFIG="$EXTRA_CONFIG
[streaming]
snapshot_backfill_finish_max_lagged_barriers = $MAX_LAGGED"

mkdir -p "$OUT/heap" "$OUT/dumps" "$OUT/cfg"
chmod -R 777 "$OUT"

cat > "$OUT/cfg/rw.toml" <<EOF
[meta.developer]
enable_selective_barrier = $([ "$SELECTIVE" = on ] && echo true || echo false)

[server.heap_profiling]
dir = "/out/heap"
$EXTRA_CONFIG
EOF

docker rm -f rw > /dev/null 2>&1 || true
BIN_MOUNT=()
[ -n "$BIN_OVERRIDE" ] && BIN_MOUNT=(-v "$(realpath "$BIN_OVERRIDE"):/risingwave/bin/risingwave:ro")
docker run -d --name rw --network host \
  -v "$OUT:/out" "${BIN_MOUNT[@]}" \
  -e MALLOC_CONF="prof:true,lg_prof_sample:19,prof_prefix:/out/heap/jeprof" \
  -e _RJEM_MALLOC_CONF="prof:true,lg_prof_sample:19,prof_prefix:/out/heap/jeprof" \
  "$IMAGE" single_node --config-path /out/cfg/rw.toml --store-directory /data \
  --prometheus-listener-addr 0.0.0.0:1250 > "$OUT/container_id" || exit 2

cleanup() {
  kill $(jobs -p) 2> /dev/null || true
  docker logs rw > "$OUT/node.log" 2>&1 || true
  docker rm -f rw > /dev/null 2>&1 || true
}
trap cleanup EXIT

RW=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -t -A)
ok=0
for _ in $(seq 1 90); do
  if "${RW[@]}" -c 'select 1' > /dev/null 2>&1; then ok=1; break; fi
  sleep 2
done
[ "$ok" = 1 ] || { echo "the node did not start"; docker logs rw 2>&1 | tail -50; exit 2; }
NODE_PID=$(docker inspect -f '{{.State.Pid}}' rw)
ts() { date -u +%H:%M:%S; }
rss_mb() { sudo awk '/VmRSS/ {printf "%d", $2/1024}' "/proc/$NODE_PID/status" 2> /dev/null; }

"${RW[@]}" -c "select version();" | tee "$OUT/version.txt"

"${RW[@]}" <<EOF || exit 2
alter system set barrier_interval_ms = $BARRIER_MS;
alter system set checkpoint_frequency = $CKPT_FREQ;
alter system set max_concurrent_creating_streaming_jobs = $MAX_CREATING;
create table a (id int primary key, grp int, kind varchar, amount bigint, payload varchar);
create table b (a_id int primary key, st varchar, r1 varchar, decided_at timestamptz, note varchar);
create table d (grp int, k int, label varchar, primary key (grp, k));
create table p1 (id int primary key, v int);
create table hb (id int primary key, ts timestamptz);
insert into d select g, k, 'l' || k from generate_series(0, 999) g, generate_series(1, $FANOUT) k;
insert into p1 select g, g * 2 from generate_series(0, 999) g;
insert into hb values (0, now());
EOF
# Load in slices, so that no statement holds one very large transaction.
SLICE=50000
for lo in $(seq 1 $SLICE "$ROWS_A"); do
  hi=$((lo + SLICE - 1)); [ $hi -gt "$ROWS_A" ] && hi=$ROWS_A
  "${RW[@]}" <<EOF || exit 2
insert into a select g, g % 1000, case when g % 50 = 0 then 'x' else 'k' || (g % 7) end, g,
  repeat(md5(g::varchar), 3) from generate_series($lo, $hi) g;
insert into b select g, case when g % 3 = 0 then 'on' else 'off' end,
  case when g % 4 = 0 then 'hi' else 'lo' end, now() - (g % 1000) * interval '1 minute',
  md5((g + 1)::varchar) from generate_series($lo, $hi) g;
EOF
done
"${RW[@]}" <<EOF || exit 2
flush;
create materialized view ma as select id, grp, kind, amount, payload from a where kind <> 'x';
create materialized view mb as select a_id, st, r1, decided_at, note from b where st is not null;
flush;
EOF
echo "$(ts) setup done rss_mb=$(rss_mb)" | tee "$OUT/timeline.log"

WORKER=$("${RW[@]}" -c "select id from rw_catalog.rw_worker_nodes where type ilike '%compute%' limit 1;" 2> /dev/null | head -1)
echo "compute worker id: ${WORKER:-unknown}" | tee -a "$OUT/timeline.log"

# --- monitors -----------------------------------------------------------------------------
heartbeat() {
  while true; do
    timeout 10 "${RW[@]}" -c "update hb set ts = '$(date -u +%Y-%m-%dT%H:%M:%S.%3N)Z' where id = 0;" > /dev/null 2>&1 || true
    sleep 1
  done
}
lag_probe() {
  while true; do
    # Commit lag of the database graph: age of the last committed barrier (meta metric), and age
    # of the newest committed heartbeat row as seen by a batch query.
    committed=$(curl -s -m 5 http://localhost:1250/metrics | awk '/^last_committed_barrier_time/ {print $2; exit}')
    lag=$(awk -v c="${committed:-0}" -v n="$(date +%s)" 'BEGIN{if (c + 0 > 0) printf "%.0f", n - c; else print "NA"}')
    seen=$(timeout 20 "${RW[@]}" -c "select round(extract(epoch from max(ts))::numeric, 1) from hb;" 2> /dev/null | head -1)
    hb_lag=$(awk -v c="${seen:-0}" -v n="$(date +%s.%N)" 'BEGIN{if (c + 0 > 0) printf "%.1f", n - c; else print "NA"}')
    echo "$(ts) ${lag:-NA} $(rss_mb) $hb_lag" >> "$OUT/lag.log"
    sleep 2
  done
}
progress_probe() {
  while true; do
    {
      echo "== $(ts)"
      timeout 20 "${RW[@]}" -c "select ddl_id, split_part(ddl_statement, ' AS', 1), progress from rw_catalog.rw_ddl_progress order by ddl_id;" 2> /dev/null
    } >> "$OUT/progress.log"
    sleep 10
  done
}
METRIC_FILTER='^(jemalloc_|jvm_|lru_|stream_memory_usage|meta_barrier_|all_barrier_nums|in_flight_barrier_nums|last_committed_barrier_time|meta_snapshot_backfill|snapshot_backfill_|state_store_uploader_|state_store_uploading|state_store_sync|state_store_limit_memory_size|state_store_old_value_size|state_store_per_table_imm|uploading_memory_size|state_store_meta_cache|state_store_block_cache|state_store_prefetch_cache|block_cache_|data_cache|meta_cache|foyer_.*usage|process_resident_memory_bytes|stream_actor_count|stream_barrier_manager_progress|batch_total_mem|stream_total_mem|compactor_total|mem_table_spill)'
metrics_probe() {
  while true; do
    {
      echo "# scrape $(ts)"
      curl -s -m 20 http://localhost:1250/metrics | grep -E "$METRIC_FILTER" | grep -v ' 0$'
    } >> "$OUT/metrics.log"
    sleep 15
  done
}
traffic() {
  # A small steady load on the upstream tables.
  i=0
  while true; do
    i=$((i + 1))
    lo=$(((i * 37) % ROWS_A + 1))
    timeout 20 "${RW[@]}" -c "update a set amount = amount + 1 where id between $lo and $((lo + 20)); update b set note = md5('$i') where a_id between $lo and $((lo + 20));" > /dev/null 2>&1 || true
    sleep 1
  done
}
dump() {
  # <label>
  local n=$1
  curl -s -m 60 http://localhost:5691/api/monitor/await_tree/ > "$OUT/dumps/await_tree_$n.json" || true
  curl -s -m 120 http://localhost:5691/api/monitor/diagnose/ > "$OUT/dumps/diagnose_$n.txt" || true
  if [ -n "${WORKER:-}" ]; then
    curl -s -m 60 "http://localhost:5691/api/monitor/dump_heap_profile/$WORKER" > "$OUT/dumps/heap_dump_$n.json" || true
  fi
  echo "$(ts) dump $n rss_mb=$(rss_mb)" >> "$OUT/timeline.log"
}

heartbeat &
lag_probe &
progress_probe &
metrics_probe &
traffic &
sleep 20
dump before

# --- the jobs created concurrently -----------------------------------------------------------
declare -A SQL
SQL[h1]="create materialized view h1 as
select key, max(src) as src, max(id) as id, max(ts) as ts, max(amount) as amount, max(grp) as grp, max(payload) as payload, max(note) as note
from (
  select md5(ma.id::varchar || ':p:' || d.k::varchar) as key, 'p' as src, ma.id, mb.decided_at as ts, ma.amount, ma.grp, ma.payload, mb.note
  from ma join mb on ma.id = mb.a_id join d on ma.grp = d.grp where mb.st = 'on' or mb.r1 = 'hi'
  union all
  select md5(ma.id::varchar || ':q:' || d.k::varchar) as key, 'q' as src, ma.id, mb.decided_at as ts, ma.amount, ma.grp, ma.payload, mb.note
  from ma join mb on ma.id = mb.a_id join d on ma.grp = d.grp where mb.r1 = 'hi' or mb.st = 'off'
) s group by key"
SQL[h2]="create materialized view h2 as
select ma.id, ma.payload, mb.note, t1.s1, t2.s2, mb2.st as st2, d.label
from ma
left join mb on ma.id = mb.a_id
left join (select id, sum(amount) as s1, max(payload) as mp from ma group by id) t1 on ma.id = t1.id
left join (select a_id, count(*) as s2 from mb group by a_id) t2 on ma.id = t2.a_id
left join mb as mb2 on ma.id = mb2.a_id
left join d on ma.grp = d.grp and d.k <= 2"
SQL[l1]="create materialized view l1 as
select ma.grp, count(*) as c, sum(ma.amount) as s, count(mb.a_id) as n from ma left join mb on ma.id = mb.a_id group by ma.grp"
SQL[l2]="create materialized view l2 as
select ma.id, p1.v, mb.st from ma join p1 on ma.grp = p1.id join mb on ma.id = mb.a_id where ma.amount % 5 = 0"
SQL[l3]="create materialized view l3 as
select mb.a_id, mb.st, ma.amount from mb join ma on ma.id = mb.a_id where mb.decided_at > now() - interval '6 hours'"

SESSION="set streaming_parallelism = 2; set streaming_use_snapshot_backfill = $SNAPSHOT_BACKFILL;"
for j in $JOBSET; do
  "${RW[@]}" -c "$SESSION explain ${SQL[$j]};" > "$OUT/plan_$j.txt" 2>&1 || true
done
if [ "$SINK" = 1 ]; then
  "${RW[@]}" -c "create sink s_ma from ma with (connector = 'blackhole'); create sink s_mb from mb with (connector = 'blackhole');" || true
fi

echo "$(ts) create start" | tee -a "$OUT/timeline.log"
declare -A PIDS
for j in $JOBSET; do
  (
    "${RW[@]}" -c "$SESSION ${SQL[$j]};" > "$OUT/ddl_$j.log" 2>&1
    echo "$(ts) created $j rc=$?" >> "$OUT/timeline.log"
  ) &
  PIDS[$j]=$!
done

if [ "$BURST_ROWS" -gt 0 ]; then
  (
    sleep "$BURST_DELAY"
    echo "$(ts) burst start" >> "$OUT/timeline.log"
    for pass in $(seq 1 "$BURST_PASSES"); do
      for lo in $(seq 1 25000 "$BURST_ROWS"); do
        hi=$((lo + 24999)); [ $hi -gt "$BURST_ROWS" ] && hi=$BURST_ROWS
        timeout 600 "${RW[@]}" -c "update a set amount = amount + 7, payload = repeat(md5((id + $pass)::varchar), 3) where id between $lo and $hi; update b set note = md5((a_id + $pass + 1)::varchar), decided_at = decided_at + interval '1 second' where a_id between $lo and $hi;" > /dev/null 2>&1 \
          || echo "$(ts) burst statement failed or timed out ($lo)" >> "$OUT/timeline.log"
      done
    done
    echo "$(ts) burst end" >> "$OUT/timeline.log"
  ) &
fi

# --- wait, and dump while the database graph is late -------------------------------------------
END=$((SECONDS + MAX_MINUTES * 60))
dumps=0
last_dump=0
while [ $SECONDS -lt $END ]; do
  alive=0
  for j in $JOBSET; do kill -0 "${PIDS[$j]}" 2> /dev/null && alive=1; done
  [ $alive = 0 ] && break
  lag=$(tail -1 "$OUT/lag.log" 2> /dev/null | awk '{print $2}')
  if awk -v l="${lag:-0}" -v s="$STALL_S" 'BEGIN{exit !(l != "NA" && l + 0 > s)}'; then
    if [ $dumps -lt 8 ] && [ $((SECONDS - last_dump)) -ge 120 ]; then
      dumps=$((dumps + 1)); last_dump=$SECONDS
      dump "stall$dumps"
    fi
  fi
  sleep 5
done
echo "$(ts) wait end (jobs still running: $alive)" | tee -a "$OUT/timeline.log"
[ $alive = 1 ] && dump timeout
sleep 30
dump after
"${RW[@]}" -c "select name, total_key_count, (total_key_size + total_value_size) / 1048576 as mb from rw_catalog.rw_table_stats s join rw_catalog.rw_relations r on r.id = s.id order by 3 desc limit 40;" > "$OUT/table_stats.txt" 2>&1 || true

docker logs rw > "$OUT/node.log" 2>&1 || true
# --- summary -------------------------------------------------------------------------------------
{
  echo "barrier stall warnings in the node log: $(grep -c 'barrier not collected' "$OUT/node.log" 2> /dev/null)"
  echo "variant: bin_override=${BIN_OVERRIDE:-none} max_lagged=${MAX_LAGGED:-default} max_creating=$MAX_CREATING burst_passes=$BURST_PASSES selective=$SELECTIVE barrier_ms=$BARRIER_MS ckpt_freq=$CKPT_FREQ rows_a=$ROWS_A fanout=$FANOUT burst_rows=$BURST_ROWS jobset='$JOBSET' sink=$SINK snapshot_backfill=$SNAPSHOT_BACKFILL"
  cat "$OUT/timeline.log"
  awk '$2 != "NA" {if ($2 + 0 > m) {m = $2 + 0; t = $1} if ($3 + 0 > r) {r = $3 + 0; rt = $1}} $2 == "NA" {na++}
    END {printf "max_commit_lag_s=%.1f at %s; max_rss_mb=%d at %s; probe_failures=%d\n", m, t, r, rt, na}' "$OUT/lag.log"
  # Longest period with a commit lag above the threshold.
  awk -v s="$STALL_S" '$2 != "NA" && $2 + 0 > s {if (!on) {on = 1; st = $1} last = $1; n++} ($2 == "NA" || $2 + 0 <= s) && on {print "late period: " st " - " last; on = 0} END {if (on) print "late period: " st " - " last " (until the end)"}' "$OUT/lag.log"
} | tee "$OUT/summary.txt"
exit 0
