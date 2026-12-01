#!/usr/bin/env bash
# Effect of `[streaming] in_flight_barrier_nums` (scratch branch, synthetic data only).
#
# Runs a `standalone` RisingWave from a container image (node launch, object store and probes
# taken from `lru_stall.sh`) and goes through two phases:
# - healthy: jobs created with snapshot backfill on tables that receive a burst of updates;
# - stall: a slow job (one row expanded by `generate_series` into a calibrated number of rows,
#   aggregated) keeps the barrier of the database graph uncollected for about STALL_S seconds,
#   then the graph recovers on its own. Many small materialized views sit behind the slow job.
# Every 2 s it records the pending barrier gauges of the meta node, the commit lag, jemalloc and
# the memory of the container; heap profiles are taken during the stall.
#
# Usage: barrier_limit.sh <image> <output dir>
# Knobs (environment): LIMIT (`in_flight_barrier_nums`, empty = default), SELECTIVE (on|off),
# BARRIER_MS, CKPT_FREQ, ROWS_A, FANOUT, HEALTHY (1|0), HEALTHY_JOBS, STALL_S (0 = no stall),
# STALL_MVS (materialized views behind the slow job, parallelism 2), CAL_AMP (rows of the
# calibration), RECOVER_MAX_S, POST_S, STORE (azurite|minio), COMPUTE_MEM_MB, SIDE_MEM_MB,
# MEM_LIMIT_MB, DUMP_EVERY_S, MAX_DUMPS, BIN_OVERRIDE.
set -uo pipefail

IMAGE=$1
OUT=$(realpath -m "$2")
LIMIT=${LIMIT:-}
SELECTIVE=${SELECTIVE:-on}
BARRIER_MS=${BARRIER_MS:-500}
CKPT_FREQ=${CKPT_FREQ:-4}
ROWS_A=${ROWS_A:-100000}
FANOUT=${FANOUT:-4}
HEALTHY=${HEALTHY:-1}
HEALTHY_JOBS=${HEALTHY_JOBS:-l1 l2 l3}
STALL_S=${STALL_S:-1200}
STALL_MVS=${STALL_MVS:-300}
CAL_AMP=${CAL_AMP:-50000000}
RECOVER_MAX_S=${RECOVER_MAX_S:-1500}
POST_S=${POST_S:-120}
STORE=${STORE:-azurite}
COMPUTE_MEM_MB=${COMPUTE_MEM_MB:-3600}
SIDE_MEM_MB=${SIDE_MEM_MB:-1200}
MEM_LIMIT_MB=${MEM_LIMIT_MB:-6000}
DUMP_EVERY_S=${DUMP_EVERY_S:-150}
MAX_DUMPS=${MAX_DUMPS:-14}
BIN_OVERRIDE=${BIN_OVERRIDE:-}

mkdir -p "$OUT/heap" "$OUT/dumps" "$OUT/cfg"
chmod -R 777 "$OUT"

{
  echo "[meta.developer]"
  echo "enable_selective_barrier = $([ "$SELECTIVE" = on ] && echo true || echo false)"
  echo
  # System parameters set at the first start rather than with ALTER SYSTEM: a value-changing
  # ALTER SYSTEM right after the start can deadlock the meta node on a SQLite meta store (fixed
  # on fork/fix-system-params-lock-deadlock, not in this tree).
  echo "[system]"
  echo "barrier_interval_ms = $BARRIER_MS"
  echo "checkpoint_frequency = $CKPT_FREQ"
  echo "max_concurrent_creating_streaming_jobs = 12"
  echo
  echo "[server.heap_profiling]"
  echo 'dir = "/out/heap"'
  if [ -n "$LIMIT" ]; then
    echo
    echo "[streaming]"
    echo "in_flight_barrier_nums = $LIMIT"
  fi
} > "$OUT/cfg/rw.toml"

docker rm -f rw > /dev/null 2>&1 || true
BIN_MOUNT=()
[ -n "$BIN_OVERRIDE" ] && BIN_MOUNT=(-v "$(realpath "$BIN_OVERRIDE"):/risingwave/bin/risingwave:ro")
MEM_FLAGS=()
[ "$MEM_LIMIT_MB" -gt 0 ] && MEM_FLAGS=(--memory "${MEM_LIMIT_MB}m" --memory-swap "${MEM_LIMIT_MB}m")
DATA=/mnt/barrier-limit-data
sudo rm -rf "$DATA"
sudo mkdir -p "$DATA/meta_store"
sudo chmod -R 777 "$DATA"
if [ "$STORE" = minio ]; then
  docker rm -f objstore > /dev/null 2>&1 || true
  curl -fsSL -m 600 https://dl.min.io/server/minio/release/linux-amd64/minio -o /tmp/minio-server || exit 2
  chmod +x /tmp/minio-server
  sudo rm -rf /mnt/barrier-limit-objstore
  sudo mkdir -p /mnt/barrier-limit-objstore/hummock001
  sudo chmod -R 777 /mnt/barrier-limit-objstore
  MINIO_ROOT_USER=hummockadmin MINIO_ROOT_PASSWORD=hummockadmin nohup /tmp/minio-server server /mnt/barrier-limit-objstore \
    --address 127.0.0.1:9301 --console-address 127.0.0.1:9401 > "$OUT/objstore.log" 2>&1 &
  up=0
  for _ in $(seq 1 60); do
    curl -s -o /dev/null -m 2 http://127.0.0.1:9301/minio/health/live && { up=1; break; }
    sleep 1
  done
  [ $up = 1 ] || { echo "the object store did not start"; exit 2; }
  STORE_URL="hummock+minio://hummockadmin:hummockadmin@127.0.0.1:9301/hummock001"
  OBJ_ENV=()
else
  # An emulator of Azure Blob Storage, with an account key generated for this run.
  AZ_ACCOUNT=lrustall
  AZ_KEY=$(head -c 32 /dev/urandom | base64)
  AZ_ENDPOINT="http://127.0.0.1:10000/$AZ_ACCOUNT"
  docker rm -f objstore > /dev/null 2>&1 || true
  sudo rm -rf /mnt/barrier-limit-azurite
  sudo mkdir -p /mnt/barrier-limit-azurite
  sudo chmod 777 /mnt/barrier-limit-azurite
  docker run -d --name objstore --network host -e "AZURITE_ACCOUNTS=$AZ_ACCOUNT:$AZ_KEY" \
    -v /mnt/barrier-limit-azurite:/data \
    mcr.microsoft.com/azure-storage/azurite \
    azurite-blob --blobHost 127.0.0.1 --blobPort 10000 --skipApiVersionCheck --loose -l /data \
    > /dev/null || exit 2
  up=0
  for _ in $(seq 1 60); do
    curl -s -o /dev/null -m 2 http://127.0.0.1:10000/ && { up=1; break; }
    sleep 1
  done
  [ $up = 1 ] || { echo "the object store did not start"; docker logs objstore 2>&1 | tail -20; exit 2; }
  python3 "$(dirname "$0")/lru_stall_azure_container.py" "$AZ_ENDPOINT" "$AZ_ACCOUNT" "$AZ_KEY" hummock001 \
    || az storage container create -n hummock001 --only-show-errors \
      --connection-string "DefaultEndpointsProtocol=http;AccountName=$AZ_ACCOUNT;AccountKey=$AZ_KEY;BlobEndpoint=$AZ_ENDPOINT;" \
    || { echo "cannot create the container"; docker logs objstore 2>&1 | tail -20; exit 2; }
  STORE_URL="hummock+azblob://hummock001"
  OBJ_ENV=(-e "AZBLOB_ENDPOINT=$AZ_ENDPOINT" -e "AZBLOB_ACCOUNT_NAME=$AZ_ACCOUNT" -e "AZBLOB_ACCOUNT_KEY=$AZ_KEY")
fi
CFG=/out/cfg/rw.toml
NODE_CMD=(standalone
  "--meta-opts=--listen-addr 127.0.0.1:5690 --advertise-addr 127.0.0.1:5690 --dashboard-host 0.0.0.0:5691 --prometheus-host 0.0.0.0:1250 --backend sqlite --sql-endpoint /data/meta_store/standalone.db --state-store $STORE_URL --data-directory hummock_001 --config-path $CFG"
  "--compute-opts=--config-path $CFG --listen-addr 127.0.0.1:5688 --advertise-addr 127.0.0.1:5688 --prometheus-listener-addr 0.0.0.0:1250 --parallelism 4 --total-memory-bytes $((COMPUTE_MEM_MB * 1048576)) --role both --meta-address http://127.0.0.1:5690"
  "--frontend-opts=--config-path $CFG --listen-addr 0.0.0.0:4566 --advertise-addr 127.0.0.1:4566 --prometheus-listener-addr 0.0.0.0:1250 --health-check-listener-addr 0.0.0.0:6786 --meta-addr http://127.0.0.1:5690 --frontend-total-memory-bytes=$((SIDE_MEM_MB * 1048576))"
  "--compactor-opts=--config-path $CFG --listen-addr 127.0.0.1:6660 --advertise-addr 127.0.0.1:6660 --prometheus-listener-addr 0.0.0.0:1250 --meta-address http://127.0.0.1:5690 --compactor-total-memory-bytes=$((SIDE_MEM_MB * 1048576))")
docker run -d --name rw --network host "${MEM_FLAGS[@]}" \
  -v "$OUT:/out" -v "$DATA:/data" "${BIN_MOUNT[@]}" "${OBJ_ENV[@]}" \
  -e MALLOC_CONF="prof:true,lg_prof_sample:19,prof_prefix:/out/heap/jeprof" \
  -e _RJEM_MALLOC_CONF="prof:true,lg_prof_sample:19,prof_prefix:/out/heap/jeprof" \
  "$IMAGE" "${NODE_CMD[@]}" > "$OUT/container_id" || exit 2

cleanup() {
  kill $(jobs -p) 2> /dev/null || true
  {
    docker inspect -f 'status={{.State.Status}} oom_killed={{.State.OOMKilled}} exit={{.State.ExitCode}} finished={{.State.FinishedAt}}' rw 2> /dev/null
    sudo dmesg 2> /dev/null | grep -i -E 'out of memory|oom-kill|killed process' | tail -5 | cut -c1-300
  } > "$OUT/exit_state.txt" 2>&1
  docker logs rw > "$OUT/node.log" 2>&1 || true
  docker rm -f rw > /dev/null 2>&1 || true
  docker rm -f objstore > /dev/null 2>&1 || true
}
trap cleanup EXIT

RW=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -t -A)
ok=0
for _ in $(seq 1 90); do
  if "${RW[@]}" -c 'select 1' > /dev/null 2>&1; then ok=1; break; fi
  sleep 2
done
[ "$ok" = 1 ] || { echo "the node did not start"; docker logs rw 2>&1 | grep -v DEBUG | tail -60 | cut -c1-600; exit 2; }
# The frontend accepts connections before the compute node is registered: wait until a table can
# be written and read, restart the node on the same data when it never gets there.
ok=0
for attempt in 1 2 3 4; do
  sleep 5
  for _ in $(seq 1 15); do
    if timeout 60 "${RW[@]}" -c "create table if not exists warmup (v int); insert into warmup values (1); flush; select count(*) from warmup;" > /dev/null 2>&1; then ok=1; break; fi
    sleep 2
  done
  [ "$ok" = 1 ] && break
  echo "attempt $attempt: the node cannot run a statement, restarting it"
  docker restart rw > /dev/null
  for _ in $(seq 1 90); do
    "${RW[@]}" -c 'select 1' > /dev/null 2>&1 && break
    sleep 2
  done
done
[ "$ok" = 1 ] || { echo "the node cannot run a statement"; docker logs rw 2>&1 | grep -v DEBUG | tail -30 | cut -c1-600; exit 2; }
NODE_PID=$(docker inspect -f '{{.State.Pid}}' rw)
ts() { date -u +%H:%M:%S; }
now() { date +%s.%N | cut -c1-14; }
rss_mb() { sudo awk '/VmRSS/ {printf "%d", $2/1024}' "/proc/$NODE_PID/status" 2> /dev/null; }
CID=$(cat "$OUT/container_id")
CG=$(sudo find /sys/fs/cgroup -maxdepth 4 -type d -name "*$CID*" 2> /dev/null | head -1)
cg_anon_mb() {
  [ -n "$CG" ] || { echo NA; return; }
  local anon
  anon=$(sudo awk '$1 == "anon" {print $2}' "$CG/memory.stat" 2> /dev/null)
  echo $(( ${anon:-0} / 1048576 ))
}
node_state() { docker inspect -f '{{.State.Status}} oom_killed={{.State.OOMKilled}} exit={{.State.ExitCode}}' rw 2> /dev/null; }
mark() { echo "$(ts) $(now) $*" | tee -a "$OUT/timeline.log"; }

"${RW[@]}" -c "select version();" | tee "$OUT/version.txt"
"${RW[@]}" -c "show parameters;" > "$OUT/parameters.txt" 2>&1 || true
"${RW[@]}" <<EOF || exit 2
create table a (id int primary key, grp int, kind varchar, amount bigint, payload varchar);
create table b (a_id int primary key, st varchar, r1 varchar, decided_at timestamptz, note varchar);
create table d (grp int, k int, label varchar, primary key (grp, k));
create table p1 (id int primary key, v int);
create table hb (id int primary key, ts timestamptz);
create table ctl (id int primary key, amp bigint);
insert into d select g, k, 'l' || k from generate_series(0, 999) g, generate_series(1, $FANOUT) k;
insert into p1 select g, g * 2 from generate_series(0, 999) g;
insert into hb values (0, now());
EOF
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
# The slow job: each row of `ctl` is expanded into `amp` rows, aggregated in 1000 groups. While it
# works on a row, the barriers behind that row are not collected.
"${RW[@]}" <<EOF || exit 2
flush;
create materialized view ma as select id, grp, kind, amount, payload from a where kind <> 'x';
create materialized view mb as select a_id, st, r1, decided_at, note from b where st is not null;
set streaming_parallelism = 2;
create materialized view blk as select x % 1000 as k, count(*) as c, sum(x) as s
  from (select generate_series(1::bigint, amp) as x from ctl) t group by x % 1000;
flush;
EOF
if [ "$STALL_MVS" -gt 0 ]; then
  {
    echo "set streaming_parallelism = 2;"
    for i in $(seq 1 "$STALL_MVS"); do
      echo "create materialized view f_$i as select k, c, s from blk where k % $STALL_MVS = $((i - 1));"
    done
    echo "flush;"
  } | "${RW[@]}" || exit 2
fi
"${RW[@]}" -c "select f.table_id as job, r.name, count(*) as actors from rw_catalog.rw_actors a join rw_catalog.rw_fragments f on a.fragment_id = f.fragment_id join rw_catalog.rw_relations r on r.id = f.table_id group by 1, 2 order by 1;" > "$OUT/actors_by_job.txt" 2>&1 || true
ACTORS=$("${RW[@]}" -c "select count(*) from rw_catalog.rw_actors;" 2> /dev/null | head -1)
mark "setup done actors=$ACTORS rss_mb=$(rss_mb) anon_mb=$(cg_anon_mb)"
WORKER=$("${RW[@]}" -c "select id from rw_catalog.rw_worker_nodes where type ilike '%compute%' limit 1;" 2> /dev/null | head -1)

# --- monitors -----------------------------------------------------------------------------
heartbeat() {
  while true; do
    timeout 10 "${RW[@]}" -c "update hb set ts = '$(date -u +%Y-%m-%dT%H:%M:%S.%3N)Z' where id = 0;" > /dev/null 2>&1 || true
    sleep 1
  done
}
# Every 2 s: epoch seconds, commit lag (meta), heartbeat lag (batch read), pending barriers of the
# database graph (`all_barrier_nums`: in flight + collected not completed, `in_flight_barrier_nums`:
# not collected), count and sum of the barrier latency histogram, jemalloc allocated, resident
# memory, anonymous memory of the container.
probe() {
  echo "t lag hb_lag all inflight bar_count bar_sum jemalloc_mb rss_mb anon_mb" > "$OUT/probe.log"
  while true; do
    m=$(curl -s -m 5 http://localhost:1250/metrics)
    t=$(now)
    vals=$(printf '%s\n' "$m" | awk -v n="$t" '
      /^last_committed_barrier_time/ {c = $2}
      /^all_barrier_nums/ {all += $2}
      /^in_flight_barrier_nums/ {inf += $2}
      /^meta_barrier_duration_seconds_count/ {bc += $2}
      /^meta_barrier_duration_seconds_sum/ {bs += $2}
      /^jemalloc_allocated_bytes/ {if ($2 + 0 > je) je = $2 + 0}
      END {printf "%s %d %d %d %.1f %d", (c + 0 > 0) ? sprintf("%.0f", n - c) : "NA", all, inf, bc, bs, je / 1048576}')
    seen=$(timeout 10 "${RW[@]}" -c "select round(extract(epoch from max(ts))::numeric, 1) from hb;" 2> /dev/null | head -1)
    hb_lag=$(awk -v c="${seen:-0}" -v n="$(date +%s.%N)" 'BEGIN{if (c + 0 > 0) printf "%.1f", n - c; else print "NA"}')
    set -- $vals
    echo "$t $1 $hb_lag $2 $3 $4 $5 $6 $(rss_mb) $(cg_anon_mb)" >> "$OUT/probe.log"
    sleep 2
  done
}
METRIC_FILTER='^(jemalloc_|meta_barrier_|all_barrier_nums|in_flight_barrier_nums|last_committed_barrier_time|meta_snapshot_backfill|snapshot_backfill_|state_store_uploader_|state_store_uploading|state_store_sync|uploading_memory_size|storage_commit_write_throughput|stream_memory_usage|process_resident_memory_bytes|stream_actor_count|stream_barrier_manager_progress|stream_total_mem|lru_)'
metrics_probe() {
  while true; do
    {
      echo "# scrape $(ts) $(now)"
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
  local n=$1
  curl -s -m 60 http://localhost:5691/api/monitor/await_tree/ > "$OUT/dumps/await_tree_$n.json" || true
  if [ -n "${WORKER:-}" ]; then
    curl -s -m 60 "http://localhost:5691/api/monitor/dump_heap_profile/$WORKER" > "$OUT/dumps/heap_dump_$n.json" || true
  fi
  mark "dump $n rss_mb=$(rss_mb) anon_mb=$(cg_anon_mb)"
}
# Timed statement in the background: <label> <timeout s> <sql>
timed() {
  local label=$1 to=$2 sql=$3
  (
    s=$(now)
    timeout "$to" "${RW[@]}" -c "$sql" > "$OUT/stmt_$label.log" 2>&1
    rc=$?
    e=$(now)
    mark "stmt $label rc=$rc seconds=$(awk -v s="$s" -v e="$e" 'BEGIN {printf "%.1f", e - s}') started=$s"
  ) &
}

heartbeat &
probe &
metrics_probe &
traffic &
sleep 30
mark "phase idle"
sleep 60

# --- healthy phase ----------------------------------------------------------------------------
declare -A SQL
SQL[l1]="create materialized view l1 as
select ma.grp, count(*) as c, sum(ma.amount) as s, count(mb.a_id) as n from ma left join mb on ma.id = mb.a_id group by ma.grp"
SQL[l2]="create materialized view l2 as
select ma.id, p1.v, mb.st from ma join p1 on ma.grp = p1.id join mb on ma.id = mb.a_id where ma.amount % 5 = 0"
SQL[l3]="create materialized view l3 as
select mb.a_id, mb.st, ma.amount from mb join ma on ma.id = mb.a_id where mb.decided_at > now() - interval '6 hours'"
SQL[l4]="create materialized view l4 as
select ma.id, ma.payload, mb.note, d.label from ma join mb on ma.id = mb.a_id join d on ma.grp = d.grp where d.k <= 2"
if [ "$HEALTHY" = 1 ]; then
  mark "phase healthy"
  SESSION="set streaming_parallelism = 2; set streaming_use_snapshot_backfill = true;"
  declare -A PIDS
  for j in $HEALTHY_JOBS; do
    (
      s=$(now)
      "${RW[@]}" -c "$SESSION ${SQL[$j]};" > "$OUT/ddl_$j.log" 2>&1
      rc=$?
      mark "created $j rc=$rc seconds=$(awk -v s="$s" -v e="$(now)" 'BEGIN {printf "%.1f", e - s}')"
    ) &
    PIDS[$j]=$!
  done
  # A burst of updates on the upstream tables during the creation, then a second one after it.
  burst() {
    local label=$1 s
    s=$(now)
    for lo in $(seq 1 10000 "$ROWS_A"); do
      hi=$((lo + 9999)); [ $hi -gt "$ROWS_A" ] && hi=$ROWS_A
      timeout 600 "${RW[@]}" -c "update a set amount = amount + 7, payload = repeat(md5((id + 3)::varchar), 3) where id between $lo and $hi; update b set note = md5((a_id + 5)::varchar) where a_id between $lo and $hi;" > /dev/null 2>&1 \
        || mark "burst statement failed or timed out ($lo)"
    done
    mark "burst $label rows=$ROWS_A seconds=$(awk -v s="$s" -v e="$(now)" 'BEGIN {printf "%.1f", e - s}')"
  }
  sleep 10
  burst during_creation
  for j in $HEALTHY_JOBS; do wait "${PIDS[$j]}"; done
  mark "phase healthy_after_creation"
  burst after_creation
  timed flush_after_burst 600 "flush;"
  sleep 60
  mark "phase healthy_end"
fi

# --- stall phase -------------------------------------------------------------------------------
if [ "$STALL_S" -gt 0 ]; then
  dump before_stall
  # Calibration: time to expand and aggregate CAL_AMP rows.
  mark "phase calibration"
  s=$(now)
  "${RW[@]}" -c "insert into ctl values (1, $CAL_AMP); flush;" || exit 2
  cal=$(awk -v s="$s" -v e="$(now)" 'BEGIN {printf "%.2f", e - s}')
  AMP=$(awk -v c="$cal" -v a="$CAL_AMP" -v t="$STALL_S" 'BEGIN {printf "%.0f", a / c * t}')
  mark "calibration rows=$CAL_AMP seconds=$cal stall_amp=$AMP"
  sleep 30
  mark "phase stall target_s=$STALL_S"
  STALL_T0=$SECONDS
  timed stall_insert 600 "insert into ctl values (2, $AMP);"
  # What a user sees in the middle of the stall.
  (
    sleep $((STALL_S / 2))
    mark "user probes"
    timed user_batch_read 300 "select count(*) from a;"
    timed user_dml 300 "insert into warmup values (2);"
    timed user_flush $((STALL_S + RECOVER_MAX_S)) "flush;"
    timed user_ddl $((STALL_S + RECOVER_MAX_S)) "create table ddl_probe (v int);"
  ) &
  dumps=0
  last_dump=$SECONDS
  recovered_since=0
  started_recovery=0
  while true; do
    if ! docker inspect -f '{{.State.Running}}' rw 2> /dev/null | grep -q true; then
      mark "the node is not running: $(node_state)"
      break
    fi
    el=$((SECONDS - STALL_T0))
    if [ $dumps -lt "$MAX_DUMPS" ] && [ $((SECONDS - last_dump)) -ge "$DUMP_EVERY_S" ]; then
      dumps=$((dumps + 1)); last_dump=$SECONDS
      dump "stall$dumps"
    fi
    lag=$(tail -1 "$OUT/probe.log" | awk '{print $2}')
    if [ $el -gt 120 ]; then
      if awk -v l="$lag" 'BEGIN {exit !(l != "NA" && l + 0 < 10)}'; then
        [ $started_recovery = 0 ] && { started_recovery=1; mark "commit lag below 10 s"; }
        [ $recovered_since = 0 ] && recovered_since=$SECONDS
        [ $((SECONDS - recovered_since)) -ge 60 ] && { mark "phase recovered"; break; }
      else
        recovered_since=0
      fi
    fi
    [ $el -gt $((STALL_S + RECOVER_MAX_S)) ] && { mark "recovery timeout"; break; }
    sleep 2
  done
  dump recovered
  sleep "$POST_S"
  dump post
fi
mark "phase end"
"${RW[@]}" -c "select count(*) from rw_catalog.rw_actors;" > "$OUT/actors_end.txt" 2>&1 || true
docker logs rw > "$OUT/node.log" 2>&1 || true
{
  echo "limit=${LIMIT:-default} selective=$SELECTIVE barrier_ms=$BARRIER_MS ckpt_freq=$CKPT_FREQ rows_a=$ROWS_A stall_s=$STALL_S stall_mvs=$STALL_MVS actors=$ACTORS store=$STORE"
  echo "node: $(node_state)"
  echo "barrier stall warnings in the node log: $(grep -c 'barrier not collected' "$OUT/node.log" 2> /dev/null)"
  cat "$OUT/timeline.log"
  awk 'NR > 1 && $4 + 0 > m {m = $4 + 0; t = $1} NR > 1 && $2 != "NA" && $2 + 0 > l {l = $2 + 0} NR > 1 && $8 + 0 > j {j = $8 + 0}
    END {printf "max_pending=%d at %s; max_commit_lag_s=%d; max_jemalloc_mb=%d\n", m, t, l, j}' "$OUT/probe.log"
} | tee "$OUT/summary.txt"
exit 0
