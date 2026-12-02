#!/usr/bin/env bash
# Memory of a node while its database barrier is late (scratch branch, synthetic data only).
#
# Derived from the reproduction of a stall of the database graph while several materialized views
# are created concurrently on shared upstream tables, with a burst of changes on these upstream
# tables during the creation. Added here: a memory limit on the container, bystander materialized
# views with large operator caches (one behind the upstream table that gets blocked, one on an
# independent table), an optional S3-compatible object store instead of the local file system,
# memory of the control group, periodic heap profiles, detection of an out-of-memory kill.
#
# It runs a single-node RisingWave from a container image and records, every few seconds:
# - the commit lag of the database graph (age of the newest committed row of a heartbeat table),
# - the resident memory of the process,
# - the progress of the jobs being created (`rw_ddl_progress`),
# - a filtered scrape of the metrics endpoint,
# and, while the commit lag is above a threshold: the await tree, the diagnose report and a heap
# profile.
#
# Usage: lru_stall.sh <image> <output dir>
# Knobs (environment): SELECTIVE (on|off), BARRIER_MS, CKPT_FREQ, ROWS_A, FANOUT, BURST_ROWS,
# BURST_DELAY, JOBSET (space separated list among h1 h2 l1 l2 l3), SINK (0|1), MAX_MINUTES,
# EXTRA_CONFIG (lines appended to the configuration file), SNAPSHOT_BACKFILL (true|false),
# MEM_LIMIT_MB (memory limit of the container, 0 = none), TOTAL_MEM_MB (`--total-memory-bytes`,
# 0 = detected), STORE (fs|minio|azurite), BY_ROWS (rows of the bystander table, 0 = no bystander),
# EXTRA_MVS (number of trivial materialized views behind the upstream table), DUMP_EVERY_S,
# MAX_DUMPS, LAUNCH (single_node|standalone). With `standalone`, the four components get their
# options explicitly, like a deployment of the `standalone` command: COMPUTE_MEM_MB is the
# `--total-memory-bytes` of the compute node, SIDE_MEM_MB the memory of the frontend and of the
# compactor, MM_TARGET_MB the `--memory-manager-target-bytes` (0 = not passed).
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
MEM_LIMIT_MB=${MEM_LIMIT_MB:-0}
TOTAL_MEM_MB=${TOTAL_MEM_MB:-0}
STORE=${STORE:-fs}
BY_ROWS=${BY_ROWS:-0}
EXTRA_MVS=${EXTRA_MVS:-0}
DUMP_EVERY_S=${DUMP_EVERY_S:-120}
MAX_DUMPS=${MAX_DUMPS:-14}
LAUNCH=${LAUNCH:-single_node}
# The burst of changes is repeated until this number of minutes has passed (0 = BURST_PASSES
# passes only); the scenario then lasts at least until the end of the burst.
BURST_MIN=${BURST_MIN:-0}
# Long epoch scenario (W_ROWS > 0): a wide table `w`, a slow materialized view `blocker` on it,
# and the jobs `v1` or `v2` (JOBSET) created on `w` with arrangement backfill. The burst then
# updates `w` so that `blocker` cannot follow: the actors of `w` are blocked, no barrier reaches
# the backfill of the job, which keeps reading its snapshot in one epoch. `v1` aggregates with
# `internal_last_seen_value` (columns that depend on the group key), `v2` with `max`.
W_ROWS=${W_ROWS:-0}
W_AMP=${W_AMP:-20000}
W_HOT=${W_HOT:-20000}
COMPUTE_MEM_MB=${COMPUTE_MEM_MB:-0}
SIDE_MEM_MB=${SIDE_MEM_MB:-1200}
MM_TARGET_MB=${MM_TARGET_MB:-0}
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
# SYSTEM_IN_CONFIG=1: the barrier interval and the checkpoint frequency are initial values of the
# cluster instead of ALTER SYSTEM statements after its start (which can leave a node with a
# SQLite meta store unable to answer).
SYSTEM_IN_CONFIG=${SYSTEM_IN_CONFIG:-0}
if [ "$SYSTEM_IN_CONFIG" = 1 ]; then
  cat >> "$OUT/cfg/rw.toml" <<EOF

[system]
barrier_interval_ms = $BARRIER_MS
checkpoint_frequency = $CKPT_FREQ
EOF
fi

docker rm -f rw > /dev/null 2>&1 || true
BIN_MOUNT=()
[ -n "$BIN_OVERRIDE" ] && BIN_MOUNT=(-v "$(realpath "$BIN_OVERRIDE"):/risingwave/bin/risingwave:ro")
MEM_FLAGS=()
[ "$MEM_LIMIT_MB" -gt 0 ] && MEM_FLAGS=(--memory "${MEM_LIMIT_MB}m" --memory-swap "${MEM_LIMIT_MB}m")
# The data of the node, on the host and outside the output directory.
DATA=/mnt/lru-stall-data
sudo rm -rf "$DATA"
sudo mkdir -p "$DATA/state_store" "$DATA/meta_store"
sudo chmod -R 777 "$DATA"
STORE_URL="hummock+fs:///data/state_store"
if [ "$STORE" = minio ]; then
  # An S3-compatible object store on the host: a container image when one can be pulled, the
  # released binary otherwise.
  docker rm -f objstore > /dev/null 2>&1 || true
  started=0
  for img in quay.io/minio/minio:latest minio/minio:latest minio/minio:RELEASE.2025-04-22T22-12-26Z; do
    if docker pull -q "$img" > /dev/null 2>&1; then
      docker run -d --name objstore --network host \
        -e MINIO_ROOT_USER=hummockadmin -e MINIO_ROOT_PASSWORD=hummockadmin \
        --entrypoint /bin/sh "$img" \
        -c 'mkdir -p /data/hummock001 && exec minio server /data --address 127.0.0.1:9301 --console-address 127.0.0.1:9401' \
        > /dev/null && started=1
      echo "object store: image $img"
      break
    fi
  done
  if [ $started = 0 ]; then
    # The mirror used by the other scripts of this directory, then the publisher.
    curl -fsSL -m 600 https://rw-ci-deps-dist.s3.amazonaws.com/minio -o /tmp/minio-server \
      || curl -fsSL -m 600 https://dl.min.io/server/minio/release/linux-amd64/minio -o /tmp/minio-server || exit 2
    chmod +x /tmp/minio-server
    sudo rm -rf /mnt/lru-stall-objstore
    sudo mkdir -p /mnt/lru-stall-objstore/hummock001
    sudo chmod -R 777 /mnt/lru-stall-objstore
    MINIO_ROOT_USER=hummockadmin MINIO_ROOT_PASSWORD=hummockadmin nohup /tmp/minio-server server /mnt/lru-stall-objstore \
      --address 127.0.0.1:9301 --console-address 127.0.0.1:9401 > "$OUT/objstore.log" 2>&1 &
    echo "object store: released binary"
  fi
  up=0
  for _ in $(seq 1 60); do
    curl -s -o /dev/null -m 2 http://127.0.0.1:9301/minio/health/live && { up=1; break; }
    sleep 1
  done
  [ $up = 1 ] || { echo "the object store did not start"; tail -20 "$OUT/objstore.log" 2> /dev/null; exit 2; }
  STORE_URL="hummock+minio://hummockadmin:hummockadmin@127.0.0.1:9301/hummock001"
  # NET_DELAY_MS > 0: every packet sent to the object store is delayed by that time (netem on the
  # loopback interface, only for the port of the object store), like a remote object store.
  sudo tc qdisc del dev lo root > /dev/null 2>&1 || true
  if [ "${NET_DELAY_MS:-0}" -gt 0 ]; then
    sudo modprobe sch_netem 2> /dev/null || true
    if sudo tc qdisc add dev lo root handle 1: prio \
      && sudo tc qdisc add dev lo parent 1:3 handle 30: netem delay "${NET_DELAY_MS}ms" \
      && sudo tc filter add dev lo protocol ip parent 1:0 prio 3 u32 match ip dport 9301 0xffff flowid 1:3; then
      echo "object store: ${NET_DELAY_MS} ms delay on its port" | tee -a "$OUT/setup.log"
    else
      echo "object store: cannot add the delay" | tee -a "$OUT/setup.log"
      exit 2
    fi
    ping_ms=$( { time curl -s -o /dev/null -m 5 http://127.0.0.1:9301/minio/health/live; } 2>&1 | awk '/real/ {print $2}')
    echo "object store: health check took $ping_ms" | tee -a "$OUT/setup.log"
  fi
fi
if [ "$STORE" = azurite ]; then
  # An emulator of Azure Blob Storage, with an account key generated for this run.
  AZ_ACCOUNT=lrustall
  AZ_KEY=$(head -c 32 /dev/urandom | base64)
  AZ_ENDPOINT="http://127.0.0.1:10000/$AZ_ACCOUNT"
  docker rm -f objstore > /dev/null 2>&1 || true
  # Its data on the large disk of the runner.
  sudo rm -rf /mnt/lru-stall-azurite
  sudo mkdir -p /mnt/lru-stall-azurite
  sudo chmod 777 /mnt/lru-stall-azurite
  docker run -d --name objstore --network host -e "AZURITE_ACCOUNTS=$AZ_ACCOUNT:$AZ_KEY" \
    -v /mnt/lru-stall-azurite:/data \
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
fi
OBJ_ENV=()
[ "$STORE" = azurite ] && OBJ_ENV=(-e "AZBLOB_ENDPOINT=$AZ_ENDPOINT" -e "AZBLOB_ACCOUNT_NAME=$AZ_ACCOUNT" -e "AZBLOB_ACCOUNT_KEY=$AZ_KEY")
CFG=/out/cfg/rw.toml
if [ "$LAUNCH" = standalone ]; then
  [ "$COMPUTE_MEM_MB" -gt 0 ] || { echo "COMPUTE_MEM_MB is required with LAUNCH=standalone"; exit 2; }
  TARGET_OPT=""
  [ "$MM_TARGET_MB" -gt 0 ] && TARGET_OPT="--memory-manager-target-bytes $((MM_TARGET_MB * 1048576))"
  NODE_CMD=(standalone
    "--meta-opts=--listen-addr 127.0.0.1:5690 --advertise-addr 127.0.0.1:5690 --dashboard-host 0.0.0.0:5691 --prometheus-host 0.0.0.0:1250 --backend sqlite --sql-endpoint /data/meta_store/standalone.db --state-store $STORE_URL --data-directory hummock_001 --config-path $CFG"
    "--compute-opts=--config-path $CFG --listen-addr 127.0.0.1:5688 --advertise-addr 127.0.0.1:5688 --prometheus-listener-addr 0.0.0.0:1250 --parallelism 4 --total-memory-bytes $((COMPUTE_MEM_MB * 1048576)) --role both --meta-address http://127.0.0.1:5690 $TARGET_OPT"
    "--frontend-opts=--config-path $CFG --listen-addr 0.0.0.0:4566 --advertise-addr 127.0.0.1:4566 --prometheus-listener-addr 0.0.0.0:1250 --health-check-listener-addr 0.0.0.0:6786 --meta-addr http://127.0.0.1:5690 --frontend-total-memory-bytes=$((SIDE_MEM_MB * 1048576))"
    "--compactor-opts=--config-path $CFG --listen-addr 127.0.0.1:6660 --advertise-addr 127.0.0.1:6660 --prometheus-listener-addr 0.0.0.0:1250 --meta-address http://127.0.0.1:5690 --compactor-total-memory-bytes=$((SIDE_MEM_MB * 1048576))")
  STORE_ENV=()
else
  NODE_CMD=(single_node --config-path "$CFG" --store-directory /data --prometheus-listener-addr 0.0.0.0:1250)
  [ "$TOTAL_MEM_MB" -gt 0 ] && NODE_CMD+=(--total-memory-bytes $((TOTAL_MEM_MB * 1048576)))
  STORE_ENV=()
  [ "$STORE" != fs ] && STORE_ENV=(-e "RW_STATE_STORE=$STORE_URL" -e RW_DATA_DIRECTORY=hummock_001)
fi
# The log of the node is capped (rotated files), so that a flood of log lines cannot fill the disk.
docker run -d --name rw --network host "${MEM_FLAGS[@]}" --log-opt max-size=1g --log-opt max-file=3 \
  -v "$OUT:/out" -v "$DATA:/data" "${BIN_MOUNT[@]}" "${STORE_ENV[@]}" "${OBJ_ENV[@]}" \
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
  sudo tc qdisc del dev lo root > /dev/null 2>&1 || true
}
trap cleanup EXIT

# Disk guard, from the start: below MIN_FREE_GB free on the root file system, record what takes
# the space and stop the node, so that the runner keeps working and the logs are kept.
disk_guard() {
  while true; do
    free_gb=$(df -BG --output=avail / | tail -1 | tr -dc '0-9')
    if [ "${free_gb:-100}" -lt "${MIN_FREE_GB:-8}" ]; then
      echo "$(date -u +%H:%M:%S) disk guard: ${free_gb} GB free, stopping the node" >> "$OUT/timeline.log"
      sudo du -sh /mnt/* /var/lib/docker/containers "$OUT"/* 2> /dev/null | sort -h | tail -15 > "$OUT/disk_guard.txt"
      docker stop -t 30 rw > /dev/null 2>&1
      return
    fi
    sleep 10
  done
}
disk_guard &

RW=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -t -A)
ok=0
for _ in $(seq 1 90); do
  if "${RW[@]}" -c 'select 1' > /dev/null 2>&1; then ok=1; break; fi
  sleep 2
done
[ "$ok" = 1 ] || { echo "the node did not start"; docker logs rw 2>&1 | grep -v DEBUG | tail -60 | cut -c1-600; exit 2; }
# The frontend accepts connections before the compute node is registered: wait until a table can
# be written and read. Some starts never get there (the frontend keeps answering "No worker node
# found for worker slot id"): the node is then restarted on the same data.
ok=0
for attempt in 1 2 3 4; do
  sleep 5
  for _ in $(seq 1 15); do
    if timeout 60 "${RW[@]}" -c "create table if not exists warmup (v int); insert into warmup values (1); flush; select count(*) from warmup;" > /dev/null 2>&1; then ok=1; break; fi
    sleep 2
  done
  [ "$ok" = 1 ] && break
  echo "attempt $attempt: the node cannot run a statement, restarting it"
  docker logs rw 2>&1 | grep -v DEBUG | grep -E 'ERROR|WARN' | tail -3 | cut -c1-400
  docker restart rw > /dev/null
  for _ in $(seq 1 90); do
    "${RW[@]}" -c 'select 1' > /dev/null 2>&1 && break
    sleep 2
  done
done
[ "$ok" = 1 ] || { echo "the node cannot run a statement"; docker logs rw 2>&1 | grep -v DEBUG | tail -30 | cut -c1-600; exit 2; }
NODE_PID=$(docker inspect -f '{{.State.Pid}}' rw)
ts() { date -u +%H:%M:%S; }
rss_mb() { sudo awk '/VmRSS/ {printf "%d", $2/1024}' "/proc/$NODE_PID/status" 2> /dev/null; }
CID=$(cat "$OUT/container_id")
CG=$(sudo find /sys/fs/cgroup -maxdepth 4 -type d -name "*$CID*" 2> /dev/null | head -1)
# Memory of the control group of the container, in MiB: current, anonymous, file cache, and the
# counters of the events `max` and `oom_kill`.
cg_mem() {
  [ -n "$CG" ] || { echo "NA NA NA NA NA"; return; }
  local cur anon file max kill
  cur=$(sudo cat "$CG/memory.current" 2> /dev/null)
  anon=$(sudo awk '$1 == "anon" {print $2}' "$CG/memory.stat" 2> /dev/null)
  file=$(sudo awk '$1 == "file" {print $2}' "$CG/memory.stat" 2> /dev/null)
  max=$(sudo awk '$1 == "max" {print $2}' "$CG/memory.events" 2> /dev/null)
  kill=$(sudo awk '$1 == "oom_kill" {print $2}' "$CG/memory.events" 2> /dev/null)
  echo "$(( ${cur:-0} / 1048576 )) $(( ${anon:-0} / 1048576 )) $(( ${file:-0} / 1048576 )) ${max:-NA} ${kill:-NA}"
}
node_state() { docker inspect -f '{{.State.Status}} oom_killed={{.State.OOMKilled}} exit={{.State.ExitCode}}' rw 2> /dev/null; }

"${RW[@]}" -c "select version();" | tee "$OUT/version.txt"

if [ "$SYSTEM_IN_CONFIG" != 1 ]; then
  "${RW[@]}" <<EOF || exit 2
alter system set barrier_interval_ms = $BARRIER_MS;
alter system set checkpoint_frequency = $CKPT_FREQ;
alter system set max_concurrent_creating_streaming_jobs = $MAX_CREATING;
EOF
fi
"${RW[@]}" -c "show parameters;" 2> /dev/null | grep -E 'barrier_interval_ms|checkpoint_frequency' | tee "$OUT/system_params.txt"
"${RW[@]}" <<EOF || exit 2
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
if [ "$W_ROWS" -gt 0 ]; then
  "${RW[@]}" -c "create table w (id int primary key, grp int, amp int, p1 varchar, p2 varchar, p3 varchar); create table d2 (grp int, k int, primary key (grp, k)); insert into d2 select g, k from generate_series(0, 999) g, generate_series(1, 2) k;" || exit 2
  for lo in $(seq 1 $SLICE "$W_ROWS"); do
    hi=$((lo + SLICE - 1)); [ $hi -gt "$W_ROWS" ] && hi=$W_ROWS
    timeout 900 "${RW[@]}" -c "insert into w select g, g % 1000, 1, repeat(md5(g::varchar), 8), repeat(md5((g + 1)::varchar), 8), repeat(md5((g + 2)::varchar), 8) from generate_series($lo, $hi) g;" || exit 2
    # W_LOAD_FLUSH=1: each slice is committed before the next one.
    [ "${W_LOAD_FLUSH:-0}" = 1 ] && { timeout 600 "${RW[@]}" -c "flush;" || exit 2; }
    echo "$(date -u +%H:%M:%S) w rows up to $hi" >> "$OUT/setup.log"
  done
  if [ "${NO_BLOCKER:-0}" = 1 ]; then
    "${RW[@]}" -c "flush;" || exit 2
  else
  "${RW[@]}" -c "flush; set streaming_parallelism = 2; set streaming_use_snapshot_backfill = false; create materialized view blocker as select grp, count(*) as c, sum(g) as s from (select grp, generate_series(1, amp) as g from w) x group by grp; flush;" || exit 2
  fi
  echo "$(ts) wide table loaded rss_mb=$(rss_mb)" | tee -a "$OUT/setup.log"
fi
BY_DOWN="select id, max(payload) as mp, count(*) as c from (select id + 1000000 as id, payload from idle union all select id, payload from ma) u group by id"
BY_INDEP="select id, max(payload) as mp, count(*) as c from (select id + 1000000 as id, payload from idle union all select id, payload from idle2) u group by id"
if [ "$BY_ROWS" -gt 0 ]; then
  # Bystanders: two aggregations with one group per row and a wide `max`, so that their caches are
  # large. `by_down` also reads `ma`, whose actors get blocked behind the slow jobs: its
  # aggregation then waits for the barrier of that input. `by_indep` only reads idle tables.
  "${RW[@]}" -c "create table idle (id int primary key, payload varchar); create table idle2 (id int primary key, payload varchar); insert into idle2 select g, md5(g::varchar) from generate_series(1, 1000) g;" || exit 2
  for lo in $(seq 1 $SLICE "$BY_ROWS"); do
    hi=$((lo + SLICE - 1)); [ $hi -gt "$BY_ROWS" ] && hi=$BY_ROWS
    "${RW[@]}" -c "insert into idle select g, repeat(md5(g::varchar), 12) from generate_series($lo, $hi) g;" || exit 2
  done
  "${RW[@]}" -c "flush; set streaming_parallelism = 2; set streaming_use_snapshot_backfill = false; create materialized view by_down as $BY_DOWN; create materialized view by_indep as $BY_INDEP; flush;" || exit 2
  "${RW[@]}" -c "set streaming_parallelism = 2; explain create materialized view by_down2 as $BY_DOWN;" > "$OUT/plan_by_down.txt" 2>&1 || true
fi
if [ "$EXTRA_MVS" -gt 0 ]; then
  # Many small actors behind the upstream table that gets blocked.
  {
    echo "set streaming_parallelism = 2;"
    for i in $(seq 1 "$EXTRA_MVS"); do
      echo "create materialized view f_$i as select id, amount from ma where id % $EXTRA_MVS = $((i - 1));"
    done
    echo "flush;"
  } | "${RW[@]}" || exit 2
fi
"${RW[@]}" -c "select f.table_id as job, r.name, count(*) as actors from rw_catalog.rw_actors a join rw_catalog.rw_fragments f on a.fragment_id = f.fragment_id join rw_catalog.rw_relations r on r.id = f.table_id group by 1, 2 order by 1;" > "$OUT/actors_by_job.txt" 2>&1 || true
"${RW[@]}" -c "select a.actor_id, f.fragment_id, f.table_id as job, r.name from rw_catalog.rw_actors a join rw_catalog.rw_fragments f on a.fragment_id = f.fragment_id join rw_catalog.rw_relations r on r.id = f.table_id order by 1;" > "$OUT/actors.txt" 2>&1 || true
"${RW[@]}" -c "select id, name from rw_catalog.rw_relations union all select id, name from rw_catalog.rw_internal_tables order by 1;" > "$OUT/tables.txt" 2>&1 || true
echo "$(ts) setup done rss_mb=$(rss_mb) cgroup=$(cg_mem)" | tee "$OUT/timeline.log"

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
    echo "$(ts) ${lag:-NA} $(rss_mb) $hb_lag $(cg_mem)" >> "$OUT/lag.log"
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
METRIC_FILTER='^(jemalloc_|jvm_|lru_|stream_memory_usage|meta_barrier_|all_barrier_nums|in_flight_barrier_nums|last_committed_barrier_time|meta_snapshot_backfill|snapshot_backfill_|state_store_uploader_|state_store_uploading|state_store_sync|state_store_limit_memory_size|state_store_old_value_size|state_store_per_table_imm|uploading_memory_size|state_store_meta_cache|state_store_block_cache|state_store_prefetch_cache|block_cache_|data_cache|meta_cache|foyer_.*usage|process_resident_memory_bytes|stream_actor_count|stream_barrier_manager_progress|batch_total_mem|stream_total_mem|compactor_total|mem_table_spill|stream_agg_dirty_groups|stream_agg_pinned_dirty_groups|stream_agg_lookup_miss_count|stream_agg_total_lookup_count|stream_join_cached_entry_count|stream_agg_cached_entry_count|compactor_memory)'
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
    # W_TRAFFIC=1: the wide table changes too while the jobs on it are created.
    if [ "${W_TRAFFIC:-0}" = 1 ] && [ "$W_ROWS" -gt 0 ]; then
      wlo=$(((i * 7919) % W_ROWS + 1))
      timeout 20 "${RW[@]}" -c "update w set amp = amp + 1 where id between $wlo and $((wlo + 50));" > /dev/null 2>&1 || true
    fi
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
  echo "$(ts) dump $n rss_mb=$(rss_mb) cgroup=$(cg_mem)" >> "$OUT/timeline.log"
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

SQL[v1]="create materialized view v1 as
select id, grp, p1, p2, p3, count(*) as c from (select w.id, w.grp, w.p1, w.p2, w.p3 from w join d2 on w.grp = d2.grp) x group by id, grp, p1, p2, p3"
# `v3`: the same aggregation with `internal_last_seen_value` for one column and eight `min` and
# `max` calls, which keep their input in state tables (the input is not append-only).
SQL[v3]="create materialized view v3 as
select id, grp, max(p1) as a1, max(p2) as a2, max(p3) as a3, max(amp) as a4, min(p1) as i1, min(p2) as i2, min(p3) as i3, min(amp) as i4, count(*) as c from (select w.id, w.grp, w.amp, w.p1, w.p2, w.p3 from w join d2 on w.grp = d2.grp) x group by id, grp"
# `v4`: the mixed aggregation directly on the wide table, one row per group.
SQL[v4]="create materialized view v4 as
select id, grp, max(p1) as a1, max(p2) as a2, max(p3) as a3, max(amp) as a4, min(p1) as i1, min(p2) as i2, min(p3) as i3, min(amp) as i4, count(*) as c from w group by id, grp"
SQL[v2]="create materialized view v2 as
select id, max(grp) as grp, max(p1) as p1, max(p2) as p2, max(p3) as p3, count(*) as c from (select w.id, w.grp, w.p1, w.p2, w.p3 from w join d2 on w.grp = d2.grp) x group by id"

SESSION="set streaming_parallelism = ${JOB_PARALLELISM:-2}; set streaming_use_snapshot_backfill = $SNAPSHOT_BACKFILL;"
# LOCALITY=always: a locality provider in front of the aggregations of the jobs, whose backfill
# then delivers the rows in the order of the group key.
[ "${LOCALITY:-}" = always ] && SESSION="$SESSION set enable_locality_backfill = true; set locality_backfill_mode = 'always';"
[ "${LOCALITY:-}" = off ] && SESSION="$SESSION set enable_locality_backfill = false;"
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
    t0=$(date +%s.%N)
    "${RW[@]}" -c "$SESSION ${SQL[$j]};" > "$OUT/ddl_$j.log" 2>&1
    rc=$?
    echo "$(ts) created $j rc=$rc seconds=$(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN {printf "%.1f", b - a}')" >> "$OUT/timeline.log"
  ) &
  PIDS[$j]=$!
done

if [ "$BURST_ROWS" -gt 0 ]; then
  (
    sleep "$BURST_DELAY"
    echo "$(ts) burst start" >> "$OUT/timeline.log"
    burst_end=$((SECONDS + BURST_MIN * 60))
    pass=0
    while true; do
      pass=$((pass + 1))
      if [ "$BURST_MIN" -gt 0 ]; then [ $SECONDS -ge $burst_end ] && break; else [ $pass -gt "$BURST_PASSES" ] && break; fi
      if [ "$W_ROWS" -gt 0 ]; then
        timeout 900 "${RW[@]}" -c "update w set amp = $W_AMP + $pass where id <= $W_HOT;" > /dev/null 2>&1 \
          || echo "$(ts) burst statement failed or timed out (pass $pass)" >> "$OUT/timeline.log"
        continue
      fi
      for lo in $(seq 1 25000 "$BURST_ROWS"); do
        hi=$((lo + 24999)); [ $hi -gt "$BURST_ROWS" ] && hi=$BURST_ROWS
        timeout 600 "${RW[@]}" -c "update a set amount = amount + 7, payload = repeat(md5((id + $pass)::varchar), 3) where id between $lo and $hi; update b set note = md5((a_id + $pass + 1)::varchar), decided_at = decided_at + interval '1 second' where a_id between $lo and $hi;" > /dev/null 2>&1 \
          || echo "$(ts) burst statement failed or timed out ($lo)" >> "$OUT/timeline.log"
      done
    done
    echo "$(ts) burst end after $((pass - 1)) passes" >> "$OUT/timeline.log"
  ) &
  BURST_PID=$!
fi

# --- wait, and dump while the database graph is late -------------------------------------------
END=$((SECONDS + MAX_MINUTES * 60))
dumps=0
last_dump=$SECONDS
dead=0
alive=1
while [ $SECONDS -lt $END ]; do
  alive=0
  for j in $JOBSET; do kill -0 "${PIDS[$j]}" 2> /dev/null && alive=1; done
  bursting=0
  [ -n "${BURST_PID:-}" ] && kill -0 "$BURST_PID" 2> /dev/null && bursting=1
  [ $alive = 0 ] && [ $bursting = 0 ] && break
  if ! docker inspect -f '{{.State.Running}}' rw 2> /dev/null | grep -q true; then
    dead=1
    echo "$(ts) the node is not running: $(node_state)" | tee -a "$OUT/timeline.log"
    break
  fi
  if [ $dumps -lt "$MAX_DUMPS" ] && [ $((SECONDS - last_dump)) -ge "$DUMP_EVERY_S" ]; then
    dumps=$((dumps + 1)); last_dump=$SECONDS
    dump "run$dumps"
  fi
  sleep 5
done
timeout 60 "${RW[@]}" -c "select id, name from rw_catalog.rw_relations union all select id, name from rw_catalog.rw_internal_tables order by 1;" > "$OUT/tables_end.txt" 2>&1 || true
echo "$(ts) wait end (jobs still running: $alive)" | tee -a "$OUT/timeline.log"
# Throughput with ordinary barriers (POST_UPDATE_ROWS > 0, long epoch tables): once the jobs are
# created, the columns of `w` that the aggregation carries are updated, in statements of
# POST_UPDATE_SLICE rows and then in one statement, each followed by FLUSH, and timed.
POST_UPDATE_ROWS=${POST_UPDATE_ROWS:-0}
POST_UPDATE_SLICE=${POST_UPDATE_SLICE:-10000}
if [ "$POST_UPDATE_ROWS" -gt 0 ] && [ "$W_ROWS" -gt 0 ] && [ $dead = 0 ] && [ $alive = 0 ]; then
  elapsed() { awk -v a="$1" -v b="$(date +%s.%N)" 'BEGIN {printf "%.1f", b - a}'; }
  for pass in 1 2 3; do
    t0=$(date +%s.%N)
    for lo in $(seq 1 "$POST_UPDATE_SLICE" "$POST_UPDATE_ROWS"); do
      hi=$((lo + POST_UPDATE_SLICE - 1)); [ $hi -gt "$POST_UPDATE_ROWS" ] && hi=$POST_UPDATE_ROWS
      timeout 900 "${RW[@]}" -c "update w set p1 = repeat(md5((id + $pass)::varchar), 8) where id between $lo and $hi; flush;" > /dev/null 2>&1 \
        || echo "$(ts) post update statement failed ($lo)" >> "$OUT/timeline.log"
    done
    echo "$(ts) post update pass=$pass kind=slices rows=$POST_UPDATE_ROWS seconds=$(elapsed "$t0")" | tee -a "$OUT/timeline.log"
    t0=$(date +%s.%N)
    timeout 1800 "${RW[@]}" -c "update w set p2 = repeat(md5((id + $pass + 7)::varchar), 8) where id <= $POST_UPDATE_ROWS; flush;" > /dev/null 2>&1 \
      || echo "$(ts) post update statement failed (single)" >> "$OUT/timeline.log"
    echo "$(ts) post update pass=$pass kind=single rows=$POST_UPDATE_ROWS seconds=$(elapsed "$t0")" | tee -a "$OUT/timeline.log"
  done
  # The view against the batch query of its definition.
  timeout 600 "${RW[@]}" -c "select count(*) as differing from (select id, grp, p1, p2, p3, c from v1 except select id, grp, p1, p2, p3, count(*) from (select w.id, w.grp, w.p1, w.p2, w.p3 from w join d2 on w.grp = d2.grp) x group by id, grp, p1, p2, p3) d;" > "$OUT/post_update_diff.txt" 2>&1 || true
  echo "$(ts) post update differing rows: $(tr -d '[:space:]' < "$OUT/post_update_diff.txt" | cut -c1-80)" | tee -a "$OUT/timeline.log"
fi
if [ $dead = 0 ]; then
  [ $alive = 1 ] && dump timeout
  sleep 30
  dump after
fi
echo "$(ts) node state at the end: $(node_state) cgroup=$(cg_mem)" | tee -a "$OUT/timeline.log"
echo "node state at the end: $(node_state)" > "$OUT/exit_state_end.txt"
sudo dmesg 2> /dev/null | grep -i -E 'out of memory|oom-kill|killed process' | tail -5 > "$OUT/dmesg_oom.txt" || true
timeout 60 "${RW[@]}" -c "select name, total_key_count, (total_key_size + total_value_size) / 1048576 as mb from rw_catalog.rw_table_stats s join rw_catalog.rw_relations r on r.id = s.id order by 3 desc limit 40;" > "$OUT/table_stats.txt" 2>&1 || true

docker logs rw > "$OUT/node.log" 2>&1 || true
# --- summary -------------------------------------------------------------------------------------
{
  echo "barrier stall warnings in the node log: $(grep -c 'barrier not collected' "$OUT/node.log" 2> /dev/null)"
  echo "long epoch: w_rows=$W_ROWS w_amp=$W_AMP w_hot=$W_HOT burst_min=$BURST_MIN"
  grep -h -o 'StreamHashAgg {[^}]*}' "$OUT"/plan_v*.txt 2> /dev/null | head -4
  echo "memory: launch=$LAUNCH limit_mb=$MEM_LIMIT_MB total_mem_mb=$TOTAL_MEM_MB compute_mem_mb=$COMPUTE_MEM_MB side_mem_mb=$SIDE_MEM_MB mm_target_mb=$MM_TARGET_MB store=$STORE by_rows=$BY_ROWS extra_mvs=$EXTRA_MVS"
  cat "$OUT/exit_state_end.txt" 2> /dev/null
  grep -m 1 -o 'LRU watermark controller: .*' "$OUT/node.log" | cut -c1-200
  cut -c1-200 "$OUT/dmesg_oom.txt" 2> /dev/null
  echo "variant: bin_override=${BIN_OVERRIDE:-none} max_lagged=${MAX_LAGGED:-default} max_creating=$MAX_CREATING burst_passes=$BURST_PASSES selective=$SELECTIVE barrier_ms=$BARRIER_MS ckpt_freq=$CKPT_FREQ rows_a=$ROWS_A fanout=$FANOUT burst_rows=$BURST_ROWS jobset='$JOBSET' sink=$SINK snapshot_backfill=$SNAPSHOT_BACKFILL"
  cat "$OUT/timeline.log"
  awk '$2 != "NA" {if ($2 + 0 > m) {m = $2 + 0; t = $1} if ($3 + 0 > r) {r = $3 + 0; rt = $1}} $2 == "NA" {na++}
    END {printf "max_commit_lag_s=%.1f at %s; max_rss_mb=%d at %s; probe_failures=%d\n", m, t, r, rt, na}' "$OUT/lag.log"
  # Longest period with a commit lag above the threshold.
  awk -v s="$STALL_S" '$2 != "NA" && $2 + 0 > s {if (!on) {on = 1; st = $1} last = $1; n++} ($2 == "NA" || $2 + 0 <= s) && on {print "late period: " st " - " last; on = 0} END {if (on) print "late period: " st " - " last " (until the end)"}' "$OUT/lag.log"
} | tee "$OUT/summary.txt"
exit 0
