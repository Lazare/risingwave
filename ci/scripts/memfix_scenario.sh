#!/usr/bin/env bash
# Scenarios of the validation branch `proto/memory-small-fixes-ci` (synthetic data only).
#
# Usage: memfix_scenario.sh <binary> <output dir> <scenario>
#   ab-azurite, ab-minio: memory and read cost of the block cache, cached blocks decoded as
#     slices of the read buffer (A: RW_CI_SLICE_CACHED_BLOCKS=1, the behaviour before the change)
#     or with `Block::decode_owned` (B), phases A B A B on the same data. Each phase restarts the
#     node, runs a lookup join and point queries (cache misses through `get_block_response`), then
#     full scans (prefetch path, unchanged: control), and scrapes the memory counters.
#   mm: warning of the memory manager. Phase `normal`: default target, a streaming workload, no
#     warning expected. Phase `exhausted`: target far below the memory of the node, warnings
#     expected, no end line. Phase `episode`: memory held outside the streaming caches (CI
#     ballast) above the aggressive threshold for a while, then released: warnings, then one end
#     line.
set -uo pipefail

BIN=$(realpath "$1")
OUT=$(realpath -m "$2")
SCENARIO=$3
mkdir -p "$OUT"

DATA=/mnt/memfix-data
RW=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -t -A)
ts() { date -u +%H:%M:%S; }
now() { date +%s.%N; }
elapsed() { awk -v a="$1" -v b="$(now)" 'BEGIN {printf "%.2f", b - a}'; }
NODE_PID=
OBJ_ENV=()
STORE_URL="hummock+fs://$DATA/state_store"

start_store() {
  case "$1" in
    azurite)
      AZ_ACCOUNT=memfix
      AZ_KEY=$(head -c 32 /dev/urandom | base64)
      AZ_ENDPOINT="http://127.0.0.1:10000/$AZ_ACCOUNT"
      sudo mkdir -p /mnt/memfix-azurite && sudo chmod 777 /mnt/memfix-azurite
      docker run -d --name objstore --network host -e "AZURITE_ACCOUNTS=$AZ_ACCOUNT:$AZ_KEY" \
        -v /mnt/memfix-azurite:/data mcr.microsoft.com/azure-storage/azurite \
        azurite-blob --blobHost 127.0.0.1 --blobPort 10000 --skipApiVersionCheck --loose -l /data \
        > /dev/null || exit 2
      for _ in $(seq 1 60); do curl -s -o /dev/null -m 2 http://127.0.0.1:10000/ && break; sleep 1; done
      created=0
      for _ in $(seq 1 10); do
        sleep 3
        python3 "$(dirname "$0")/memfix_azure_container.py" "$AZ_ENDPOINT" "$AZ_ACCOUNT" "$AZ_KEY" hummock001 && { created=1; break; }
        az storage container create -n hummock001 --only-show-errors \
          --connection-string "DefaultEndpointsProtocol=http;AccountName=$AZ_ACCOUNT;AccountKey=$AZ_KEY;BlobEndpoint=$AZ_ENDPOINT;" \
          && { created=1; break; }
      done
      [ $created = 1 ] || { echo "cannot create the container"; docker logs objstore 2>&1 | tail -20; exit 2; }
      STORE_URL="hummock+azblob://hummock001"
      OBJ_ENV=("AZBLOB_ENDPOINT=$AZ_ENDPOINT" "AZBLOB_ACCOUNT_NAME=$AZ_ACCOUNT" "AZBLOB_ACCOUNT_KEY=$AZ_KEY")
      ;;
    minio)
      sudo mkdir -p /mnt/memfix-minio && sudo chmod 777 /mnt/memfix-minio
      mkdir -p /mnt/memfix-minio/hummock001
      started=0
      for img in minio/minio:latest quay.io/minio/minio:latest; do
        if docker pull -q "$img" > /dev/null 2>&1; then
          docker run -d --name objstore --network host -v /mnt/memfix-minio:/data \
            -e MINIO_ROOT_USER=hummockadmin -e MINIO_ROOT_PASSWORD=hummockadmin "$img" \
            server /data --address 127.0.0.1:9301 --console-address 127.0.0.1:9401 > /dev/null && started=1
          echo "object store: image $img"
          break
        fi
      done
      if [ $started = 0 ]; then
        curl -fsSL -m 600 https://rw-ci-deps-dist.s3.amazonaws.com/minio -o /tmp/minio-server \
          || curl -fsSL -m 600 https://dl.min.io/server/minio/release/linux-amd64/minio -o /tmp/minio-server || exit 2
        chmod +x /tmp/minio-server
        MINIO_ROOT_USER=hummockadmin MINIO_ROOT_PASSWORD=hummockadmin nohup /tmp/minio-server server /mnt/memfix-minio \
          --address 127.0.0.1:9301 --console-address 127.0.0.1:9401 > "$OUT/objstore.log" 2>&1 &
        echo "object store: released binary"
      fi
      for _ in $(seq 1 60); do curl -s -o /dev/null -m 2 http://127.0.0.1:9301/minio/health/live && break; sleep 1; done
      STORE_URL="hummock+minio://hummockadmin:hummockadmin@127.0.0.1:9301/hummock001"
      ;;
  esac
}

# start_node <label> <compute memory MiB> <extra compute options> [VAR=value...]
start_node() {
  local label=$1 mem=$2 extra=$3
  shift 3
  local cfg=$OUT/rw.toml
  env "${OBJ_ENV[@]}" "$@" "$BIN" standalone \
    "--meta-opts=--listen-addr 127.0.0.1:5690 --advertise-addr 127.0.0.1:5690 --dashboard-host 0.0.0.0:5691 --prometheus-host 0.0.0.0:1250 --backend sqlite --sql-endpoint $DATA/meta_store/standalone.db --state-store $STORE_URL --data-directory hummock_001 --config-path $cfg" \
    "--compute-opts=--config-path $cfg --listen-addr 127.0.0.1:5688 --advertise-addr 127.0.0.1:5688 --prometheus-listener-addr 0.0.0.0:1250 --parallelism 4 --total-memory-bytes $((mem * 1048576)) --role both --meta-address http://127.0.0.1:5690 $extra" \
    "--frontend-opts=--config-path $cfg --listen-addr 0.0.0.0:4566 --advertise-addr 127.0.0.1:4566 --prometheus-listener-addr 0.0.0.0:1250 --health-check-listener-addr 0.0.0.0:6786 --meta-addr http://127.0.0.1:5690 --frontend-total-memory-bytes=$((1024 * 1048576))" \
    "--compactor-opts=--config-path $cfg --listen-addr 127.0.0.1:6660 --advertise-addr 127.0.0.1:6660 --prometheus-listener-addr 0.0.0.0:1250 --meta-address http://127.0.0.1:5690 --compactor-total-memory-bytes=$((1536 * 1048576))" \
    > "$OUT/node-$label.log" 2>&1 &
  NODE_PID=$!
  local ok=0
  for _ in $(seq 1 120); do
    if timeout 30 "${RW[@]}" -c "create table if not exists warmup (v int); insert into warmup values (1); flush; select count(*) from warmup;" > /dev/null 2>&1; then ok=1; break; fi
    kill -0 "$NODE_PID" 2> /dev/null || break
    sleep 2
  done
  [ $ok = 1 ] || { echo "the node did not start ($label)"; grep -v DEBUG "$OUT/node-$label.log" | tail -40 | cut -c1-400; exit 2; }
  echo "$(ts) node $label started"
}

stop_node() {
  [ -n "$NODE_PID" ] || return
  kill "$NODE_PID" 2> /dev/null
  for _ in $(seq 1 60); do kill -0 "$NODE_PID" 2> /dev/null || break; sleep 1; done
  kill -9 "$NODE_PID" 2> /dev/null
  wait "$NODE_PID" 2> /dev/null
  NODE_PID=
}

metric() {
  # metric <scrape file> <series regex>: sum of the matching series.
  awk -v re="$2" '$1 ~ re {s += $2} END {printf "%.0f", s}' "$1"
}

scrape() {
  local f=$OUT/metrics-$1.txt
  curl -s -m 20 http://localhost:1250/metrics > "$f"
  local alloc active resident data entries
  alloc=$(metric "$f" '^jemalloc_allocated_bytes$')
  active=$(metric "$f" '^jemalloc_active_bytes$')
  resident=$(metric "$f" '^process_resident_memory_bytes$')
  data=$(metric "$f" '^foyer_memory_usage[{].*name="foyer.data".*[}]$')
  entries=$(metric "$f" '^foyer_memory_entries[{].*name="foyer.data".*[}]$')
  printf '%s jemalloc_allocated_mib=%d jemalloc_active_mib=%d rss_mib=%d block_cache_charged_mib=%d block_cache_entries=%d\n' \
    "$1" $((alloc / 1048576)) $((active / 1048576)) $((resident / 1048576)) $((data / 1048576)) "$entries" | tee -a "$OUT/memory.txt"
}

cleanup() {
  stop_node
  docker rm -f objstore > /dev/null 2>&1 || true
}
trap cleanup EXIT

sudo rm -rf "$DATA"
sudo mkdir -p "$DATA/state_store" "$DATA/meta_store"
sudo chmod -R 777 "$DATA"

case "$SCENARIO" in
ab-*)
  start_store "${SCENARIO#ab-}"
  cat > "$OUT/rw.toml" <<EOF
[storage.cache]
block_cache_capacity_mb = 256
meta_cache_capacity_mb = 64
EOF
  ROWS=${ROWS:-3000000}
  PROBE=${PROBE:-300000}
  start_node load 4096 ""
  "${RW[@]}" -c "create table t (id bigint primary key, p varchar); create table probe (id bigint primary key);" || exit 2
  t0=$(now)
  for lo in $(seq 1 250000 "$ROWS"); do
    hi=$((lo + 249999)); [ $hi -gt "$ROWS" ] && hi=$ROWS
    "${RW[@]}" -c "insert into t select g, repeat(md5(g::varchar), 4) from generate_series($lo, $hi) g;" || exit 2
  done
  # Ids spread over the whole table in a scattered order.
  "${RW[@]}" -c "insert into probe select distinct (g::bigint * 7919) % $ROWS + 1 from generate_series(1, $PROBE) g; flush;" || exit 2
  echo "$(ts) loaded in $(elapsed "$t0") s"
  # Give the compaction time to finish, so that the phases read the same layout.
  sleep 120
  "${RW[@]}" -c "select count(*) from rw_catalog.rw_hummock_sstables;" > "$OUT/sstables.txt" 2>&1 || true
  "${RW[@]}" -c "explain select count(*), sum(length(t.p)) from probe join t on probe.id = t.id;" | tee "$OUT/plan_lookup.txt"
  # 20000 point queries on scattered ids.
  awk -v n="$ROWS" 'BEGIN {srand(42); for (i = 0; i < 20000; i++) printf "select length(p) from t where id = %d;\n", int(rand() * n) + 1}' > "$OUT/points.sql"
  stop_node
  : > "$OUT/timings.txt"
  for phase in A1 B1 A2 B2 A3 B3; do
    vars=()
    [ "${phase:0:1}" = A ] && vars=(RW_CI_SLICE_CACHED_BLOCKS=1)
    start_node "$phase" 4096 "" "${vars[@]}"
    sleep 10
    scrape "$phase-start"
    for i in 1 2 3; do
      t0=$(now)
      "${RW[@]}" -c "select count(*), sum(length(t.p)) from probe join t on probe.id = t.id;" > /dev/null || echo "lookup join failed"
      echo "$phase lookup_join_$i $(elapsed "$t0")" | tee -a "$OUT/timings.txt"
    done
    t0=$(now)
    "${RW[@]}" -f "$OUT/points.sql" > /dev/null || echo "point queries failed"
    echo "$phase point_queries_20000 $(elapsed "$t0")" | tee -a "$OUT/timings.txt"
    sleep 10
    scrape "$phase-after-lookups"
    for i in 1 2; do
      t0=$(now)
      "${RW[@]}" -c "select count(*), sum(length(p)) from t;" > /dev/null || echo "full scan failed"
      echo "$phase full_scan_$i $(elapsed "$t0")" | tee -a "$OUT/timings.txt"
    done
    sleep 10
    scrape "$phase-after-scans"
    grep -c 'RW_CI_SLICE_CACHED_BLOCKS on=true' "$OUT/node-$phase.log" | sed "s/^/$phase slice_mode_lines=/" | tee -a "$OUT/memory.txt"
    stop_node
  done
  {
    echo "## $SCENARIO"
    echo '```'
    cat "$OUT/memory.txt"
    echo
    cat "$OUT/timings.txt"
    echo
    # Means per variant (A: slices, B: decode_owned).
    awk '{v = substr($1, 1, 1); k = $2; sub(/_[0-9]+$/, "", k); s[v " " k] += $3; n[v " " k]++}
      END {for (x in s) printf "mean %s %.2f s (n=%d)\n", x, s[x] / n[x], n[x]}' "$OUT/timings.txt" | sort
    echo '```'
  } > "$OUT/summary.md"
  ;;
mm)
  cat > "$OUT/rw.toml" <<EOF
[streaming.developer]
memory_manager_exhausted_warn_threshold_secs = 15
EOF
  PATTERN='memory manager has nothing left to evict|memory manager back below the aggressive threshold'
  workload() {
    # <seconds>: inserts into a table behind an aggregation with a cache.
    local end=$((SECONDS + $1)) i=0
    while [ $SECONDS -lt $end ]; do
      i=$((i + 1))
      timeout 30 "${RW[@]}" -c "insert into s select g, md5((g + $i)::varchar) from generate_series($((i * 20000)), $((i * 20000 + 19999))) g;" > /dev/null 2>&1 || true
      sleep 1
    done
  }
  : > "$OUT/lines.txt"
  start_node normal 4096 ""
  "${RW[@]}" -c "create table s (k bigint, v varchar); create materialized view ms as select k % 100000 as g, count(*) as c, max(v) as m from s group by 1;" || exit 2
  workload 120
  scrape normal
  echo "normal: $(grep -c -E "$PATTERN" "$OUT/node-normal.log") lines (expected 0)" | tee -a "$OUT/lines.txt"
  stop_node

  start_node exhausted 4096 "--memory-manager-target-bytes 134217728"
  workload 80
  scrape exhausted
  echo "exhausted: $(grep -c -E "$PATTERN" "$OUT/node-exhausted.log") lines (expected 2 or 3 warnings, at 15 s, 45 s and maybe 105 s, no end line)" | tee -a "$OUT/lines.txt"
  stop_node

  echo 0 > "$OUT/ballast"
  start_node episode 4096 "--memory-manager-target-bytes 2147483648" "RW_CI_MM_BALLAST_FILE=$OUT/ballast"
  sleep 20
  scrape episode-before
  active=$(metric "$OUT/metrics-episode-before.txt" '^jemalloc_active_bytes$')
  ballast=$(( (2147483648 * 9 / 10 - active) / 1048576 + 256 ))
  echo "$(ts) ballast ${ballast} MiB"
  echo "$ballast" > "$OUT/ballast"
  workload 70
  scrape episode-held
  echo 0 > "$OUT/ballast"
  echo "$(ts) ballast released"
  workload 40
  scrape episode-after
  echo "episode: $(grep -c -E "$PATTERN" "$OUT/node-episode.log") lines (expected warnings at 15 s and 45 s, then one end line)" | tee -a "$OUT/lines.txt"
  stop_node
  {
    echo "## $SCENARIO"
    echo '```'
    cat "$OUT/lines.txt"
    cat "$OUT/memory.txt"
    for p in normal exhausted episode; do
      echo "--- $p"
      grep -E "$PATTERN|CI ballast" "$OUT/node-$p.log" | sed 's/\x1b\[[0-9;]*m//g' | cut -c1-900
    done
    echo '```'
  } > "$OUT/summary.md"
  ;;
*)
  echo "unknown scenario $SCENARIO"; exit 2 ;;
esac
cat "$OUT/summary.md"
exit 0
