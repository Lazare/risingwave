#!/usr/bin/env bash
# Reproduction of the gap between the memory of batch queries and what the batch memory
# governance accounts: a single node, synthetic tables with wide JSON documents, views that
# deduplicate and join them, and concurrent dbt-like data tests. Samples the RSS and the jemalloc
# stats every second (and the budget of each query when the binary logs a `batch memory journal`,
# a diagnostic build), and dumps jemalloc heap profiles while the queries run.
#
# Usage: run.sh <risingwave binary> <output dir>
# Environment: ROWS (rows of the large tables), TOTAL_MEMORY_BYTES, PARALLELISM, WORKERS, ROUNDS,
# EXPERIMENTS (names among default, fixed, scan_bound, cap4, prefetch_limit, exchange, phased,
# mitigations, recommended, alone), SETTLE_SECS, RW_STATE_STORE (an object store, e.g. MinIO),
# JEPROF (path of jeprof), CHECK_EXPERIMENT and CHECK_TOLERANCE (see analyze.py),
# PROFILE (1 by default: heap profiles; 0: no sampling of allocations, no dumps, as deployed),
# WARMUP (0 by default; 1: each query once alone before the experiments, recorded as the
# experiment `warmup`, so that the caches of the node are warm, as on a node that has been
# running), NODE_MALLOC_CONF (more jemalloc options), EXTRA_TOML (appended to the config file).
set -uo pipefail

BIN=$(realpath "$1")
OUT=$(realpath -m "$2")
HERE=$(cd "$(dirname "$0")" && pwd)
ROWS=${ROWS:-300000}
TOTAL_MEMORY_BYTES=${TOTAL_MEMORY_BYTES:-8589934592}
PARALLELISM=${PARALLELISM:-16}
WORKERS=${WORKERS:-4}
ROUNDS=${ROUNDS:-2}
EXPERIMENTS=${EXPERIMENTS:-"default mitigations alone"}
EXPERIMENT_TIMEOUT=${EXPERIMENT_TIMEOUT:-1500}
DATA=$OUT/data
mkdir -p "$OUT" "$DATA" "$OUT/heap"

export PGHOST=127.0.0.1 PGPORT=4566 PGUSER=root PGDATABASE=dev
export RW_META_ADDR=http://127.0.0.1:5690
psql_q() { psql -X -v ON_ERROR_STOP=1 -At "$@"; }

# The compactor of a single node with little memory needs more than twice an SST.
cat > "$OUT/risingwave.toml" <<'TOML'
[server.heap_profiling]
enable_auto = false

[storage]
compactor_memory_limit_mb = 1024
# Slow concurrent queries must not fail because their snapshot left the recent versions.
max_cached_recent_versions_number = 2000
TOML
printf '%b\n' "${EXTRA_TOML:-}" >> "$OUT/risingwave.toml"

# An object store behind HTTP (Azurite, MinIO) when RW_STATE_STORE is set, like a deployment on S3 or Azure
# Blob: the local file system backend of a single node pins a 2 MiB read buffer per read.
if [ -n "${RW_STATE_STORE:-}" ]; then
  export RW_DATA_DIRECTORY="hummock_$(basename "$OUT")"
fi

echo "== start the node"
# Heap profiling sampled every 512 KB of allocations (PROFILE=1).
PROFILE=${PROFILE:-1}
if [ "$PROFILE" = 1 ]; then
  CONF="prof:true,prof_active:true,lg_prof_sample:19"
else
  CONF="prof:false"
fi
[ -n "${NODE_MALLOC_CONF:-}" ] && CONF="$CONF,$NODE_MALLOC_CONF"
MALLOC_CONF="$CONF" \
RUST_LOG="info,risingwave_storage=warn,risingwave_meta=warn,risingwave_stream=warn" \
RW_HEAP_PROFILING_DIR="$OUT/heap" \
  "$BIN" single-node --store-directory "$DATA" --config-path "$OUT/risingwave.toml" \
    --prometheus-listener-addr 127.0.0.1:1250 \
    --total-memory-bytes "$TOTAL_MEMORY_BYTES" --parallelism "$PARALLELISM" \
    > "$OUT/node.log" 2>&1 &
NODE=$!
for i in $(seq 1 120); do
  psql_q -c "select 1" >/dev/null 2>&1 && break
  sleep 2
done
psql_q -c "select version()" || { tail -50 "$OUT/node.log"; exit 1; }
grep -m1 "batch query memory limits" "$OUT/node.log" | tee "$OUT/limits.txt"

python3 "$HERE/sampler.py" "$NODE" http://127.0.0.1:1250/metrics "$OUT/samples.csv" &
SAMPLER=$!

echo "== load ROWS=$ROWS"
FACT="jsonb_build_object('src', case when x % 3 = 0 then 'p1' when x % 3 = 1 then 'p2' else 'p3' end, 'status', case when x % 7 = 0 then 'failed' else 'ok' end, 'amount', x % 100000, 'payload', repeat(md5(x::varchar), 20), 'nested', jsonb_build_object('a', md5((x + 1)::varchar), 'b', repeat(md5((x + 2)::varchar), 10)), 'tags', jsonb_build_array(md5((x + 3)::varchar), md5((x + 4)::varchar), 'k' || (x % 50)::varchar))"
start=$(date +%s)
sed -e "s/ROWS/$ROWS/g" -e "s#FACT#$FACT#g" "$HERE/setup.sql" > "$OUT/setup.expanded.sql"
psql_q -f "$OUT/setup.expanded.sql" > "$OUT/setup.out" 2>&1 || { cat "$OUT/setup.out"; exit 1; }
echo "loaded in $(( $(date +%s) - start )) s"
psql_q -c "select count(*) from t1" -c "select count(*) from t5"
# Let the compaction settle, so that scans read compacted levels as in a long-running deployment.
sleep "${SETTLE_SECS:-150}"

heap_dump() {
  # One dump of the whole process (single node: one jemalloc heap), renamed by label.
  local label=$1 before after f
  [ "$PROFILE" = 1 ] || return 0
  before=$(ls "$OUT/heap" | sort)
  "$BIN" ctl profile heap --dir "$OUT/heap" --worker-type compute-node >> "$OUT/ctl.log" 2>&1
  after=$(ls "$OUT/heap" | sort)
  for f in $(comm -13 <(echo "$before") <(echo "$after")); do
    mv "$OUT/heap/$f" "$OUT/heap/$label.$(date +%s).heap" 2>/dev/null || true
  done
}

settings_of() {
  case $1 in
    default|alone|warmup) echo "" ;;
    fixed) echo "set batch_scan_adaptive_vnode_iterators = false;" ;;
    cap4) echo "set batch_scan_max_open_vnode_iterators = 4;" ;;
    scan_bound) echo "set batch_scan_max_open_vnode_iterators = 8;" ;;
    prefetch_limit) echo "set batch_scan_prefetch_within_query_limit = true;" ;;
    exchange) echo "set batch_exchange_buffer_max_mb = 8; set batch_compact_shuffle_output = true;" ;;
    phased) echo "set batch_phased_stages = true;" ;;
    recommended) echo "set batch_scan_max_open_vnode_iterators = 4;" ;;
    mitigations) echo "set batch_scan_max_open_vnode_iterators = 8; set batch_exchange_buffer_max_mb = 8; set batch_compact_shuffle_output = true; set batch_phased_stages = true; set batch_spill_group_topn = true; set batch_spill_on_memory_wait = true;" ;;
  esac
}

# Splits queries.sql into one file per query (q1..q4).
awk '/^-- q[0-9]+:/{n++} {print > (dir "/q" n ".sql")}' dir="$OUT" "$HERE/queries.sql"
NQ=$(ls "$OUT"/q[0-9].sql | wc -l)

worker() {
  local exp=$1 w=$2 rounds=$3 queries=$4 settings q t0 rc
  settings=$(settings_of "$exp")
  for r in $(seq 1 "$rounds"); do
    for q in $queries; do
      t0=$(date +%s.%N)
      { echo "$settings"; cat "$OUT/q$q.sql"; } | psql_q -f - > "$OUT/$exp.w$w.r$r.q$q.out" 2>&1
      rc=$?
      echo "$exp w$w r$r q$q rc=$rc start=$t0 end=$(date +%s.%N)" >> "$OUT/queries.log"
    done
  done
}

if [ "${WARMUP:-0}" = 1 ]; then
  echo "== warm up"
  sleep 15
  echo "warmup start $(date +%s)" >> "$OUT/phases.log"
  for q in $(seq 1 "$NQ"); do worker warmup 0 1 "$q"; done
  echo "warmup end $(date +%s)" >> "$OUT/phases.log"
  sleep 30
fi

for exp in $EXPERIMENTS; do
  echo "== experiment $exp"
  sleep 15
  heap_dump "$exp.base"
  echo "$exp start $(date +%s)" >> "$OUT/phases.log"
  pids=()
  if [ "$exp" = alone ]; then
    for q in $(seq 1 "$NQ"); do
      worker "$exp" 0 1 "$q"
      sleep 10
      heap_dump "$exp.after-q$q"
    done &
    pids+=($!)
  else
    for w in $(seq 1 "$WORKERS"); do
      # Each worker starts at a different query.
      order=$(for k in $(seq 0 $((NQ - 1))); do echo $(( (w + k - 1) % NQ + 1 )); done | tr '\n' ' ')
      worker "$exp" "$w" "$ROUNDS" "$order" &
      pids+=($!)
    done
  fi
  ( while true; do sleep 15; heap_dump "$exp.run"; done ) &
  dumper=$!
  deadline=$(( $(date +%s) + EXPERIMENT_TIMEOUT ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    alive=0
    for p in "${pids[@]}"; do kill -0 "$p" 2>/dev/null && alive=1; done
    [ $alive = 0 ] && break
    sleep 5
  done
  for p in "${pids[@]}"; do kill "$p" 2>/dev/null; done
  pkill -f "psql -X" 2>/dev/null
  kill $dumper 2>/dev/null
  echo "$exp end $(date +%s)" >> "$OUT/phases.log"
  sleep 20
  heap_dump "$exp.after"
done

kill $SAMPLER 2>/dev/null
grep "batch memory journal\|batch query memory\|batch scan storage reads\|still waits\|fails" "$OUT/node.log" > "$OUT/journal.log"
kill $NODE 2>/dev/null
wait $NODE 2>/dev/null
rm -rf "$DATA"

echo "== analyze"
python3 "$HERE/analyze.py" "$OUT" "$BIN" "${JEPROF:-jeprof}" | tee "$OUT/summary.md"
