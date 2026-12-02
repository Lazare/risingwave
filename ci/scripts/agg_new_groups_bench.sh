#!/usr/bin/env bash
# Backfill of an aggregation whose groups are almost all new (scratch branch, synthetic data only).
#
# Starts a fresh single node from <binary>, loads two tables, then creates (snapshot backfill)
#   select md5((t1.id / 2)::varchar) as g, max(a1), ..., max(a4), max(b1), ..., max(b4)
#   from t1 join t2 on t1.k = t2.k group by 1
# whose groups get two rows each: eight `max` calls over the output of a join (materialized
# inputs). Prints one `RESULT` line: duration of the creation, reads of the state tables of the
# aggregation per input row (iterators and point gets, from the metrics, by table), lookups and
# misses of the caches of the aggregation, peak resident memory, and the rows by which the view
# differs from its batch query.
#
# Usage: agg_new_groups_bench.sh <binary> <output dir> <variant label> <repetition>
# Environment: N_ROWS (rows of t1), N_KEYS (rows of t2), PAR (parallelism), STORE (fs|minio),
# OBJ_DELAY_MS (with minio: delay added to every request to the object store).
set -uo pipefail

BIN=$(realpath "$1")
VARIANT=$3
REP=$4
OUT=$(realpath -m "$2/$VARIANT-$REP")
N_ROWS=${N_ROWS:-1500000}
N_KEYS=${N_KEYS:-100000}
PAR=${PAR:-2}
STORE=${STORE:-fs}
OBJ_DELAY_MS=${OBJ_DELAY_MS:-0}
DATA=${DATA:-/mnt/agg-new-groups-data}

mkdir -p "$OUT"
cat > "$OUT/rw.toml" <<EOF
[server]
metrics_level = "Debug"

[system]
barrier_interval_ms = 1000
checkpoint_frequency = 10
EOF

sudo rm -rf "$DATA"
sudo mkdir -p "$DATA"
sudo chown "$(id -u):$(id -g)" "$DATA"

STORE_ENV=()
OBJ_PID=
if [ "$STORE" = minio ]; then
  [ -x /tmp/minio-server ] || {
    curl -fsSL -m 600 https://rw-ci-deps-dist.s3.amazonaws.com/minio -o /tmp/minio-server \
      || curl -fsSL -m 600 https://dl.min.io/server/minio/release/linux-amd64/minio -o /tmp/minio-server || exit 2
    chmod +x /tmp/minio-server
  }
  mkdir -p "$DATA/objstore/hummock001"
  MINIO_ROOT_USER=hummockadmin MINIO_ROOT_PASSWORD=hummockadmin /tmp/minio-server server "$DATA/objstore" \
    --address 127.0.0.1:9301 --console-address 127.0.0.1:9401 > "$OUT/objstore.log" 2>&1 &
  OBJ_PID=$!
  for _ in $(seq 1 60); do
    curl -s -o /dev/null -m 2 http://127.0.0.1:9301/minio/health/live && break
    sleep 1
  done
  if [ "$OBJ_DELAY_MS" -gt 0 ]; then
    # Only the packets to the object store are delayed: once per request.
    sudo tc qdisc del dev lo root 2> /dev/null || true
    sudo tc qdisc add dev lo root handle 1: prio bands 4 || exit 2
    sudo tc qdisc add dev lo parent 1:4 handle 40: netem delay "${OBJ_DELAY_MS}ms" || exit 2
    sudo tc filter add dev lo parent 1: protocol ip prio 1 u32 match ip dport 9301 0xffff flowid 1:4 || exit 2
  fi
  STORE_ENV=(RW_STATE_STORE=hummock+minio://hummockadmin:hummockadmin@127.0.0.1:9301/hummock001 RW_DATA_DIRECTORY=hummock_001)
fi

RW=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -t -A)
ts() { date -u +%H:%M:%S; }
now() { date +%s.%N; }
elapsed() { awk -v a="$1" -v b="$(now)" 'BEGIN {printf "%.1f", b - a}'; }

env "${STORE_ENV[@]}" RUST_LOG=info "$BIN" single_node --config-path "$OUT/rw.toml" \
  --store-directory "$DATA" --prometheus-listener-addr 127.0.0.1:1250 > "$OUT/node.log" 2>&1 &
NODE=$!
for _ in $(seq 1 120); do
  "${RW[@]}" -c "select 1" > /dev/null 2>&1 && break
  sleep 2
done
"${RW[@]}" -c "select 1" > /dev/null || { echo "node did not start"; tail -40 "$OUT/node.log"; exit 2; }

(
  peak=0
  while kill -0 "$NODE" 2> /dev/null; do
    r=$(ps -o rss= -p "$NODE" 2> /dev/null | tr -d ' ')
    [ -n "$r" ] && [ "$r" -gt "$peak" ] && { peak=$r; echo "$peak" > "$OUT/peak_rss_kb"; }
    sleep 1
  done
) &
RSS_PID=$!

# --- synthetic tables ----------------------------------------------------------------------------
"${RW[@]}" -c "set streaming_parallelism = $PAR;
create table t1 (id int primary key, k int, a1 int, a2 int, a3 int, a4 int);
create table t2 (k int primary key, b1 int, b2 int, b3 int, b4 int);" || exit 2
t0=$(now)
"${RW[@]}" -c "insert into t2 select g, g * 7 % 1009, g * 11 % 1013, g * 13 % 1019, g * 17 % 1021 from generate_series(0, $((N_KEYS - 1))) g;" || exit 2
for lo in $(seq 1 500000 "$N_ROWS"); do
  hi=$((lo + 499999)); [ $hi -gt "$N_ROWS" ] && hi=$N_ROWS
  "${RW[@]}" -c "insert into t1 select g, g % $N_KEYS, g * 3 % 10007, g * 5 % 10009, g * 7 % 10037, g * 9 % 10039 from generate_series($lo, $hi) g;" || exit 2
done
"${RW[@]}" -c "flush;" || exit 2
LOAD_S=$(elapsed "$t0")

Q="select md5((t1.id / 2)::varchar) as g, max(a1) as m1, max(a2) as m2, max(a3) as m3, max(a4) as m4, max(b1) as m5, max(b2) as m6, max(b3) as m7, max(b4) as m8 from t1 join t2 on t1.k = t2.k group by md5((t1.id / 2)::varchar)"
SESSION="set streaming_parallelism = $PAR; set streaming_use_snapshot_backfill = true;"
"${RW[@]}" -c "$SESSION explain create materialized view mv as $Q;" > "$OUT/plan.txt" 2>&1
curl -s -m 20 http://127.0.0.1:1250/metrics > "$OUT/metrics_before.txt" || true

echo "$(ts) create start variant=$VARIANT rep=$REP" | tee -a "$OUT/timeline.log"
t0=$(now)
"${RW[@]}" -c "$SESSION create materialized view mv as $Q;" > "$OUT/ddl.log" 2>&1
DDL_RC=$?
DDL_S=$(elapsed "$t0")
echo "$(ts) created rc=$DDL_RC seconds=$DDL_S" | tee -a "$OUT/timeline.log"
curl -s -m 20 http://127.0.0.1:1250/metrics > "$OUT/metrics_after.txt" || true
# The state tables of the aggregation, by name: the intermediate states and one per `max` call.
"${RW[@]}" -c "select id, name from rw_internal_tables where name like '%hashagg%' order by id;" > "$OUT/agg_tables.txt" 2>&1
"${RW[@]}" -c "flush;" > /dev/null 2>&1
DIFF=$("${RW[@]}" -c "select count(*) from ((select * from mv except ($Q)) union all (($Q) except select * from mv)) d;" 2>&1 | tr -d '[:space:]' | cut -c1-60)
ROWS=$("${RW[@]}" -c "select count(*) from mv;" 2>&1 | tr -d '[:space:]' | cut -c1-30)

kill "$NODE" 2> /dev/null
wait "$NODE" 2> /dev/null
kill "$RSS_PID" 2> /dev/null
[ -n "$OBJ_PID" ] && kill "$OBJ_PID" 2> /dev/null
[ "$OBJ_DELAY_MS" -gt 0 ] && sudo tc qdisc del dev lo root 2> /dev/null
PEAK_MB=$(( $(cat "$OUT/peak_rss_kb" 2> /dev/null || echo 0) / 1024 ))

# Counters of the run: after minus before, summed over every label, optionally only for the
# label values in a file (one per line), e.g. the table ids of the aggregation.
metric() {
  local name=$1 label=${2:-} ids=${3:-/dev/null}
  awk -v n="$name" -v l="$label" '
    FNR == 1 {file++}
    file == 1 {ids[$1] = 1; next}
    (index($1, n "{") == 1 || $1 == n) {
      if (l != "") {
        if (!match($0, l "=\"[^\"]*\"")) next
        v = substr($0, RSTART + length(l) + 2, RLENGTH - length(l) - 3)
        if (!(v in ids)) next
      }
      s[file] += $NF
    }
    END {printf "%d", s[3] - s[2]}' "$ids" "$OUT/metrics_before.txt" "$OUT/metrics_after.txt"
}
cut -d'|' -f1 "$OUT/agg_tables.txt" | grep -E '^[0-9]+$' > "$OUT/agg_table_ids.txt"
ITERS=$(metric state_store_iter_init_duration_count table_id "$OUT/agg_table_ids.txt")
GETS=$(metric state_store_get_duration_count table_id "$OUT/agg_table_ids.txt")
ALL_ITERS=$(metric state_store_iter_init_duration_count)
ALL_GETS=$(metric state_store_get_duration_count)
READS_PER_ROW=$(awk -v i="$ITERS" -v g="$GETS" -v n="$N_ROWS" 'BEGIN {printf "%.2f", (i + g) / n}')
ROWS_PER_S=$(awk -v d="$DDL_S" -v n="$N_ROWS" 'BEGIN {if (d > 0) printf "%.0f", n / d; else print 0}')
STATE_LOOKUPS=$(metric stream_agg_state_cache_lookup_count)
STATE_MISSES=$(metric stream_agg_state_cache_miss_count)
AGG_MISS=$(metric stream_agg_lookup_miss_count)
AGG_TOTAL=$(metric stream_agg_lookup_total_count)

LINE="RESULT variant=$VARIANT rep=$REP store=$STORE delay_ms=$OBJ_DELAY_MS rc=$DDL_RC ddl_s=$DDL_S rows_per_s=$ROWS_PER_S load_s=$LOAD_S agg_iters=$ITERS agg_gets=$GETS agg_reads_per_row=$READS_PER_ROW all_iters=$ALL_ITERS all_gets=$ALL_GETS state_cache_lookups=$STATE_LOOKUPS state_cache_misses=$STATE_MISSES group_lookups=$AGG_TOTAL group_misses=$AGG_MISS peak_rss_mb=$PEAK_MB mv_rows=$ROWS diff=$DIFF"
echo "$LINE" | tee "$OUT/result.txt"
gzip -f "$OUT/node.log" "$OUT/metrics_before.txt" "$OUT/metrics_after.txt" 2> /dev/null
sudo rm -rf "$DATA"
exit 0
