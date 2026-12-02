#!/usr/bin/env bash
# Backfill of an aggregation with materialized input states, with or without a locality provider
# directly below it (scratch branch, synthetic data only).
#
# Starts the four components of a node (`standalone`) from <binary>, on an S3-compatible object
# store with a delay on every request (or the local file system), loads synthetic tables, then
# creates with snapshot backfill one materialized view grouped by a hash-like key (the md5 of a
# row id, primary key of `a`), with eight `max` calls on a retractable input, one
# `internal_last_seen_value` (a column of `a` determined by its primary key) and a `count`, over
#   join:  a join b on a.id = b.a_id               (FANOUT rows of b per row of a, scattered)
#   union: (a join b) union all (a join c)
#   uscan: no join, `b union all c` grouped by md5(b.a_id) with last_value, first_value, max
# while small changes of the tables run in the background. Prints one `RESULT` line: duration of
# the creation, largest epoch of an aggregation actor (rows, its duration and the duration of its
# barrier flush, from the `epoch_probe` lines), latency of the barriers of the job (max, p90,
# median, at meta), peak resident memory, cache misses and state reads of the aggregation,
# locality providers in the plan, and the rows by which the view differs from its batch query.
#
# Usage: provider_agg_bench.sh <binary> <output dir> <shape> <variant> <repetition>
# Variants: prov (`locality_backfill_skip_provider_below_materialized_agg = false`: a provider
# below the aggregation), noprov (= true), off (no locality backfill at all).
# Environment: N_A, FANOUT, PAR, BARRIER_MS, CKPT_FREQ, COMPUTE_MEM_MB, STORE (fs|minio),
# OBJ_DELAY_MS (minio: delay of every packet to the object store, applied after the load),
# CACHE_MB (block and meta caches), SHARED_BUFFER_MB, DML (1: changes during the backfill), STR_REP.
set -uo pipefail

BIN=$(realpath "$1")
SHAPE=$3
VARIANT=$4
REP=$5
OUT=$(realpath -m "$2/$SHAPE-$VARIANT-$REP")
N_A=${N_A:-500000}
FANOUT=${FANOUT:-4}
PAR=${PAR:-2}
BARRIER_MS=${BARRIER_MS:-2000}
CKPT_FREQ=${CKPT_FREQ:-15}
COMPUTE_MEM_MB=${COMPUTE_MEM_MB:-6144}
STORE=${STORE:-minio}
OBJ_DELAY_MS=${OBJ_DELAY_MS:-5}
CACHE_MB=${CACHE_MB:-64}
SHARED_BUFFER_MB=${SHARED_BUFFER_MB:-1024}
DML=${DML:-1}
# Width of the string columns of `b` and `c`: md5 repeated STR_REP times.
STR_REP=${STR_REP:-1}
DATA=${DATA:-/mnt/provider-agg-data}

mkdir -p "$OUT"
cat > "$OUT/rw.toml" <<EOF
[server]
metrics_level = "Debug"

[storage]
shared_buffer_capacity_mb = $SHARED_BUFFER_MB

[storage.cache]
block_cache_capacity_mb = $CACHE_MB
meta_cache_capacity_mb = $CACHE_MB

[system]
barrier_interval_ms = $BARRIER_MS
checkpoint_frequency = $CKPT_FREQ
EOF

sudo tc qdisc del dev lo root 2> /dev/null || true
for _ in $(seq 1 60); do (exec 3<>/dev/tcp/127.0.0.1/4566) 2> /dev/null || break; sleep 2; done
sudo rm -rf "$DATA"
sudo mkdir -p "$DATA/state_store"
sudo chown -R "$(id -u):$(id -g)" "$DATA"

STORE_URL="hummock+fs://$DATA/state_store"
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
  STORE_URL="hummock+minio://hummockadmin:hummockadmin@127.0.0.1:9301/hummock001"
fi

RW=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -t -A)
ts() { date -u +%H:%M:%S; }
now() { date +%s.%N; }
elapsed() { awk -v a="$1" -v b="$(now)" 'BEGIN {printf "%.1f", b - a}'; }

CFG="$OUT/rw.toml"
NODE_CMD=(standalone
  "--meta-opts=--listen-addr 127.0.0.1:5690 --advertise-addr 127.0.0.1:5690 --dashboard-host 127.0.0.1:5691 --prometheus-host 127.0.0.1:1250 --backend sqlite --sql-endpoint $DATA/meta.db --state-store $STORE_URL --data-directory hummock_001 --config-path $CFG"
  "--compute-opts=--config-path $CFG --listen-addr 127.0.0.1:5688 --advertise-addr 127.0.0.1:5688 --prometheus-listener-addr 127.0.0.1:1250 --parallelism 4 --total-memory-bytes $((COMPUTE_MEM_MB * 1048576)) --role both --meta-address http://127.0.0.1:5690"
  "--frontend-opts=--config-path $CFG --listen-addr 0.0.0.0:4566 --advertise-addr 127.0.0.1:4566 --prometheus-listener-addr 127.0.0.1:1250 --health-check-listener-addr 127.0.0.1:6786 --meta-addr http://127.0.0.1:5690 --frontend-total-memory-bytes=$((1200 * 1048576))"
  "--compactor-opts=--config-path $CFG --listen-addr 127.0.0.1:6660 --advertise-addr 127.0.0.1:6660 --prometheus-listener-addr 127.0.0.1:1250 --meta-address http://127.0.0.1:5690 --compactor-total-memory-bytes=$((1200 * 1048576))")
RUST_LOG="info,epoch_probe=info" "$BIN" "${NODE_CMD[@]}" > "$OUT/node.log" 2>&1 &
NODE=$!
for _ in $(seq 1 120); do
  "${RW[@]}" -c "select 1" > /dev/null 2>&1 && break
  sleep 2
done
"${RW[@]}" -c "select 1" > /dev/null || { echo "node did not start"; tail -40 "$OUT/node.log"; exit 2; }
# A failure below stops the node and the object store of this run.
trap 'kill "$NODE" ${OBJ_PID:+"$OBJ_PID"} 2> /dev/null; wait "$NODE" 2> /dev/null' EXIT
# The frontend answers before the compute node has registered: wait until a table can be created.
for _ in $(seq 1 60); do
  "${RW[@]}" -c "create table ready_probe (x int); drop table ready_probe;" > /dev/null 2>&1 && break
  sleep 2
done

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
# `a`: primary key `h` = md5 of the row id, joined on `id`; `b` and `c`: FANOUT rows per row of
# `a`, spread over their primary key order, so that the rows of one group come from far apart.
"${RW[@]}" -c "set streaming_parallelism = $PAR;
create table a (h varchar primary key, id int, grp int, pa varchar);
create table b (id int primary key, a_id int, v1 int, v2 int, v3 int, v4 int, s1 varchar, s2 varchar, s3 varchar, s4 varchar);
create table c (id int primary key, a_id int, v1 int, v2 int, v3 int, v4 int, s1 varchar, s2 varchar, s3 varchar, s4 varchar);" || exit 2
t0=$(now)
"${RW[@]}" -c "insert into a select md5(g::varchar), g, g % 1000, md5((g + 1)::varchar) from generate_series(1, $N_A) g;" || exit 2
total=$((N_A * FANOUT))
for lo in $(seq 1 400000 "$total"); do
  hi=$((lo + 399999)); [ $hi -gt "$total" ] && hi=$total
  "${RW[@]}" -c "insert into b select g, (g::bigint * 7919 % $N_A)::int + 1, g % 10007, g % 10009, g % 10037, g % 10039, repeat(md5(g::varchar), $STR_REP), repeat(md5((g + 3)::varchar), $STR_REP), repeat(md5((g + 5)::varchar), $STR_REP), repeat(md5((g + 7)::varchar), $STR_REP) from generate_series($lo, $hi) g;" || exit 2
  if [ "$SHAPE" = union ] || [ "$SHAPE" = uscan ]; then
    "${RW[@]}" -c "insert into c select g, (g::bigint * 104729 % $N_A)::int + 1, g % 997, g % 991, g % 983, g % 977, repeat(md5((g + 11)::varchar), $STR_REP), repeat(md5((g + 13)::varchar), $STR_REP), repeat(md5((g + 17)::varchar), $STR_REP), repeat(md5((g + 19)::varchar), $STR_REP) from generate_series($lo, $hi) g;" || exit 2
  fi
done
"${RW[@]}" -c "flush;" || exit 2
LOAD_S=$(elapsed "$t0")

if [ "$STORE" = minio ] && [ "$OBJ_DELAY_MS" -gt 0 ]; then
  # Only the packets to the object store are delayed: once per request.
  sudo tc qdisc add dev lo root handle 1: prio bands 4 || exit 2
  sudo tc qdisc add dev lo parent 1:4 handle 40: netem delay "${OBJ_DELAY_MS}ms" || exit 2
  sudo tc filter add dev lo parent 1: protocol ip prio 1 u32 match ip dport 9301 0xffff flowid 1:4 || exit 2
fi

AGGS="max(v1) as m1, max(v2) as m2, max(v3) as m3, max(v4) as m4, max(s1) as m5, max(s2) as m6, max(s3) as m7, max(s4) as m8, count(*) as n"
case $SHAPE in
  join) Q="select h, grp, $AGGS from (select a.h, a.grp, b.v1, b.v2, b.v3, b.v4, b.s1, b.s2, b.s3, b.s4 from a join b on a.id = b.a_id) x group by h, grp" ;;
  union) Q="select h, grp, $AGGS from (select a.h, a.grp, b.v1, b.v2, b.v3, b.v4, b.s1, b.s2, b.s3, b.s4 from a join b on a.id = b.a_id union all select a.h, a.grp, c.v1, c.v2, c.v3, c.v4, c.s1, c.s2, c.s3, c.s4 from a join c on a.id = c.a_id) x group by h, grp" ;;
  uscan) Q="select md5(a_id::varchar) as h, last_value(s1 order by id, s1) as l1, first_value(s2 order by id, s2) as f1, max(v1) as m1, count(*) as n from (select id, a_id, v1, s1, s2 from b union all select id, a_id, v1, s1, s2 from c) u group by md5(a_id::varchar)" ;;
  *) echo "unknown shape $SHAPE"; exit 2 ;;
esac

SESSION="set streaming_parallelism = $PAR; set streaming_use_snapshot_backfill = true;"
case $VARIANT in
  prov) SESSION="$SESSION set enable_locality_backfill = true; set locality_backfill_mode = always; set locality_backfill_skip_provider_below_materialized_agg = false;" ;;
  noprov) SESSION="$SESSION set enable_locality_backfill = true; set locality_backfill_mode = always; set locality_backfill_skip_provider_below_materialized_agg = true;" ;;
  off) SESSION="$SESSION set enable_locality_backfill = false;" ;;
  *) echo "unknown variant $VARIANT"; exit 2 ;;
esac

"${RW[@]}" -c "$SESSION explain create materialized view mv as $Q;" > "$OUT/plan.txt" 2>&1
PROVIDERS=$(grep -c 'StreamLocalityProvider' "$OUT/plan.txt")
curl -s -m 20 http://127.0.0.1:1250/metrics > "$OUT/metrics_before.txt" || true

DML_PID=
if [ "$DML" = 1 ]; then
  (
    i=0
    while :; do
      i=$((i + 1))
      "${RW[@]}" -c "update b set v1 = v1 + 1 where id between $((i * 101 % total)) and $((i * 101 % total + 20)); delete from b where id = $((i * 7919 % total + 1)); insert into b values ($((total + i)), $((i * 13 % N_A + 1)), $i, $i, $i, $i, 'n$i', 'n$i', 'n$i', 'n$i'); update a set grp = grp + 1 where id = $((i * 31 % N_A + 1)); delete from c where id = $((i * 53 % total + 1));" > /dev/null 2>&1
      sleep 0.5
    done
  ) &
  DML_PID=$!
fi

echo "$(ts) create start shape=$SHAPE variant=$VARIANT rep=$REP providers=$PROVIDERS" | tee -a "$OUT/timeline.log"
t0=$(now)
"${RW[@]}" -c "$SESSION create materialized view mv as $Q;" > "$OUT/ddl.log" 2>&1
DDL_RC=$?
DDL_S=$(elapsed "$t0")
echo "$(ts) created rc=$DDL_RC seconds=$DDL_S" | tee -a "$OUT/timeline.log"
curl -s -m 20 http://127.0.0.1:1250/metrics > "$OUT/metrics_after.txt" || true
"${RW[@]}" -c "select id, name from rw_internal_tables where name like '%hashagg%' order by id;" > "$OUT/agg_tables.txt" 2>&1
[ -n "$DML_PID" ] && { kill "$DML_PID" 2> /dev/null; wait "$DML_PID" 2> /dev/null; }
sudo tc qdisc del dev lo root 2> /dev/null || true
"${RW[@]}" -c "flush;" > /dev/null 2>&1
DIFF=$("${RW[@]}" -c "select count(*) from ((select * from mv except ($Q)) union all (($Q) except select * from mv)) d;" 2>&1 | tr -d '[:space:]' | cut -c1-60)
ROWS=$("${RW[@]}" -c "select count(*) from mv;" 2>&1 | tr -d '[:space:]' | cut -c1-30)

kill "$NODE" 2> /dev/null
wait "$NODE" 2> /dev/null
kill "$RSS_PID" 2> /dev/null
[ -n "$OBJ_PID" ] && kill "$OBJ_PID" 2> /dev/null
PEAK_MB=$(( $(cat "$OUT/peak_rss_kb" 2> /dev/null || echo 0) / 1024 ))

grep -a 'epoch_probe' "$OUT/node.log" > "$OUT/probe.log"
# Largest epoch of an aggregation actor (rows), its duration and flush; longest epoch and flush.
AGG=$(grep -a 'agg_barrier' "$OUT/probe.log" | awk '{
  r = 0; e = 0; f = 0
  for (i = 1; i <= NF; i++) {
    if ($i ~ /^rows=/) {split($i, x, "="); r = x[2] + 0}
    if ($i ~ /^epoch_ms=/) {split($i, x, "="); e = x[2] + 0}
    if ($i ~ /^barrier_flush_ms=/) {split($i, x, "="); f = x[2] + 0}
  }
  if (r > mr) {mr = r; me = e; mf = f}
  if (e > xe) xe = e
  if (f > xf) xf = f
  n++
} END {printf "agg_epochs=%d max_epoch_rows=%d its_epoch_ms=%d its_flush_ms=%d max_epoch_ms=%d max_flush_ms=%d", n, mr, me, mf, xe, xf}')
BAR=$(grep -a 'meta_collected' "$OUT/probe.log" | sed -n 's/.*latency_ms=\([0-9]*\).*/\1/p' | sort -n | awk '
  {v[NR] = $1}
  END {if (NR == 0) {print "barriers=0"; exit}
       i90 = int(NR * 0.9); if (i90 < 1) i90 = 1
       i50 = int(NR * 0.5); if (i50 < 1) i50 = 1
       printf "barriers=%d lat_max_ms=%d lat_p90_ms=%d lat_p50_ms=%d", NR, v[NR], v[i90], v[i50]}')
# Counters of the run: after minus before, summed over every label, optionally only for the
# label values listed in a file (one per line), e.g. the table ids of the aggregation.
metric() {
  local name=$1 label=${2:-} ids=${3:-}
  awk -v n="$name" -v l="$label" -v idf="$ids" -v before="$OUT/metrics_before.txt" '
    BEGIN {if (idf != "") while ((getline line < idf) > 0) ids[line] = 1}
    (index($1, n "{") == 1 || $1 == n) {
      if (l != "") {
        if (!match($0, l "=\"[^\"]*\"")) next
        v = substr($0, RSTART + length(l) + 2, RLENGTH - length(l) - 3)
        if (!(v in ids)) next
      }
      s[FILENAME == before ? 1 : 2] += $NF
    }
    END {printf "%d", s[2] - s[1]}' "$OUT/metrics_before.txt" "$OUT/metrics_after.txt"
}
cut -d'|' -f1 "$OUT/agg_tables.txt" | grep -E '^[0-9]+$' > "$OUT/agg_table_ids.txt"
AGG_READS=$(( $(metric state_store_iter_init_duration_count table_id "$OUT/agg_table_ids.txt") + $(metric state_store_get_duration_count table_id "$OUT/agg_table_ids.txt") ))
AGG_MISS=$(metric stream_agg_lookup_miss_count)
AGG_TOTAL=$(metric stream_agg_lookup_total_count)

LINE="RESULT shape=$SHAPE variant=$VARIANT rep=$REP store=$STORE delay_ms=$OBJ_DELAY_MS rc=$DDL_RC ddl_s=$DDL_S load_s=$LOAD_S providers=$PROVIDERS $AGG $BAR peak_rss_mb=$PEAK_MB agg_miss=$AGG_MISS agg_lookups=$AGG_TOTAL agg_state_reads=$AGG_READS mv_rows=$ROWS diff=$DIFF"
echo "$LINE" | tee "$OUT/result.txt"
gzip -f "$OUT/node.log" "$OUT/metrics_before.txt" "$OUT/metrics_after.txt" 2> /dev/null
sudo rm -rf "$DATA"
exit 0
