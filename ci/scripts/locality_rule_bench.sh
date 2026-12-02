#!/usr/bin/env bash
# Backfill of one materialized view with locality backfill (scratch branch, synthetic data only).
#
# Starts a fresh single node from <binary>, loads synthetic tables, creates one materialized view
# (shape <shape>) with the session variables of <variant> while small changes of its tables run
# in the background, and prints one `RESULT` line: duration of the creation, largest epoch of the
# aggregation (rows of one actor, from the `epoch_probe` lines of the node log), slowest barrier
# of the job at meta, peak resident memory of the node, cache misses of the aggregations and
# joins, number of locality providers in the plan, and the rows by which the view differs from
# its batch query at the end.
#
# Usage: locality_rule_bench.sh <binary> <output dir> <shape> <variant> <repetition>
# Shapes: join (aggregation on the key of a 1-N join), union (aggregation on the key over a union
# of two such joins), w (aggregation grouped by the key of a wide table and the join key, over
# its join with a small table, the join key determined by the group key), sup (aggregation on
# the join key and another column: superset of the join key), expr_a (k * 2), expr_b
# (md5(k::varchar)), expr_c (k % MOD_M), expr_d (k + v, v not local).
# Variants: old (locality providers above the joins), new (`locality_backfill_through_joins`),
# off (no locality backfill), none (`locality_backfill_through_expressions = none`),
# injective (`locality_backfill_through_expressions = injective`).
set -uo pipefail

BIN=$(realpath "$1")
SHAPE=$3
VARIANT=$4
REP=$5
OUT=$(realpath -m "$2/$SHAPE-$VARIANT-$REP")
N_A=${N_A:-200000}
FANOUT=${FANOUT:-8}
MOD_M=${MOD_M:-1000}
W_ROWS=${W_ROWS:-300000}
PAR=${PAR:-2}
BARRIER_MS=${BARRIER_MS:-1000}
CKPT_FREQ=${CKPT_FREQ:-10}
# Memory of the node (0: detected). A small value fails the compactor share check of single_node.
TOTAL_MEM_MB=${TOTAL_MEM_MB:-0}
DML=${DML:-1}
SNAPSHOT_BACKFILL=${SNAPSHOT_BACKFILL:-true}
DATA=${DATA:-/mnt/locality-rule-data}

mkdir -p "$OUT"
cat > "$OUT/rw.toml" <<EOF
[server]
metrics_level = "Debug"

[system]
barrier_interval_ms = $BARRIER_MS
checkpoint_frequency = $CKPT_FREQ
EOF

sudo rm -rf "$DATA"
sudo mkdir -p "$DATA"
sudo chown "$(id -u):$(id -g)" "$DATA"

RW=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -t -A)
ts() { date -u +%H:%M:%S; }
now() { date +%s.%N; }
elapsed() { awk -v a="$1" -v b="$(now)" 'BEGIN {printf "%.1f", b - a}'; }

# COMPUTE_MEM_MB > 0: the four components started with `standalone`, the compute node with this
# memory (single_node shares a given total among its components and fails below a few GB).
COMPUTE_MEM_MB=${COMPUTE_MEM_MB:-0}
if [ "$COMPUTE_MEM_MB" -gt 0 ]; then
  CFG="$OUT/rw.toml"
  mkdir -p "$DATA/state_store"
  NODE_CMD=(standalone
    "--meta-opts=--listen-addr 127.0.0.1:5690 --advertise-addr 127.0.0.1:5690 --dashboard-host 127.0.0.1:5691 --prometheus-host 127.0.0.1:1250 --backend sqlite --sql-endpoint $DATA/meta.db --state-store hummock+fs://$DATA/state_store --data-directory hummock_001 --config-path $CFG"
    "--compute-opts=--config-path $CFG --listen-addr 127.0.0.1:5688 --advertise-addr 127.0.0.1:5688 --prometheus-listener-addr 127.0.0.1:1250 --parallelism 4 --total-memory-bytes $((COMPUTE_MEM_MB * 1048576)) --role both --meta-address http://127.0.0.1:5690"
    "--frontend-opts=--config-path $CFG --listen-addr 0.0.0.0:4566 --advertise-addr 127.0.0.1:4566 --prometheus-listener-addr 127.0.0.1:1250 --health-check-listener-addr 127.0.0.1:6786 --meta-addr http://127.0.0.1:5690 --frontend-total-memory-bytes=$((1200 * 1048576))"
    "--compactor-opts=--config-path $CFG --listen-addr 127.0.0.1:6660 --advertise-addr 127.0.0.1:6660 --prometheus-listener-addr 127.0.0.1:1250 --meta-address http://127.0.0.1:5690 --compactor-total-memory-bytes=$((1200 * 1048576))")
else
  NODE_CMD=(single_node --config-path "$OUT/rw.toml" --store-directory "$DATA" --prometheus-listener-addr 127.0.0.1:1250)
  [ "$TOTAL_MEM_MB" -gt 0 ] && NODE_CMD+=(--total-memory-bytes $((TOTAL_MEM_MB * 1048576)))
fi
RUST_LOG="info,epoch_probe=info" "$BIN" "${NODE_CMD[@]}" > "$OUT/node.log" 2>&1 &
NODE=$!
for _ in $(seq 1 120); do
  "${RW[@]}" -c "select 1" > /dev/null 2>&1 && break
  sleep 2
done
"${RW[@]}" -c "select 1" > /dev/null || { echo "node did not start"; tail -40 "$OUT/node.log"; exit 2; }

# Peak resident memory of the node.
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
# `a`: one row per key, `b` and `c`: FANOUT rows per key, spread over their primary key order.
"${RW[@]}" -c "set streaming_parallelism = $PAR;
create table a (k int primary key, grp int, p1 varchar);
create table b (id int primary key, k int, v int, s varchar);
create table c (id int primary key, k int, v int, s varchar);
create table w (id int primary key, grp int, amp int, p1 varchar, p2 varchar, p3 varchar);
create table d2 (grp int, k int, primary key (grp, k));" || exit 2
t0=$(now)
case $SHAPE in
  w)
    "${RW[@]}" -c "insert into d2 select g, k from generate_series(0, 999) g, generate_series(1, 2) k;" || exit 2
    for lo in $(seq 1 100000 "$W_ROWS"); do
      hi=$((lo + 99999)); [ $hi -gt "$W_ROWS" ] && hi=$W_ROWS
      "${RW[@]}" -c "insert into w select g, g % 1000, 1, repeat(md5(g::varchar), 8), repeat(md5((g + 1)::varchar), 8), repeat(md5((g + 2)::varchar), 8) from generate_series($lo, $hi) g;" || exit 2
    done
    ;;
  *)
    "${RW[@]}" -c "insert into a select g, g % 1000, md5(g::varchar) from generate_series(1, $N_A) g;" || exit 2
    total=$((N_A * FANOUT))
    for lo in $(seq 1 400000 "$total"); do
      hi=$((lo + 399999)); [ $hi -gt "$total" ] && hi=$total
      "${RW[@]}" -c "insert into b select g, g % $N_A + 1, g % 1000, repeat(md5(g::varchar), 2) from generate_series($lo, $hi) g;" || exit 2
      if [ "$SHAPE" = union ]; then
        "${RW[@]}" -c "insert into c select g, (g * 7) % $N_A + 1, g % 997, repeat(md5((g + 5)::varchar), 2) from generate_series($lo, $hi) g;" || exit 2
      fi
    done
    ;;
esac
"${RW[@]}" -c "flush;" || exit 2
LOAD_S=$(elapsed "$t0")

AGGS="count(*) as n, sum(b.v) as sv, max(b.s) as ms, min(b.s) as mins, max(a.p1) as mp"
case $SHAPE in
  join) Q="select a.k, $AGGS from a join b on a.k = b.k group by a.k" ;;
  union) Q="select k, count(*) as n, sum(v) as sv, max(s) as ms, min(s) as mins from (select a.k, b.v, b.s from a join b on a.k = b.k union all select a.k, c.v, c.s from a join c on a.k = c.k) u group by k" ;;
  w) Q="select id, grp, max(p1) as a1, max(p2) as a2, max(p3) as a3, max(amp) as a4, min(p1) as i1, min(p2) as i2, min(p3) as i3, min(amp) as i4, count(*) as c from (select w.id, w.grp, w.amp, w.p1, w.p2, w.p3 from w join d2 on w.grp = d2.grp) x group by id, grp" ;;
  sup) Q="select a.k, b.v % 4 as m, $AGGS from a join b on a.k = b.k group by a.k, b.v % 4" ;;
  expr_a) Q="select a.k * 2 as g, $AGGS from a join b on a.k = b.k group by a.k * 2" ;;
  expr_b) Q="select md5(a.k::varchar) as g, $AGGS from a join b on a.k = b.k group by md5(a.k::varchar)" ;;
  expr_c) Q="select a.k % $MOD_M as g, $AGGS from a join b on a.k = b.k group by a.k % $MOD_M" ;;
  expr_d) Q="select a.k + b.v as g, $AGGS from a join b on a.k = b.k group by a.k + b.v" ;;
  *) echo "unknown shape $SHAPE"; exit 2 ;;
esac

SESSION="set streaming_parallelism = $PAR; set streaming_use_snapshot_backfill = $SNAPSHOT_BACKFILL;"
case $VARIANT in
  old) SESSION="$SESSION set enable_locality_backfill = true; set locality_backfill_mode = always; set locality_backfill_through_joins = false;" ;;
  new) SESSION="$SESSION set enable_locality_backfill = true; set locality_backfill_mode = always; set locality_backfill_through_joins = true; set locality_backfill_through_expressions = single_column;" ;;
  off) SESSION="$SESSION set enable_locality_backfill = false;" ;;
  none) SESSION="$SESSION set enable_locality_backfill = true; set locality_backfill_mode = always; set locality_backfill_through_joins = true; set locality_backfill_through_expressions = none;" ;;
  injective) SESSION="$SESSION set enable_locality_backfill = true; set locality_backfill_mode = always; set locality_backfill_through_joins = true; set locality_backfill_through_expressions = injective;" ;;
  *) echo "unknown variant $VARIANT"; exit 2 ;;
esac

"${RW[@]}" -c "$SESSION explain create materialized view mv as $Q;" > "$OUT/plan.txt" 2>&1
PROVIDERS=$(grep -c 'StreamLocalityProvider' "$OUT/plan.txt")
curl -s -m 20 http://127.0.0.1:1250/metrics > "$OUT/metrics_before.txt" || true

# Small changes of the tables while the view backfills: updates, deletes and inserts.
DML_PID=
if [ "$DML" = 1 ]; then
  (
    i=0
    while :; do
      i=$((i + 1))
      if [ "$SHAPE" = w ]; then
        "${RW[@]}" -c "update w set amp = amp + 1 where id between $((i * 37 % W_ROWS)) and $((i * 37 % W_ROWS + 20)); delete from w where id = $((i * 7919 % W_ROWS + 1)); insert into w values ($((W_ROWS + i)), $((i % 1000)), 3, 'n$i', 'm$i', 'o$i');" > /dev/null 2>&1
      else
        "${RW[@]}" -c "update b set v = v + 1 where id between $((i * 101 % (N_A * FANOUT))) and $((i * 101 % (N_A * FANOUT) + 20)); delete from b where id = $((i * 7919 % (N_A * FANOUT) + 1)); insert into b values ($((N_A * FANOUT + i)), $((i * 13 % N_A + 1)), $i, 'n$i'); update a set p1 = 'u$i' where k = $((i * 31 % N_A + 1)); delete from a where k = $((i * 53 % N_A + 1)); insert into c values ($((N_A * FANOUT + i)), $((i * 17 % N_A + 1)), $i, 'c$i');" > /dev/null 2>&1
      fi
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
[ -n "$DML_PID" ] && { kill "$DML_PID" 2> /dev/null; wait "$DML_PID" 2> /dev/null; }
"${RW[@]}" -c "flush;" > /dev/null 2>&1
DIFF=$("${RW[@]}" -c "select count(*) from ((select * from mv except ($Q)) union all (($Q) except select * from mv)) d;" 2>&1 | tr -d '[:space:]' | cut -c1-60)
ROWS=$("${RW[@]}" -c "select count(*) from mv;" 2>&1 | tr -d '[:space:]' | cut -c1-30)

kill "$NODE" 2> /dev/null
wait "$NODE" 2> /dev/null
kill "$RSS_PID" 2> /dev/null
PEAK_MB=$(( $(cat "$OUT/peak_rss_kb" 2> /dev/null || echo 0) / 1024 ))

grep -a 'epoch_probe' "$OUT/node.log" > "$OUT/probe.log"
AGG=$(grep -a 'agg_barrier' "$OUT/probe.log" | awk '{
  r = 0; e = 0
  for (i = 1; i <= NF; i++) {
    if ($i ~ /^rows=/) {split($i, x, "="); r = x[2] + 0}
    if ($i ~ /^epoch_ms=/) {split($i, x, "="); e = x[2] + 0}
  }
  if (r > mr) {mr = r; me = e}
  if (e > xe) xe = e
} END {printf "max_epoch_rows=%d at_epoch_ms=%d max_epoch_ms=%d", mr, me, xe}')
BAR=$(grep -a 'meta_collected' "$OUT/probe.log" | awk '{
  for (i = 1; i <= NF; i++) if ($i ~ /^latency_ms=/) {split($i, x, "="); if (x[2] + 0 > m) m = x[2] + 0}
} END {printf "max_barrier_ms=%d", m}')
# Counters of the run: after minus before, summed over every label.
metric() {
  local name=$1 filter=${2:-}
  awk -v n="$name" -v f="$filter" '
    FNR == 1 {file++}
    (index($1, n "{") == 1 || $1 == n) && (f == "" || index($0, f) > 0) {v[file] += $NF}
    END {printf "%d", v[2] - v[1]}' "$OUT/metrics_before.txt" "$OUT/metrics_after.txt"
}
AGG_MISS=$(metric stream_agg_lookup_miss_count)
AGG_TOTAL=$(metric stream_agg_lookup_total_count)
JOIN_MISS=$(metric stream_join_lookup_miss_count)
JOIN_TOTAL=$(metric stream_join_lookup_total_count)
BLOCK_MISS=$(metric state_store_sst_store_block_request_counts 'type="data_miss"')

LINE="RESULT shape=$SHAPE variant=$VARIANT rep=$REP rc=$DDL_RC ddl_s=$DDL_S load_s=$LOAD_S providers=$PROVIDERS $AGG $BAR peak_rss_mb=$PEAK_MB agg_miss=$AGG_MISS agg_lookups=$AGG_TOTAL join_miss=$JOIN_MISS join_lookups=$JOIN_TOTAL block_data_miss=$BLOCK_MISS mv_rows=$ROWS diff=$DIFF"
echo "$LINE" | tee "$OUT/result.txt"
# Keep the outputs small.
gzip -f "$OUT/node.log" "$OUT/metrics_before.txt" "$OUT/metrics_after.txt" 2> /dev/null
sudo rm -rf "$DATA"
exit 0
