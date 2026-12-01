#!/usr/bin/env bash
# Meta node that stops answering heartbeats after ALTER SYSTEM (scratch branch, synthetic data).
#
# Starts a node from a container image, runs a few statements, waits, and tells whether the node
# still answers: heartbeat timeouts in its log, a statement that does not return, a probe
# statement afterwards. Repeated REPS times, each time on a new node with new data.
#
# Usage: hb_hang.sh <image> <output dir>
# Knobs (environment): LAUNCH (standalone|single_node), BACKEND (sqlite|postgres|mem, standalone
# only; postgres expects one on 127.0.0.1:5432, user and password `postgres`), STORE (fs|azurite),
# SQL (name of the statements, see `write_sql`), REPS, SELECTIVE (on|off|none: `none` leaves the
# option out of the configuration file), BIN_OVERRIDE (a binary to run instead of the one of the
# image), WAIT_S (seconds between the statements and the probe), SQL_TIMEOUT_S.
set -uo pipefail

IMAGE=$1
OUT=$(realpath -m "$2")
LAUNCH=${LAUNCH:-standalone}
BACKEND=${BACKEND:-sqlite}
STORE=${STORE:-fs}
SQL=${SQL:-base}
REPS=${REPS:-5}
SELECTIVE=${SELECTIVE:-on}
BIN_OVERRIDE=${BIN_OVERRIDE:-}
WAIT_S=${WAIT_S:-15}
SQL_TIMEOUT_S=${SQL_TIMEOUT_S:-60}

mkdir -p "$OUT/cfg"
chmod -R 777 "$OUT"
{
  if [ "$SELECTIVE" != none ]; then
    echo "[meta.developer]"
    echo "enable_selective_barrier = $([ "$SELECTIVE" = on ] && echo true || echo false)"
  fi
} > "$OUT/cfg/rw.toml"

# The statements of one repetition. Defaults of the parameters: barrier_interval_ms 1000,
# checkpoint_frequency 1, max_concurrent_creating_streaming_jobs 1.
write_sql() {
  case "$SQL" in
    base)
      echo "alter system set barrier_interval_ms = 2000;"
      echo "alter system set checkpoint_frequency = 15;"
      echo "alter system set max_concurrent_creating_streaming_jobs = 12;"
      ;;
    defaults)
      echo "alter system set barrier_interval_ms = 1000;"
      echo "alter system set checkpoint_frequency = 1;"
      echo "alter system set max_concurrent_creating_streaming_jobs = 1;"
      ;;
    interval) echo "alter system set barrier_interval_ms = 2000;" ;;
    ckpt) echo "alter system set checkpoint_frequency = 15;" ;;
    other) echo "alter system set max_concurrent_creating_streaming_jobs = 12;" ;;
    interval_other)
      echo "alter system set barrier_interval_ms = 2000;"
      echo "alter system set max_concurrent_creating_streaming_jobs = 12;"
      ;;
    # A change of the barrier interval, then two changes of an unrelated parameter, 40 times.
    stress)
      for i in $(seq 1 40); do
        echo "alter system set barrier_interval_ms = $((1000 + i % 2));"
        echo "alter system set max_concurrent_creating_streaming_jobs = $((20 + i));"
        echo "alter system set max_concurrent_creating_streaming_jobs = $((70 + i));"
      done
      ;;
    # Changes of an unrelated parameter only, 600 times: the barriers keep their rhythm.
    other_stress)
      for i in $(seq 1 600); do
        echo "alter system set max_concurrent_creating_streaming_jobs = $((20 + i % 50));"
      done
      ;;
    # No ALTER SYSTEM: tables and materialized views created and dropped.
    ddl)
      for i in $(seq 1 12); do
        echo "create table t$i (k int primary key, v int);"
        echo "insert into t$i select g, g from generate_series(1, 100) g;"
        echo "create materialized view m$i as select v % 10 as b, count(*) as c from t$i group by v % 10;"
        echo "flush;"
        echo "drop materialized view m$i;"
        echo "drop table t$i;"
      done
      ;;
    *) echo "unknown SQL=$SQL" >&2; exit 2 ;;
  esac
}
write_sql > "$OUT/statements.sql" || exit 2

BIN_MOUNT=()
[ -n "$BIN_OVERRIDE" ] && BIN_MOUNT=(-v "$(realpath "$BIN_OVERRIDE"):/risingwave/bin/risingwave:ro")

OBJ_ENV=()
if [ "$STORE" = azurite ]; then
  # An emulator of Azure Blob Storage, with an account key generated for this run.
  AZ_ACCOUNT=hbhang
  AZ_KEY=$(head -c 32 /dev/urandom | base64)
  AZ_ENDPOINT="http://127.0.0.1:10000/$AZ_ACCOUNT"
  docker rm -f objstore > /dev/null 2>&1 || true
  docker run -d --name objstore --network host -e "AZURITE_ACCOUNTS=$AZ_ACCOUNT:$AZ_KEY" \
    mcr.microsoft.com/azure-storage/azurite \
    azurite-blob --blobHost 127.0.0.1 --blobPort 10000 --skipApiVersionCheck --loose \
    > /dev/null || exit 2
  up=0
  for _ in $(seq 1 60); do
    curl -s -o /dev/null -m 2 http://127.0.0.1:10000/ && { up=1; break; }
    sleep 1
  done
  [ $up = 1 ] || { echo "the object store did not start"; docker logs objstore 2>&1 | tail -20; exit 2; }
  python3 "$(dirname "$0")/hb_hang_azure_container.py" "$AZ_ENDPOINT" "$AZ_ACCOUNT" "$AZ_KEY" hummock001 \
    || az storage container create -n hummock001 --only-show-errors \
      --connection-string "DefaultEndpointsProtocol=http;AccountName=$AZ_ACCOUNT;AccountKey=$AZ_KEY;BlobEndpoint=$AZ_ENDPOINT;" \
    || { echo "cannot create the container"; docker logs objstore 2>&1 | tail -20; exit 2; }
  OBJ_ENV=(-e "AZBLOB_ENDPOINT=$AZ_ENDPOINT" -e "AZBLOB_ACCOUNT_NAME=$AZ_ACCOUNT" -e "AZBLOB_ACCOUNT_KEY=$AZ_KEY")
fi

RW=(psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -t -A)
CFG=/out/cfg/rw.toml
printf '%-4s %-8s %-7s %-9s %-12s %-10s %s\n' rep sql_rc sql_s probe_rc hb_timeouts hbdiag verdict > "$OUT/results.txt"
hangs=0
started=0
for rep in $(seq 1 "$REPS"); do
  R="$OUT/rep-$rep"
  mkdir -p "$R"
  docker rm -f rw > /dev/null 2>&1 || true
  DATA=/mnt/hb-hang-data
  sudo rm -rf "$DATA"
  sudo mkdir -p "$DATA/state_store" "$DATA/meta_store"
  sudo chmod -R 777 "$DATA"
  STORE_URL="hummock+fs:///data/state_store"
  [ "$STORE" = azurite ] && STORE_URL="hummock+azblob://hummock001"
  STORE_ENV=()
  if [ "$LAUNCH" = standalone ]; then
    case "$BACKEND" in
      sqlite) META_BACKEND="--backend sqlite --sql-endpoint /data/meta_store/standalone.db" ;;
      mem) META_BACKEND="--backend mem" ;;
      postgres)
        PGPASSWORD=postgres psql -h 127.0.0.1 -p 5432 -U postgres -X -q -c "create database rwmeta_$rep" || exit 2
        META_BACKEND="--backend postgres --sql-endpoint 127.0.0.1:5432 --sql-username postgres --sql-password postgres --sql-database rwmeta_$rep"
        ;;
      *) echo "unknown BACKEND=$BACKEND"; exit 2 ;;
    esac
    NODE_CMD=(standalone
      "--meta-opts=--listen-addr 127.0.0.1:5690 --advertise-addr 127.0.0.1:5690 --dashboard-host 0.0.0.0:5691 --prometheus-host 0.0.0.0:1250 $META_BACKEND --state-store $STORE_URL --data-directory hummock_$rep --config-path $CFG"
      "--compute-opts=--config-path $CFG --listen-addr 127.0.0.1:5688 --advertise-addr 127.0.0.1:5688 --prometheus-listener-addr 0.0.0.0:1250 --parallelism 4 --total-memory-bytes 2831155200 --role both --meta-address http://127.0.0.1:5690"
      "--frontend-opts=--config-path $CFG --listen-addr 0.0.0.0:4566 --advertise-addr 127.0.0.1:4566 --prometheus-listener-addr 0.0.0.0:1250 --health-check-listener-addr 0.0.0.0:6786 --meta-addr http://127.0.0.1:5690 --frontend-total-memory-bytes=1258291200"
      "--compactor-opts=--config-path $CFG --listen-addr 127.0.0.1:6660 --advertise-addr 127.0.0.1:6660 --prometheus-listener-addr 0.0.0.0:1250 --meta-address http://127.0.0.1:5690 --compactor-total-memory-bytes=1258291200")
  else
    NODE_CMD=(single_node --config-path "$CFG" --store-directory /data --prometheus-listener-addr 0.0.0.0:1250)
    [ "$STORE" != fs ] && STORE_ENV=(-e "RW_STATE_STORE=$STORE_URL" -e "RW_DATA_DIRECTORY=hummock_$rep")
  fi
  docker run -d --name rw --network host -v "$OUT:/out" -v "$DATA:/data" \
    "${BIN_MOUNT[@]}" "${STORE_ENV[@]}" "${OBJ_ENV[@]}" "$IMAGE" "${NODE_CMD[@]}" > /dev/null || exit 2

  # The frontend accepts connections before the compute node is registered: wait until a table
  # can be written and read.
  ok=0
  for _ in $(seq 1 90); do
    if timeout 30 "${RW[@]}" -c "create table if not exists warmup (v int); insert into warmup values (1); flush; select count(*) from warmup;" > /dev/null 2>&1; then ok=1; break; fi
    sleep 2
  done
  if [ "$ok" != 1 ]; then
    echo "rep $rep: the node cannot run a statement"
    docker logs rw 2>&1 | grep -v DEBUG | tail -20 | cut -c1-400
    docker logs rw > "$R/node.log" 2>&1
    printf '%-4s %-8s %-7s %-9s %-12s %-10s %s\n' "$rep" NA NA NA NA NA NOSTART >> "$OUT/results.txt"
    continue
  fi
  started=$((started + 1))
  [ "$rep" = 1 ] && "${RW[@]}" -c "select version();" | tee "$OUT/version.txt"

  t0=$(date +%s.%N)
  timeout "$SQL_TIMEOUT_S" "${RW[@]}" -f "$OUT/statements.sql" > "$R/sql.out" 2>&1
  sql_rc=$?
  sql_s=$(echo "$(date +%s.%N) $t0" | awk '{printf "%.1f", $1 - $2}')
  sleep "$WAIT_S"
  timeout 30 "${RW[@]}" -c "create table probe_t (v int); insert into probe_t values (1); flush; select count(*) from probe_t;" > "$R/probe.out" 2>&1
  probe_rc=$?
  docker logs rw > "$R/node.log" 2>&1
  hb=$(grep -a -c 'Failed to send_heartbeat' "$R/node.log")
  grep -a 'HBDIAG' "$R/node.log" > "$R/hbdiag.log"
  diag=$(grep -a -c 'HBDIAG still waiting' "$R/node.log")
  verdict=ok
  if [ "$sql_rc" != 0 ] || [ "$probe_rc" != 0 ] || [ "$hb" != 0 ]; then
    verdict=HANG
    hangs=$((hangs + 1))
  fi
  printf '%-4s %-8s %-7s %-9s %-12s %-10s %s\n' "$rep" "$sql_rc" "$sql_s" "$probe_rc" "$hb" "$diag" "$verdict" >> "$OUT/results.txt"
  tail -1 "$OUT/results.txt"
  # The log of a repetition without a hang is not kept whole.
  if [ "$verdict" = ok ] && [ "$rep" != 1 ]; then
    grep -a -v ' DEBUG ' "$R/node.log" | tail -c 2000000 > "$R/node-nodebug.log"
    rm -f "$R/node.log"
  fi
  docker rm -f rw > /dev/null 2>&1 || true
done
docker rm -f objstore > /dev/null 2>&1 || true
echo "hangs=$hangs started=$started reps=$REPS launch=$LAUNCH backend=$BACKEND store=$STORE sql=$SQL" | tee "$OUT/summary.txt"
cat "$OUT/results.txt"
