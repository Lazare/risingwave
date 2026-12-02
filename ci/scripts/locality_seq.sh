#!/usr/bin/env bash
# Runs `lru_stall.sh` once per variant of SEQ, one after the other on this runner, and prints one
# line of figures per run (`locality_summary.py`). Scratch branch, synthetic data only.
#
# Usage: locality_seq.sh <image> <output dir>
# SEQ: space separated variants among
#   lp2-off, lp2-on   a locality provider in front of the aggregation, 2 actors per fragment
#                     (the coupled case), without / with the bound of the provider;
#   lp1-off, lp1-on   the same plan with 1 actor per fragment (no sibling actor: not coupled);
#   nolp2             no locality provider, 2 actors per fragment.
# W_ROWS, MAX_MINUTES and RUN_TIMEOUT_MIN apply to every run; the other knobs of `lru_stall.sh`
# are the same for every run.
set -uo pipefail

IMAGE=$1
OUT=$(realpath -m "$2")
mkdir -p "$OUT"
RUN_TIMEOUT_MIN=${RUN_TIMEOUT_MIN:-60}
HERE=$(dirname "$0")
i=0
for v in $SEQ; do
  i=$((i + 1))
  name="$i-$v"
  case $v in
    lp2-*) loc=always; par=2 ;;
    lp1-*) loc=always; par=1 ;;
    nolp2) loc=off; par=2 ;;
    *) echo "unknown variant $v"; exit 2 ;;
  esac
  extra=""
  # The bound of the provider is on by default.
  [[ $v == *-off ]] && extra=$(printf '[streaming.developer]\nlocality_provider_wait_barrier_multiple_times = 0')
  # BLOCK_CACHE_MB: block and meta caches of the storage of the node, in MiB each.
  if [ -n "${BLOCK_CACHE_MB:-}" ]; then
    extra=$(printf '%s\n\n[storage]\nblock_cache_capacity_mb = %s\nmeta_cache_capacity_mb = %s' "$extra" "$BLOCK_CACHE_MB" "$BLOCK_CACHE_MB")
  fi
  echo "== $name $(date -u +%H:%M:%S) locality=$loc parallelism=$par"
  env LOCALITY=$loc JOB_PARALLELISM=$par EXTRA_CONFIG="$extra" \
    timeout --signal=TERM --kill-after=120 "${RUN_TIMEOUT_MIN}m" \
    bash "$HERE/lru_stall.sh" "$IMAGE" "$OUT/$name" > "$OUT/$name.stdout" 2>&1
  echo "exit=$? $(date -u +%H:%M:%S)"
  sudo chmod -R a+rwX "$OUT/$name" 2> /dev/null
  rm -rf "$OUT/$name/heap" "$OUT/$name/dumps"
  grep -a 'epoch_probe' "$OUT/$name/node.log" > "$OUT/$name/probe.log" 2> /dev/null
  grep -a -c 'waits for a barrier' "$OUT/$name/node.log" > "$OUT/$name/lp_wait_log_lines.txt" 2> /dev/null
  tail -c 20000000 "$OUT/$name/node.log" > "$OUT/$name/node-tail.log" 2> /dev/null
  rm -f "$OUT/$name/node.log"
  python3 "$HERE/locality_summary.py" "$name" "$OUT/$name" | tee -a "$OUT/figures.txt"
  echo "disk: $(df -h / | tail -1) data: $(sudo du -sh /mnt/lru-stall-data /mnt/lru-stall-azurite 2> /dev/null | tr '\n' ' ')"
done
