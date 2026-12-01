#!/usr/bin/env bash
# Healthy phase of barrier_limit.sh repeated on one runner for several values of
# `in_flight_barrier_nums`, interleaved, each on a fresh node (scratch branch, synthetic data only).
# Usage: barrier_limit_rep.sh <image> <output dir> <limit>...   (`default` = no setting)
# Each cycle is bounded by CYCLE_TIMEOUT_S seconds.
set -uo pipefail
IMAGE=$1
OUT=$2
shift 2
CYCLE_TIMEOUT_S=${CYCLE_TIMEOUT_S:-2400}
i=0
for lim in "$@"; do
  i=$((i + 1))
  l=$lim
  [ "$lim" = default ] && l=
  echo "=== cycle $i limit $lim $(date -u +%H:%M:%S)"
  LIMIT=$l STALL_S=0 timeout "$CYCLE_TIMEOUT_S" bash "$(dirname "$0")/barrier_limit.sh" "$IMAGE" "$OUT/$(printf %02d $i)-$lim" \
    || echo "cycle $i limit $lim: exit $?"
  docker rm -f rw objstore > /dev/null 2>&1 || true
done
