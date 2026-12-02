#!/usr/bin/env bash
# Run the selective barrier test suite on a local cluster, with the feature off then on.
# Requires the risedev profiles `selbar` (feature off), `selbar-on` (feature on) and
# `selbar-on-cf30` (feature on with `checkpoint_frequency = 30`, config
# `scripts/selective_barriers/selective-on-cf30.toml`), all with persistent storage (sqlite meta
# store and fs object store) so that restarts recover state.
#
# Shared CDC tests run only if PGHOST is set (a Postgres with `wal_level = logical`, see the PG*
# variables in e2e_test/streaming/selective_barrier/cdc/shared_cdc.slt). With the feature on, they
# end with CDC backfills on a compute node that lags (cdc_backfill_lag_test.py).
#
# Usage: scripts/selective_barriers/run_tests.sh [chaos rounds] [seed]
set -euo pipefail
cd "$(dirname "$0")/../.."
ROUNDS=${1:-30}
SEED=${2:-$RANDOM}
export CARGO_INCREMENTAL=0

fresh_cluster() {
  ./risedev k >/dev/null 2>&1 || true
  tmux -L risedev kill-server >/dev/null 2>&1 || true
  rm -rf risingwave-test .risingwave/data/sqlite
  ./risedev d "$1" | grep "All services started successfully" >/dev/null
}

no_panic() {
  if grep -l "panicked at" .risingwave/log/*.log; then
    echo "FAILED: panic found in the logs above"
    exit 1
  fi
}

for profile in selbar selbar-on selbar-on-cf30; do
  echo "=== $profile: SLT"
  fresh_cluster "$profile"
  for f in e2e_test/streaming/selective_barrier/*.slt; do
    ./risedev slt -p 4577 -d dev "./$f" 2>&1 | grep -E "\[OK\]|\[END\]" | grep -v check.slt.part || {
      echo "FAILED: $f"
      exit 1
    }
  done
  no_panic
  for backfill in snapshot arrangement; do
    echo "=== $profile: chaos ($backfill backfill, $ROUNDS rounds, seed $SEED)"
    fresh_cluster "$profile"
    python3 -I -u scripts/selective_barriers/chaos_test.py --profile "$profile" --port 4577 \
      --rounds "$ROUNDS" --crash-rate 0.3 --seed "$SEED" --pause-before-flush 3 --idle 4 \
      --backfill "$backfill" | tail -1
    no_panic
  done
  if [[ -n "${PGHOST:-}" ]]; then
    echo "=== $profile: shared CDC SLT and chaos ($ROUNDS rounds, seed $SEED)"
    fresh_cluster "$profile"
    ./risedev slt -p 4577 -d dev ./e2e_test/streaming/selective_barrier/cdc/shared_cdc.slt 2>&1 \
      | grep -E "\[OK\]" || { echo "FAILED: shared_cdc.slt"; exit 1; }
    python3 -I -u scripts/selective_barriers/cdc_chaos_test.py --profile "$profile" --port 4577 \
      --rounds "$ROUNDS" --seed "$SEED" | tail -1
    no_panic
  fi
  if [[ -n "${PGHOST:-}" && "$profile" == selbar-on ]]; then
    # The test sets the barrier interval and the checkpoint frequency itself.
    echo "=== $profile: CDC backfills on a lagging compute node (seed $SEED)"
    fresh_cluster "$profile"
    python3 -I -u scripts/selective_barriers/cdc_backfill_lag_test.py --port 4577 --seed "$SEED" \
      --duration 120 | tail -1
    no_panic
  fi
done
echo "ALL PASSED"
