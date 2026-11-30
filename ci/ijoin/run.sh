#!/usr/bin/env bash
# Usage: local_runs.sh <out> <profile:file:count>...  (run from the worktree)
OUT=$1; shift
mkdir -p "$OUT"
for spec in "$@"; do
  IFS=: read -r profile file count <<<"$spec"
  for i in $(seq 1 "$count"); do
    ./risedev k >/dev/null 2>&1; tmux -L risedev kill-server >/dev/null 2>&1; sleep 3
    rm -rf risingwave-test .risingwave/data/sqlite .risingwave/log/*.log
    t0=$(date +%s)
    ./risedev d "$profile" >"$OUT/dev.log" 2>&1 || { echo "$profile $file #$i: start failed"; tail -5 "$OUT/dev.log"; continue; }
    t1=$(date +%s)
    tag="$(basename "$file" .slt)-$profile-$i"
    timeout 60m ./risedev slt -p 4577 -d dev "$file" >"$OUT/$tag.log" 2>&1; rc=$?
    t2=$(date +%s)
    n182=$(grep -a -c 'interval_join.slt.part:182\|race.slt:1[89][0-9]' "$OUT/$tag.log")
    echo "$tag: rc=$rc retry-lines=$n182 start=$((t1-t0))s test=$((t2-t1))s $(sed 's/\x1b\[[0-9;]*m//g' "$OUT/$tag.log" | grep -a -m1 '^at e2e_test' )" | tee -a "$OUT/summary.txt"
    if [ $rc -ne 0 ]; then
      mkdir -p "$OUT/$tag-logs"; cp .risingwave/log/*.log "$OUT/$tag-logs/" 2>/dev/null
      grep -a -h "trigger_manual_compaction\|group_merge\|merge group" .risingwave/log/meta-node-*.log | cut -c1-200 | tail -15 >"$OUT/$tag-meta.txt"
    fi
  done
done
./risedev k >/dev/null 2>&1
