#!/usr/bin/env python3
"""Splits an SLT suite into shards that run in parallel, each on its own cluster.

The files are the ones that `sqllogictest '<root>/**/*.slt'` runs, in the same order (its glob
walks each directory in name order). Each shard is a contiguous run of that list, so that every
file still runs right after the same file as in a whole run, except the first file of a shard.
The cut points minimize the longest shard, with the durations of `slt-timings.txt` (seconds per
file, measured on a hosted runner); a file missing from it counts as the median duration.

Usage:
  slt_shards.py list <root> <shards> <shard>   files of shard <shard> (1-based), one per line
  slt_shards.py plan <root> <shards>           every shard with its file count and duration
  slt_shards.py check <log> <root> <shards> <shard>
                                               fails if a file of the shard did not reach its
                                               end in the log ([OK] or a failure)
  slt_shards.py timings <log>...               durations found in sqllogictest logs, in the
                                               format of slt-timings.txt
"""
import os
import re
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
TIMINGS = os.path.join(HERE, "slt-timings.txt")


def suite_files(root):
    found = []
    for dirpath, dirnames, filenames in os.walk(root):
        for name in filenames:
            if name.endswith(".slt"):
                found.append(os.path.normpath(os.path.join(dirpath, name)))
    # Order of the glob crate: component by component, each directory in name order.
    found.sort(key=lambda p: p.split(os.sep))
    return found


def load_timings():
    timings = {}
    if os.path.exists(TIMINGS):
        for line in open(TIMINGS):
            line = line.split("#", 1)[0].split()
            if len(line) == 2:
                timings[line[1]] = float(line[0])
    return timings


def weights(files):
    timings = load_timings()
    known = [timings[f] for f in files if f in timings]
    default = statistics.median(known) if known else 60.0
    return [timings.get(f, default) for f in files]


def partition(w, k):
    """Cut points of the contiguous split of `w` into `k` parts with the smallest maximum sum."""
    n = len(w)
    k = max(1, min(k, n)) if n else 1
    prefix = [0.0]
    for x in w:
        prefix.append(prefix[-1] + x)
    inf = float("inf")
    # best[j][i]: smallest maximum over j parts of w[:i]; cut[j][i]: start of the last part.
    best = [[inf] * (n + 1) for _ in range(k + 1)]
    cut = [[0] * (n + 1) for _ in range(k + 1)]
    best[0][0] = 0.0
    for j in range(1, k + 1):
        for i in range(j, n + 1):
            for s in range(j - 1, i):
                v = max(best[j - 1][s], prefix[i] - prefix[s])
                if v < best[j][i]:
                    best[j][i], cut[j][i] = v, s
    bounds, i = [], n
    for j in range(k, 0, -1):
        bounds.append((cut[j][i], i))
        i = cut[j][i]
    return list(reversed(bounds))


def shards(root, count):
    files = suite_files(root)
    w = weights(files)
    parts = [(files[a:b], sum(w[a:b])) for a, b in partition(w, count)]
    # Fewer files than shards: the extra shards are empty.
    while len(parts) < count:
        parts.append(([], 0.0))
    return parts


ANSI = re.compile(r"\x1b\[[0-9;]*m")
START = re.compile(r"^(e2e_test/\S+\.slt)\s+\.\.")
OK = re.compile(r"\[OK\] in (\d+) ms")
END = re.compile(r"^\[END\] (e2e_test/\S+)\s.*?in (\d+) ms")
FAILED = re.compile(r"^failed to run `([^`]+)`")


def log_timings(path):
    """Duration of each top-level file of a sqllogictest log, in seconds."""
    found, cur = {}, None
    for line in open(path, errors="replace"):
        line = ANSI.sub("", line.rstrip("\n"))
        m = START.match(line)
        if m:
            cur = m.group(1)
        m = END.match(line)
        if m:
            found[m.group(1)] = int(m.group(2)) / 1000
            continue
        m = OK.search(line)
        if m and cur and (line.startswith(cur) or line.startswith("[OK]")):
            found[cur] = int(m.group(1)) / 1000
    return found


def main(argv):
    if len(argv) >= 4 and argv[0] == "list":
        files, _ = shards(argv[1], int(argv[2]))[int(argv[3]) - 1]
        print("\n".join(files))
    elif len(argv) == 3 and argv[0] == "plan":
        for i, (files, total) in enumerate(shards(argv[1], int(argv[2])), 1):
            first = files[0] if files else "-"
            print(f"shard {i}: {len(files):4d} files {total / 60:6.1f} min  from {first}")
    elif len(argv) == 5 and argv[0] == "check":
        files, _ = shards(argv[2], int(argv[3]))[int(argv[4]) - 1]
        passed = log_timings(argv[1])
        failed = set()
        for line in open(argv[1], errors="replace"):
            m = FAILED.match(ANSI.sub("", line))
            if m:
                failed.add(m.group(1))
        missing = [f for f in files if f not in passed and f not in failed]
        print(f"{len(files)} files: {len(files) - len(missing)} reached their end"
              f" ({len(failed & set(files))} failed)")
        for f in missing:
            print(f"FAILED: no result for {f}")
        return 1 if missing else 0
    elif len(argv) >= 2 and argv[0] == "timings":
        merged = {}
        for path in argv[1:]:
            merged.update(log_timings(path))
        for f in sorted(merged, key=lambda p: p.split(os.sep)):
            print(f"{merged[f]:.0f} {f}")
    else:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
