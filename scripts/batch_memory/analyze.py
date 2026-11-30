#!/usr/bin/env python3
"""Summarizes a run of run.sh: per experiment, the idle and peak memory of the process, what the
batch governance accounted at the same time, the query outcomes, and the heap profile of the
dump taken at the highest allocation (relative to the dump taken before the experiment).

Usage: analyze.py <output dir> <risingwave binary> <jeprof>

With CHECK_EXPERIMENT set, exits with 1 when the peak RSS of that experiment above the idle node
exceeds the batch memory limit of the node by more than CHECK_TOLERANCE (a fraction, 0.5 by
default).
"""
import csv
import glob
import os
import re
import subprocess
import sys
from datetime import datetime

MB = 1 << 20


def load_samples(out):
    rows = []
    with open(os.path.join(out, "samples.csv")) as f:
        for r in csv.DictReader(f):
            rows.append({k: float(v) for k, v in r.items()})
    return rows


def load_phases(out):
    phases = {}
    with open(os.path.join(out, "phases.log")) as f:
        for line in f:
            exp, what, ts = line.split()
            phases.setdefault(exp, {})[what] = float(ts)
    return phases


JOURNAL_RE = re.compile(r"^(\S+).*batch memory journal.*taken_mb=(\d+).*node_counted_mb=(-?\d+)")
KIND_RE = re.compile(
    r"reservation_mb=(\d+) counted_mb=(-?\d+) spillable_mb=(-?\d+) non_spillable_mb=(-?\d+) "
    r"exchange_mb=(-?\d+) scan_mb=(-?\d+)"
)


def load_journal(out):
    entries = []
    path = os.path.join(out, "journal.log")
    if not os.path.exists(path):
        return entries
    with open(path) as f:
        for line in f:
            m = JOURNAL_RE.search(line)
            if not m:
                continue
            ts = datetime.fromisoformat(m.group(1).rstrip("Z")[:26]).timestamp()
            kinds = [0] * 6
            queries = 0
            for k in KIND_RE.finditer(line):
                queries += 1
                for i in range(6):
                    kinds[i] += int(k.group(i + 1))
            entries.append(
                {
                    "ts": ts,
                    "taken": int(m.group(2)),
                    "counted": int(m.group(3)),
                    "queries": queries,
                    "reservation": kinds[0],
                    "spillable": kinds[2],
                    "non_spillable": kinds[3],
                    "exchange": kinds[4],
                    "scan": kinds[5],
                }
            )
    return entries


def window(rows, start, end, key="ts"):
    return [r for r in rows if start <= r[key] <= end]


def main():
    out, binary, jeprof = sys.argv[1], sys.argv[2], sys.argv[3]
    samples = load_samples(out)
    phases = load_phases(out)
    journal = load_journal(out)
    # The journal and the samples use different clocks only by the offset of the timezone: the
    # node logs in UTC and `datetime.fromisoformat` without timezone assumes local time.
    utc_offset = datetime.now().astimezone().utcoffset().total_seconds()
    for e in journal:
        e["ts"] += utc_offset

    print("# Batch memory reproduction\n")
    with open(os.path.join(out, "limits.txt")) as f:
        limits = f.read().strip()
        print("Limits: `" + limits[-300:] + "`\n")
    m = re.search(r"batch_mem_limit=(\d+)", limits)
    batch_mem_limit = int(m.group(1)) if m else None
    check = os.environ.get("CHECK_EXPERIMENT")
    tolerance = float(os.environ.get("CHECK_TOLERANCE", "0.5"))
    failed = False
    # The idle node before the first phase (after the load, cold caches).
    first = min(p["start"] for p in phases.values())
    cold = window(samples, first - 12, first)
    cold_rss = min(r["rss"] for r in cold) if cold else None
    for exp, p in phases.items():
        start, end = p["start"], p.get("end", p["start"])
        before = window(samples, start - 12, start)
        during = window(samples, start, end + 5)
        if not before or not during:
            continue
        idle_rss = min(r["rss"] for r in before)
        idle_alloc = min(r["jemalloc_allocated_bytes"] for r in before)
        peak = max(during, key=lambda r: r["rss"])
        peak_alloc = max(during, key=lambda r: r["jemalloc_allocated_bytes"])
        j = window(journal, start, end + 5)
        print(f"## {exp} ({end - start:.0f} s)\n")
        print("| | MB |")
        print("|---|---|")
        print(f"| idle RSS | {idle_rss / MB:.0f} |")
        print(f"| peak RSS | {peak['rss'] / MB:.0f} |")
        print(f"| peak RSS - idle RSS | {(peak['rss'] - idle_rss) / MB:.0f} |")
        above = sorted(r["rss"] - idle_rss for r in during)
        print(
            f"| RSS - idle RSS, median / 95th percentile | {above[len(above) // 2] / MB:.0f} / "
            f"{above[int(len(above) * 0.95)] / MB:.0f} |"
        )
        uncounted = sorted(r["rss"] - idle_rss - r["compute_batch_total_mem"] for r in during)
        print(
            f"| RSS - idle RSS - batch counted, median / 95th percentile | "
            f"{uncounted[len(uncounted) // 2] / MB:.0f} / {uncounted[int(len(uncounted) * 0.95)] / MB:.0f} |"
        )
        if cold_rss is not None and cold_rss != idle_rss:
            print(f"| idle RSS of the cold node (before the first phase) | {cold_rss / MB:.0f} |")
            print(f"| peak RSS - cold idle RSS | {(peak['rss'] - cold_rss) / MB:.0f} |")
            if batch_mem_limit:
                print(
                    f"| peak RSS - cold idle RSS, over the batch memory limit | "
                    f"{(peak['rss'] - cold_rss) / batch_mem_limit:.2f} |"
                )
        if batch_mem_limit:
            ratio = (peak["rss"] - idle_rss) / batch_mem_limit
            print(f"| peak RSS - idle RSS, over the batch memory limit | {ratio:.2f} |")
            if exp == check and ratio > 1 + tolerance:
                failed = True
        print(f"| idle jemalloc allocated | {idle_alloc / MB:.0f} |")
        print(
            f"| peak jemalloc allocated - idle | {(peak_alloc['jemalloc_allocated_bytes'] - idle_alloc) / MB:.0f} |"
        )
        print(
            f"| at peak RSS: allocated / active / resident / metadata | "
            f"{peak['jemalloc_allocated_bytes'] / MB:.0f} / {peak['jemalloc_active_bytes'] / MB:.0f} / "
            f"{peak['jemalloc_resident_bytes'] / MB:.0f} / {peak['jemalloc_metadata_bytes'] / MB:.0f} |"
        )
        print(
            f"| at peak RSS: batch counted (compute_batch_total_mem) | {peak['compute_batch_total_mem'] / MB:.0f} |"
        )
        print(
            f"| at peak allocated: batch counted | {peak_alloc['compute_batch_total_mem'] / MB:.0f} |"
        )
        print(
            f"| max batch counted | {max(r['compute_batch_total_mem'] for r in during) / MB:.0f} |"
        )
        print(
            f"| block cache idle / at peak RSS | {before[-1]['state_store_block_cache_size'] / MB:.0f} / "
            f"{peak['state_store_block_cache_size'] / MB:.0f} |"
        )
        print(
            f"| evicted blocks still held, max | {max(r['state_store_block_cache_evicted_held_bytes'] for r in during) / MB:.0f} |"
        )
        if j:
            jt = max(j, key=lambda e: e["taken"])
            jc = max(j, key=lambda e: e["counted"])
            print(f"| max budget taken_mb | {jt['taken']} |")
            print(
                f"| max node counted (journal), with taken_mb then | {jc['counted']} (taken {jc['taken']}) |"
            )
            print(
                "| at that time: reservations / spillable / non-spillable / exchange / scan | "
                f"{jc['reservation']} / {jc['spillable']} / {jc['non_spillable']} / {jc['exchange']} / {jc['scan']} |"
            )
            # The journal sample closest to the peak of the RSS.
            jp = min(j, key=lambda e: abs(e["ts"] - peak["ts"]))
            print(
                f"| journal at peak RSS: taken / counted / spillable / non-spillable / exchange / scan | "
                f"{jp['taken']} / {jp['counted']} / {jp['spillable']} / {jp['non_spillable']} / {jp['exchange']} / {jp['scan']} |"
            )
        print()

        # Query outcomes.
        ql = os.path.join(out, "queries.log")
        if os.path.exists(ql):
            print("| query | runs | failures | mean s |")
            print("|---|---|---|---|")
            stats = {}
            with open(ql) as f:
                for line in f:
                    parts = line.split()
                    if parts[0] != exp:
                        continue
                    q = parts[3]
                    rc = int(parts[4].split("=")[1])
                    t0 = float(parts[5].split("=")[1])
                    t1 = float(parts[6].split("=")[1])
                    s = stats.setdefault(q, [0, 0, 0.0])
                    s[0] += 1
                    s[1] += rc != 0
                    s[2] += t1 - t0
            for q, (n, fails, total) in sorted(stats.items()):
                print(f"| {q} | {n} | {fails} | {total / n:.0f} |")
            runs = sum(v[0] for v in stats.values())
            print(
                f"| all | {runs} | {sum(v[1] for v in stats.values())} | "
                f"{sum(v[2] for v in stats.values()) / max(runs, 1):.0f} |"
            )
            print()

        # Heap profile at the highest allocation, relative to the dump before the experiment.
        bases = sorted(glob.glob(os.path.join(out, "heap", f"{exp}.base.*.heap")))
        runs = sorted(glob.glob(os.path.join(out, "heap", f"{exp}.run.*.heap"))) + sorted(
            glob.glob(os.path.join(out, "heap", f"{exp}.after-q*.heap"))
        )
        if not bases or not runs:
            continue

        def alloc_at(path):
            ts = float(path.rsplit(".", 2)[-2])
            near = min(samples, key=lambda r: abs(r["ts"] - ts))
            return near["jemalloc_allocated_bytes"]

        best = max(runs, key=alloc_at)
        print(
            f"Heap profile `{os.path.basename(best)}` (allocated {alloc_at(best) / MB:.0f} MB) "
            f"minus `{os.path.basename(bases[0])}`:\n"
        )
        try:
            text = subprocess.run(
                [jeprof, "--text", f"--base={bases[0]}", binary, best],
                capture_output=True,
                text=True,
                timeout=1800,
            ).stdout
            cum = subprocess.run(
                [jeprof, "--text", "--cum", f"--base={bases[0]}", binary, best],
                capture_output=True,
                text=True,
                timeout=1800,
            ).stdout
            collapsed = subprocess.run(
                [jeprof, "--collapsed", f"--base={bases[0]}", binary, best],
                capture_output=True,
                text=True,
                timeout=1800,
            ).stdout
            with open(os.path.join(out, f"{exp}.heap.txt"), "w") as f:
                f.write(text)
            with open(os.path.join(out, f"{exp}.heap.cum.txt"), "w") as f:
                f.write(cum)
            with open(os.path.join(out, f"{exp}.heap.collapsed"), "w") as f:
                f.write(collapsed)
            print("```")
            print("\n".join(text.splitlines()[:45]))
            print("```\n")
        except Exception as e:  # noqa: BLE001
            print(f"jeprof failed: {e}\n")
    if check:
        print(f"Check of `{check}`: {'FAILED' if failed else 'passed'} (tolerance {tolerance:.0%})")
        if failed:
            sys.exit(1)


if __name__ == "__main__":
    main()
