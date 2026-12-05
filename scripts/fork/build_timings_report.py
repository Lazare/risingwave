#!/usr/bin/env python3
"""Ranks the compilation units of a cargo build by seconds saved per megabyte of cache.

Usage: build_timings_report.py <cargo-timing.html> <artifacts.jsonl> <report.csv> <summary.md>

- Compile time of each unit: from the `UNIT_DATA` table that `cargo build --timings` writes in
  its HTML report (seconds of the unit's rustc invocation).
- Cache size of a library: the size of its outputs (`.rlib`, `.rmeta`) compressed with zstd -3,
  close to what sccache stores. Outputs come from the `compiler-artifact` messages of
  `--message-format=json`.
- sccache cannot cache units that invoke the linker: binaries, tests, proc-macro, dylib and cdylib
  crates, build scripts (compiled or run). They are reported as not cacheable.
"""

import csv
import json
import re
import subprocess
import sys
from collections import defaultdict

html, artifacts_path, csv_path, md_path = sys.argv[1:5]

units = json.loads(re.search(r"const UNIT_DATA = (\[.*?\]);\n", open(html).read(), re.S).group(1))


def name_version(package_id):
    # New format: "registry+https://...#name@1.2.3" or "path+file:///...#name@1.2.3"
    # (or "#1.2.3" when the name is the last path segment); old: "name 1.2.3 (source)".
    if "#" in package_id:
        src, frag = package_id.split("#", 1)
        if "@" in frag:
            name, version = frag.rsplit("@", 1)
        else:
            name, version = src.rstrip("/").rsplit("/", 1)[-1], frag
        return name, version, src.startswith("path+")
    name, version, src = package_id.split(" ", 2)
    return name, version, src.startswith("(path+")


# Library outputs per (package, version).
libs = {}
for line in open(artifacts_path):
    try:
        m = json.loads(line)
    except ValueError:
        continue
    if m.get("reason") != "compiler-artifact":
        continue
    target = m["target"]
    if m["profile"].get("test") or "custom-build" in target["kind"] or "bin" in target["kind"]:
        continue
    name, version, workspace = name_version(m["package_id"])
    crate_types = target.get("crate_types", [])
    files = [f for f in m["filenames"] if f.endswith((".rlib", ".rmeta"))]
    libs[(name, version)] = {
        "workspace": workspace,
        "cacheable": crate_types == ["lib"] or crate_types == ["rlib"],
        "crate_types": ",".join(crate_types),
        "files": files,
    }


COMPRESSOR = "zstd -3"


def zstd_size(path):
    # Falls back to gzip (a little larger than zstd) where the zstd command is missing.
    global COMPRESSOR
    try:
        out = subprocess.run(["zstd", "-3", "-q", "-c", path], capture_output=True, check=True).stdout
        return len(out)
    except (OSError, subprocess.CalledProcessError):
        import gzip

        COMPRESSOR = "gzip -6 (zstd missing)"
        with open(path, "rb") as f:
            return len(gzip.compress(f.read(), 6))


rows = defaultdict(lambda: {"lib_s": 0.0, "other_s": 0.0})
for u in units:
    key = (u["name"], u["version"])
    target = u.get("target", "").strip()
    if target == "" and u.get("mode") != "run-custom-build":
        rows[key]["lib_s"] += u["duration"]
    else:
        rows[key]["other_s"] += u["duration"]

table = []
for (name, version), r in rows.items():
    lib = libs.get((name, version), {"workspace": False, "cacheable": False, "crate_types": "?", "files": []})
    zbytes = sum(zstd_size(f) for f in lib["files"]) if lib["cacheable"] else 0
    table.append(
        {
            "crate": name,
            "version": version,
            "workspace": lib["workspace"],
            "crate_types": lib["crate_types"],
            "cacheable": lib["cacheable"],
            "lib_seconds": round(r["lib_s"], 1),
            "other_seconds": round(r["other_s"], 1),
            "cache_mb": round(zbytes / 1e6, 2),
            "seconds_per_mb": round(r["lib_s"] / (zbytes / 1e6), 2) if zbytes else 0,
        }
    )

table.sort(key=lambda t: -t["seconds_per_mb"])
with open(csv_path, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(table[0].keys()))
    w.writeheader()
    w.writerows(table)

total_s = sum(t["lib_seconds"] + t["other_seconds"] for t in table)
cache3 = [t for t in table if t["cacheable"] and not t["workspace"]]
cachews = [t for t in table if t["cacheable"] and t["workspace"]]
not_cacheable_s = sum(t["lib_seconds"] for t in table if not t["cacheable"]) + sum(t["other_seconds"] for t in table)

out = []
out.append("## Build timings\n")
out.append(f"- Units: {len(units)}, crates: {len(table)}; sum of unit times {total_s / 60:.0f} min "
           "(CPU-serial sum; the wall time is in wall.txt).")
out.append(f"- Cacheable third-party libraries: {len(cache3)}, {sum(t['lib_seconds'] for t in cache3) / 60:.0f} min, "
           f"{sum(t['cache_mb'] for t in cache3) / 1000:.2f} GB compressed.")
out.append(f"- Cacheable workspace libraries (change with the code): {len(cachews)}, "
           f"{sum(t['lib_seconds'] for t in cachews) / 60:.0f} min, {sum(t['cache_mb'] for t in cachews) / 1000:.2f} GB.")
out.append(f"- Not cacheable (binaries, tests, proc-macros, build scripts): {not_cacheable_s / 60:.0f} min.")
out.append(f"- Cache sizes: outputs compressed with {COMPRESSOR}.\n")

out.append("### Third-party libraries by seconds saved per MB (cumulative)\n")
out.append("| budget GB | crates | minutes covered | share of cacheable third-party minutes |")
out.append("|---|---|---|---|")
tot3 = sum(t["lib_seconds"] for t in cache3) or 1
for budget in (0.25, 0.5, 1, 2, 3, 4, 6, 8):
    size = secs = n = 0
    for t in cache3:
        if size + t["cache_mb"] > budget * 1000:
            continue
        size += t["cache_mb"]
        secs += t["lib_seconds"]
        n += 1
    out.append(f"| {budget} | {n} | {secs / 60:.0f} | {100 * secs / tot3:.0f}% |")

out.append("\n### Top 40 third-party libraries by seconds per MB\n")
out.append("| crate | seconds | cache MB | s/MB |")
out.append("|---|---|---|---|")
for t in cache3[:40]:
    out.append(f"| {t['crate']} {t['version']} | {t['lib_seconds']} | {t['cache_mb']} | {t['seconds_per_mb']} |")

out.append("\n### Top 25 libraries by compile seconds (any)\n")
out.append("| crate | seconds | cacheable | workspace | cache MB |")
out.append("|---|---|---|---|---|")
for t in sorted(table, key=lambda t: -t["lib_seconds"])[:25]:
    out.append(f"| {t['crate']} | {t['lib_seconds']} | {t['cacheable']} | {t['workspace']} | {t['cache_mb']} |")

open(md_path, "w").write("\n".join(out) + "\n")
