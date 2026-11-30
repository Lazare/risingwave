#!/usr/bin/env python3
"""Samples the memory of a RisingWave process every second into a CSV file.

Columns: unix time, RSS of the process, jemalloc stats, the batch memory that the node counts,
the block and meta caches, and the blocks evicted from the block cache while still held.
Usage: sampler.py <pid> <metrics url> <output csv>
"""
import sys
import time
import urllib.request

METRICS = [
    "jemalloc_allocated_bytes",
    "jemalloc_active_bytes",
    "jemalloc_resident_bytes",
    "jemalloc_metadata_bytes",
    "compute_batch_total_mem",
    "state_store_block_cache_size",
    "state_store_meta_cache_size",
    "state_store_block_cache_evicted_held_bytes",
    "stream_total_mem",
]


def rss_bytes(pid):
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    return 0


def scrape(url):
    values = {m: 0.0 for m in METRICS}
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            for raw in r.read().decode().splitlines():
                if raw.startswith("#"):
                    continue
                name = raw.split("{", 1)[0].split(" ", 1)[0]
                if name in values:
                    try:
                        # A metric may be exported by several components of the single node:
                        # keep the largest series rather than a sum.
                        values[name] = max(values[name], float(raw.rsplit(" ", 1)[1]))
                    except ValueError:
                        pass
    except Exception:
        pass
    return values


def main():
    pid, url, out = sys.argv[1], sys.argv[2], sys.argv[3]
    with open(out, "w") as f:
        f.write("ts,rss," + ",".join(METRICS) + "\n")
        while True:
            try:
                rss = rss_bytes(pid)
            except FileNotFoundError:
                return
            values = scrape(url)
            f.write(
                f"{time.time():.1f},{rss},"
                + ",".join(str(int(values[m])) for m in METRICS)
                + "\n"
            )
            f.flush()
            time.sleep(1)


if __name__ == "__main__":
    main()
