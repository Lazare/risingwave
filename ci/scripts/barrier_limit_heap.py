"""Barrier bookkeeping in `jeprof --collapsed` profiles (gz or plain).

Usage: barrier_limit_heap.py <file>...
Prints, per profile, the live sampled bytes in MiB: total, meta barrier manager
(`risingwave_meta::barrier`), compute barrier worker (`risingwave_stream::task::barrier*`),
barriers buffered by the actors (`DispatchBarrierBuffer`, barrier receivers); then the top owner frames of the
barrier stacks of the last profile.
"""
import collections
import gzip
import re
import sys

CATS = [
    ("meta_barrier", re.compile(r"risingwave_meta::barrier")),
    ("stream_barrier", re.compile(r"risingwave_stream::task::barrier")),
    ("barrier_buffer", re.compile(r"BarrierBuffer|barrier_rx|subscribe_barrier|send_barrier")),
]


def load(path):
    op = gzip.open if path.endswith(".gz") else open
    with op(path, "rt", errors="replace") as f:
        for line in f:
            st, _, sz = line.rstrip("\n").rpartition(" ")
            try:
                yield int(sz), st
            except ValueError:
                pass


def owner(stack):
    for frame in reversed(stack.split(";")):
        if "risingwave" in frame and not frame.startswith(("<alloc", "alloc::", "core::", "<core")):
            frame = re.sub(r"::h[0-9a-f]{16}$", "", frame)
            return frame[:160]
    return "?"


def main():
    files = sys.argv[1:]
    mb = float(1 << 20)
    print("file total " + " ".join(n for n, _ in CATS))
    owners = collections.Counter()
    for i, path in enumerate(files):
        c = collections.Counter()
        total = 0
        for sz, st in load(path):
            total += sz
            for name, rx in CATS:
                if rx.search(st):
                    c[name] += sz
                    if i == len(files) - 1:
                        owners[name + " | " + owner(st)] += sz
                    break
        lab = re.search(r"(\d\d-\d\d-\d\d)\.manual", path)
        print((lab.group(1) if lab else path[-30:]), f"{total / mb:.1f}",
              " ".join(f"{c[n] / mb:.1f}" for n, _ in CATS))
    print("-- top barrier owners of the last profile")
    for k, v in owners.most_common(15):
        print(f"{v / mb:8.1f} MiB  {k}")


if __name__ == "__main__":
    main()
