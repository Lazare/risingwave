#!/usr/bin/env python3
"""Summarizes a collapsed heap profile (`jeprof --collapsed`): live bytes per owner.

The owner of an allocation is the innermost frame of its stack that belongs to a RisingWave
crate and is not a generic helper, so that the bytes are attributed to the structure that holds
them (an executor, a cache, the uploader, ...) rather than to `alloc` or to a container type.
"""
import collections
import re
import sys

SKIP = re.compile(
    r"^(alloc::|core::|std::|hashbrown|<alloc|<core|<std|__rust|_rjem|rjem|prof_|malloc|calloc|"
    r"realloc|je_|bytes::|smallvec|<hashbrown|<bytes|<smallvec|tokio::|<tokio|futures|<futures|"
    r"risingwave_common::array|<risingwave_common::array|risingwave_common::bitmap|"
    r"<risingwave_common::bitmap|risingwave_common::row|<risingwave_common::row|"
    r"risingwave_common::types|<risingwave_common::types|risingwave_common_estimate_size|"
    r"risingwave_common::util::value_encoding|risingwave_common::util::chunk_coalesce|"
    r"<risingwave_common::util)"
)


def short(frame: str) -> str:
    frame = re.sub(r"::h[0-9a-f]{16}$", "", frame)
    frame = re.sub(r"<[^<>]*>", "<..>", frame)
    frame = re.sub(r"<[^<>]*>", "<..>", frame)
    return frame[:150]


def main() -> None:
    by_owner = collections.Counter()
    by_crate = collections.Counter()
    total = 0
    for line in open(sys.argv[1], errors="replace"):
        line = line.rstrip("\n")
        if " " not in line:
            continue
        stack, _, size = line.rpartition(" ")
        try:
            size = int(size)
        except ValueError:
            continue
        total += size
        frames = stack.split(";")
        owner = None
        # Frames are ordered from the outermost caller to the allocation site.
        for frame in reversed(frames):
            if "risingwave" in frame and not SKIP.match(frame):
                owner = short(frame)
                break
        if owner is None:
            owner = "(other) " + short(frames[-1] if frames else "?")
        by_owner[owner] += size
        m = re.search(r"(risingwave_[a-z_]+)::([a-z_]+)(::([a-z_]+))?(::([a-z_]+))?", owner)
        by_crate[m.group(0) if m else "(other)"] += size
    mb = 1 << 20
    print(f"total live sampled: {total / mb:.0f} MiB")
    print("-- by module")
    for k, v in by_crate.most_common(15):
        print(f"{v / mb:9.0f} MiB {100 * v / max(total, 1):5.1f}%  {k}")
    print("-- by owner frame")
    for k, v in by_owner.most_common(30):
        print(f"{v / mb:9.0f} MiB {100 * v / max(total, 1):5.1f}%  {k}")


if __name__ == "__main__":
    main()
