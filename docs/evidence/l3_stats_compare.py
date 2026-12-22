"""一次性：对比 P3 优化前后的 stats.evaluate 快照（不提交）。

用法:
    python docs/evidence/l3_stats_compare.py BEFORE.json.gz AFTER.json.gz
"""
from __future__ import annotations

import gzip
import json
import sys

ABS_TOL = 1e-9
REL_TOL = 1e-9


def load(path):
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        return json.load(handle)


def walk(before, after, path, diffs, mismatches):
    if isinstance(before, dict) and isinstance(after, dict):
        if set(before) != set(after):
            mismatches.append((path, "keys", sorted(set(before) ^ set(after))))
            return
        for key in before:
            walk(before[key], after[key], f"{path}.{key}", diffs, mismatches)
    elif isinstance(before, list) and isinstance(after, list):
        if len(before) != len(after):
            mismatches.append((path, "len", (len(before), len(after))))
            return
        for index, (left, right) in enumerate(zip(before, after, strict=True)):
            walk(left, right, f"{path}[{index}]", diffs, mismatches)
    elif isinstance(before, (int, float)) and isinstance(after, (int, float)) \
            and not isinstance(before, bool) and not isinstance(after, bool):
        diff = abs(float(before) - float(after))
        diffs.append((diff, path, before, after))
        if diff > ABS_TOL + REL_TOL * abs(float(before)):
            mismatches.append((path, "value", (before, after)))
    else:
        if before != after:
            mismatches.append((path, "raw", (before, after)))


def main(before_path, after_path):
    before = load(before_path)
    after = load(after_path)
    if set(before["cases"]) != set(after["cases"]):
        print("case 集合不一致:",
              len(set(before["cases"]) ^ set(after["cases"])))
        return 2
    diffs, mismatches = [], []
    for key in sorted(before["cases"]):
        walk(before["cases"][key], after["cases"][key],
             f"cases.{key}", diffs, mismatches)
    diffs.sort(reverse=True)
    print(f"cases={len(before['cases'])} fields={len(diffs)} "
          f"mismatches={len(mismatches)}")
    print("top abs diffs:")
    for diff, path, left, right in diffs[:10]:
        print(f"  {diff:.3e} {path}: {left!r} -> {right!r}")
    if mismatches:
        print("first mismatches:")
        for item in mismatches[:10]:
            print(" ", item)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1], sys.argv[2]))
