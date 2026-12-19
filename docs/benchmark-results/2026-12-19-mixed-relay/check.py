#!/usr/bin/env python3
"""Second, independent reading of a run: check.py <run dir>. Also checks itself on a swapped and a dropped delivery."""
import collections, sys
d = sys.argv[1]
written = {a: int(n) for a, n in (l.strip().split(",") for l in open(d + "/written.csv"))}
rows = [l.strip().split(",") for l in open(d + "/deliveries.csv")]
def verdict(rows):
    first = collections.defaultdict(list); seen = set()
    for _, _, a, n in rows:
        if (a, n) not in seen: seen.add((a, n)); first[a].append(int(n))
    lost = sum(n for n in written.values()) - len(seen)
    disorder = sum(x > y for v in first.values() for x, y in zip(v, v[1:]))
    return {"lost": lost, "out_of_order": disorder, "duplicates": len(rows) - len(seen)}
print("run      ", verdict(rows))
hot = [i for i, r in enumerate(rows) if r[2] == "hot-0"]
i, j = hot[10], hot[11]; swapped = list(rows); swapped[i], swapped[j] = swapped[j], swapped[i]
print("swapped  ", verdict(swapped)); print("dropped  ", verdict(rows[:i] + rows[i + 1:]))
