"""The full matrix's 60 Eva series, by ADR-080's rule. Prints the allocation and writes eva60.txt.

Rule (ADR-080, accepted 2026-11-07, fixed before any full-matrix data):
  pool        the curated TSB-AD-U-Eva list (350 series), filtered by the pilot's selection
              rule (first labelled anomaly at or after the training span and before the
              6,000-point cut) -- 159 series in 14 families, as eva_pool.py counts them;
  allocation  one series per family, then the remaining 46 in proportion to each family's
              other passing series, by largest remainder (ties broken by family name);
  draw        at random within each family, from the family's passing ids in name order,
              with random.Random seeded by SEED and the family name.

SEED is the project's matrix seed (every PIFA config uses 20261011), recorded here rather than
chosen by looking at the draw; nothing about the series' results exists or was read.
"""

from __future__ import annotations

import random
from collections import defaultdict
from pathlib import Path

from eva_pool import passing_series

from vigil.pifa.datasets import split_members

N = 60
SEED = 20261011
OUT = Path(__file__).resolve().parent / "eva60.txt"


def allocate(counts: dict[str, int], n: int) -> dict[str, int]:
    if n < len(counts) or n > sum(counts.values()):
        raise ValueError(f"cannot place {n} series over {len(counts)} families of {counts}")
    alloc = dict.fromkeys(counts, 1)
    rest = n - len(counts)
    pool = {f: c - 1 for f, c in counts.items()}
    total = sum(pool.values())
    quota = {f: rest * pool[f] / total for f in counts}
    for f in counts:
        alloc[f] += int(quota[f])
    left = n - sum(alloc.values())
    by_remainder = sorted(counts, key=lambda f: (-(quota[f] - int(quota[f])), f))
    for f in by_remainder[:left]:
        alloc[f] += 1
    assert all(alloc[f] <= counts[f] for f in counts) and sum(alloc.values()) == n
    return alloc


def pick() -> tuple[dict[str, int], dict[str, int], list[str]]:
    series = passing_series()
    eva = split_members("tsb-ad-u", "eval")
    by_family: dict[str, list[str]] = defaultdict(list)
    for sid in sorted(eva):
        if sid in series and series[sid][1]:
            by_family[series[sid][0].family].append(sid)
    counts = {f: len(v) for f, v in sorted(by_family.items())}
    alloc = allocate(counts, N)
    chosen = []
    for family, k in alloc.items():
        rng = random.Random(f"vigil-pifa-eva60:{SEED}:{family}")
        chosen += rng.sample(by_family[family], k)
    return counts, alloc, sorted(chosen)


def main():
    counts, alloc, chosen = pick()
    print(f"pool: {sum(counts.values())} passing Eva series in {len(counts)} families; N = {N}")
    for family in counts:
        print(f"  {family:12} passing {counts[family]:3}  chosen {alloc[family]:2}")
    OUT.write_text("".join(f"{sid}\n" for sid in chosen), encoding="utf-8", newline="\n")
    print(f"{len(chosen)} series written to {OUT.name}:")
    for sid in chosen:
        print(f"  {sid}")


if __name__ == "__main__":
    main()
