"""ADR-084's fresh series for testing CAAS v2's A alone: 24 from TSB-AD-U Eva-Full minus the
curated Eva. Prints the allocation and the overlap checks, and writes fresh24.txt.

Rule (ADR-084, drafted before any run of it):
  pool        Eva-Full minus the curated Eva list (350 series) -- so none of the full matrix's
              Eva series -- filtered by the pilot's selection rule, as eva_pool.py applies it;
  allocation  one series per family, then the rest in proportion to each family's other
              passing series, by largest remainder: pick_eva60.allocate, unchanged;
  draw        at random within each family, from its passing ids in name order, with
              random.Random seeded by SEED and the family name.

SEED is the project's matrix seed, as for the Eva pick; the prefix differs so the two draws are
independent. No result on any of these series exists or was read.
"""

from __future__ import annotations

import random
from collections import defaultdict
from pathlib import Path

from eva_pool import passing_series
from pick_eva60 import allocate

from vigil.pifa.datasets import split_members

N = 24
SEED = 20261011
HERE = Path(__file__).resolve().parent
OUT = HERE / "fresh24.txt"


def main():
    series = passing_series()
    eva = split_members("tsb-ad-u", "eval")
    full = split_members("tsb-ad-u", "eval-full")
    tuning = split_members("tsb-ad-u", "tuning")
    by_family: dict[str, list[str]] = defaultdict(list)
    for sid in sorted(full - eva):
        if sid in series and series[sid][1]:
            by_family[series[sid][0].family].append(sid)
    counts = {f: len(v) for f, v in sorted(by_family.items())}
    alloc = allocate(counts, N)
    chosen = []
    for family, k in alloc.items():
        rng = random.Random(f"vigil-pifa-fresh24:{SEED}:{family}")
        chosen += rng.sample(by_family[family], k)
    chosen.sort()

    print(f"Eva-Full {len(full)}, curated Eva {len(eva)}, Eva-Full minus Eva {len(full - eva)}")
    print(f"pool: {sum(counts.values())} passing series in {len(counts)} families; N = {N}")
    for family in counts:
        print(f"  {family:12} passing {counts[family]:3}  chosen {alloc[family]:2}")
    eva60 = set((HERE / "eva60.txt").read_text(encoding="utf-8").split())
    print("overlap with the 60 Eva series (eva60.txt):", len(set(chosen) & eva60))
    print("overlap with the curated Eva list:", len(set(chosen) & eva))
    print("overlap with Tuning:", len(set(chosen) & tuning))
    OUT.write_text("".join(f"{sid}\n" for sid in chosen), encoding="utf-8", newline="\n")
    print(f"{len(chosen)} series written to {OUT.name}:")
    for sid in chosen:
        print(f"  {sid}")


if __name__ == "__main__":
    main()
