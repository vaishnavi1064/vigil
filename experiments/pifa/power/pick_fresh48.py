"""ADR-084's fresh series for testing CAAS v2's A alone: 48 from TSB-AD-U Eva-Full minus the
curated Eva, 16 per family. Prints the pool, the overlap checks and the list; writes
fresh48.txt.

Rule (ADR-084 as accepted 2026-11-08, before any run of it):
  pool        Eva-Full minus the curated Eva list (350 series) -- so none of the full matrix's
              Eva series -- filtered by the pilot's selection rule, as eva_pool.py applies it.
              Three families pass: UCR, WSD and YAHOO;
  allocation  16 per family, equal rather than proportional, so no family dominates;
  draw        at random within each family, from its passing ids in name order, with
              random.Random seeded by SEED and the family name.

SEED is the project's matrix seed; the prefix differs from every other draw's. It supersedes
the 24-series pick (dc83fbb), which was never run. No result on any of these series exists or
was read.
"""

from __future__ import annotations

import random
from collections import defaultdict
from pathlib import Path

import yaml
from eva_pool import passing_series

from vigil.pifa.datasets import split_members

PER_FAMILY = 16
SEED = 20261011
HERE = Path(__file__).resolve().parent
OUT = HERE / "fresh48.txt"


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
    chosen = []
    for family, members in sorted(by_family.items()):
        if len(members) < PER_FAMILY:
            raise ValueError(f"{family} has {len(members)} passing series, fewer than {PER_FAMILY}")
        rng = random.Random(f"vigil-pifa-fresh48:{SEED}:{family}")
        chosen += rng.sample(members, PER_FAMILY)
    chosen.sort()

    print(f"Eva-Full {len(full)}, curated Eva {len(eva)}, Eva-Full minus Eva {len(full - eva)}")
    print(f"pool: {sum(counts.values())} passing series in {len(counts)} families")
    for family in counts:
        print(f"  {family:12} passing {counts[family]:3}  chosen {PER_FAMILY:2}")
    eva60 = set((HERE / "eva60.txt").read_text(encoding="utf-8").split())
    val = yaml.safe_load((HERE.parent / "configs" / "caas_v2_val.yaml").read_text(encoding="utf-8"))
    val_series = set(val["data"]["tun24"]["series"])
    print("overlap with the 60 Eva series (eva60.txt):", len(set(chosen) & eva60))
    print("overlap with the curated Eva list:", len(set(chosen) & eva))
    print("overlap with Tuning:", len(set(chosen) & tuning))
    print("overlap with caas_v2_val's 24 series:", len(set(chosen) & val_series))
    OUT.write_text("".join(f"{sid}\n" for sid in chosen), encoding="utf-8", newline="\n")
    print(f"{len(chosen)} series written to {OUT.name}:")
    for sid in chosen:
        print(f"  {sid}")


if __name__ == "__main__":
    main()
