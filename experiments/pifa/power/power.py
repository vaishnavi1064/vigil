"""ADR-080 power calculation: how many series the full matrix needs for RQ1.

Inputs, per-series pipeline-induced errors under mitigation `none`:
  pilot    experiments/pifa/results/pilot/per_series.csv (a387c78): excess over the floor
           u10-clean-eo per series, each averaged over the 5 repeats, as `against_floor` does.
  bcheck   runs/bcheck + scores/bcheck (config 77eefe7), 1 repeat.
  bcheck2  runs/bcheck2 + scores/bcheck2 (config db92b53), 1 repeat.
The two checks are re-analysed with `vigil.pifa.analysis.analyze` (default grid, no floor)
into analysis/<name>/ beside this file, when that is missing or with --reanalyse. They have
no floor run, so their excess is errors - 0: the floor is taken at the pilot's measured 0.

Simulation, per observed effect and N: draw N series with replacement from the observed
per-series excess, then decide as effect.csv does -- `paired_test(a, floor)` from
vigil.pifa.metrics (sign-flip, 10,000 permutations, seed 0; bootstrap 95 % interval, 2,000
resamples) -- REAL if excess > 0, ci_low > 0 and p_holm < 0.05. The other C - 1 conditions in
the Holm family are taken as null at p = 1, as every all-zero pilot condition was, so the
target ranks first and p_holm = min(1, C * p): the conservative case.
"""

from __future__ import annotations

import argparse
import csv
import math
import statistics
from collections import defaultdict
from functools import lru_cache
from multiprocessing import Pool
from pathlib import Path

import numpy as np

from vigil.pifa.analysis import analyze
from vigil.pifa.metrics import paired_test

HERE = Path(__file__).resolve().parent
PIFA = HERE.parent
PILOT = PIFA / "results" / "pilot"
ANALYSIS = HERE / "analysis"
CHECKS = (("bcheck", "u10-"), ("bcheck2", "fresh14-"))
FLOOR = "u10-clean-eo"
NS = (20, 30, 40, 60, 80)
CS = (5, 10, 20)
SIMS = 10_000
SEED = 20261107
ALPHA = 0.05


def pe(r):
    """Pipeline-induced errors of one per-series row (METRICS.md section 4)."""
    a, b = r["pipeline_false_alarms"], r["pipeline_missed"]
    if a in ("", None) or b in ("", None):
        return None
    return float(a) + float(b)


def per_series(path: Path):
    by = defaultdict(list)
    for r in csv.DictReader(path.open(encoding="utf-8")):
        if r["is_reference"] == "True" or r["mitigation"] != "none":
            continue
        if r.get("status", "ok") != "ok":  # the pilot's CSVs predate the column
            continue
        e = pe(r)
        if e is not None:
            by[(r["condition"], r["detector"], r["series_id"])].append(e)
    return {k: statistics.fmean(v) for k, v in by.items()}


def reanalyse(force: bool) -> None:
    for name, _ in CHECKS:
        out = ANALYSIS / name
        if force or not (out / "per_series.csv").exists():
            analyze(PIFA / "runs" / name, PIFA / "scores" / name, out)


def effects():
    out = []
    pilot = per_series(PILOT / "per_series.csv")
    conds = sorted({c for c, _, _ in pilot if c != FLOOR})
    dets = sorted({d for _, d, _ in pilot})
    for d in dets:
        for c in conds:
            sids = sorted(s for cc, dd, s in pilot if (cc, dd) == (c, d))
            x = [pilot[(c, d, s)] - pilot[(FLOOR, d, s)] for s in sids]
            out.append(("pilot", d, c.removeprefix("u10-"), x))
    for name, prefix in CHECKS:
        tab = per_series(ANALYSIS / name / "per_series.csv")
        for c, d in sorted({(c, d) for c, d, _ in tab}):
            sids = sorted(s for cc, dd, s in tab if (cc, dd) == (c, d))
            out.append((name, d, c.removeprefix(prefix), [tab[(c, d, s)] for s in sids]))
    return out


@lru_cache(maxsize=200_000)
def decide(sample: tuple) -> tuple[bool, float]:
    """(excess > 0 and ci_low > 0, raw sign-flip p) for one sample in canonical (sorted) order;
    the analysis sees series in id order, which a resample does not have anyway."""
    diff, p, (lo, _) = paired_test(list(sample), [0.0] * len(sample))
    return (diff > 0 and lo > 0, p)


def simulate(job):
    idx, x, n = job
    rng = np.random.default_rng([SEED, idx, n])
    x = np.asarray(x, dtype=float)
    real = dict.fromkeys(CS, 0)
    for _ in range(SIMS):
        s = np.sort(x[rng.integers(0, x.size, size=n)])
        ok, p = decide(tuple(s.tolist()))
        for c in CS:
            if ok and min(1.0, c * p) < ALPHA:
                real[c] += 1
    return idx, n, {c: real[c] / SIMS for c in CS}


def binom_tail(n, k, q):
    return sum(math.comb(n, j) * q**j * (1 - q) ** (n - j) for j in range(k, n + 1))


def k_min(c):
    """Fewest series with excess (all >= 0) whose exact sign-flip p, 2 / 2^k, passes Holm."""
    k = 1
    while c * 2.0 ** (1 - k) >= ALPHA:
        k += 1
    return k


def derived_power(n, c, q):
    """DERIVED: with every excess >= 0, p = 2^(1-k) exactly and ci_low > 0 whenever k is large
    enough to pass, so power = P(Binomial(n, q) >= k_min(C))."""
    return binom_tail(n, k_min(c), q)


def min_detectable_prevalence(n, c, target=0.8):
    lo, hi = 0.0, 1.0
    for _ in range(60):
        mid = (lo + hi) / 2
        lo, hi = (lo, mid) if derived_power(n, c, mid) >= target else (mid, hi)
    return hi


def prevalence(x):
    return sum(v > 0 for v in x) / len(x)


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--reanalyse", action="store_true", help="redo analysis/<name>/ first")
    reanalyse(p.parse_args().reanalyse)
    effs = effects()

    print("== Observed per-series excess under `none` (sorted descending) ==")
    for i, (src, d, c, x) in enumerate(effs):
        nz = sum(v > 0 for v in x)
        neg = sum(v < 0 for v in x)
        print(
            f"[{i:2}] {src:7} {d:17} {c:12} n={len(x):2} prevalence={nz}/{len(x)}={nz / len(x):.2f}"
            f" neg={neg} sum={sum(x):g} mean={statistics.fmean(x):.3f}"
            f" values={[round(v, 2) for v in sorted(x, reverse=True)]}"
        )
    active = [(i, x) for i, (_, _, _, x) in enumerate(effs) if any(v != 0 for v in x)]
    jobs = [(i, x, n) for i, x in active for n in NS]
    with Pool(min(14, len(jobs))) as pool:
        power = {(i, n): pw for i, n, pw in pool.map(simulate, jobs, chunksize=1)}

    def label(i):
        src, d, c, _ = effs[i]
        return f"[{i:2}] {src:7} {d:17} {c:12}"

    print(f"\n== Simulated power P(REAL), {SIMS:,} sims per cell, others in family null ==")
    head = "  ".join(f"N={n:<11}" for n in NS) + "   (each cell: C=5/C=10/C=20)"
    print(f"{'effect':44} {head}")
    for i, _ in active:
        cells = "  ".join("/".join(f"{power[(i, n)][cc]:.2f}" for cc in CS) for n in NS)
        print(f"{label(i)} {cells}")

    print("\n== Same cells, DERIVED binomial check (p = 2^(1-k), prevalence = observed) ==")
    print("k_min:", {c: k_min(c) for c in CS})
    for i, x in active:
        q = prevalence(x)
        cells = "  ".join("/".join(f"{derived_power(n, cc, q):.2f}" for cc in CS) for n in NS)
        print(f"{label(i)} {cells}")
    gap = max(
        abs(power[(i, n)][cc] - derived_power(n, cc, prevalence(x)))
        for i, x in active
        for n in NS
        for cc in CS
    )
    print(f"max |simulated - derived| over all cells: {gap:.3f}")

    print("\n== Smallest grid N with simulated power >= 0.8 ==")
    for i, _ in active:
        row = []
        for cc in CS:
            ok = [n for n in NS if power[(i, n)][cc] >= 0.8]
            row.append(f"C={cc}: {ok[0] if ok else 'none <= 80'}")
        print(f"{label(i)} " + "  ".join(row))

    print("\n== DERIVED minimum detectable prevalence (power 0.8), any excess size ==")
    print(f"{'N':>4} " + " ".join(f"C={c:<5}" for c in CS))
    for n in NS:
        print(f"{n:>4} " + " ".join(f"{min_detectable_prevalence(n, c):.3f}  " for c in CS))

    print("\nNo-effect cells (every series 0 under `none`; power is 0 by construction):")
    for src, d, c, x in effs:
        if all(v == 0 for v in x):
            print(f"  {src} {d} {c}")


if __name__ == "__main__":
    main()
