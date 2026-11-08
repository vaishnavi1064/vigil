"""ADR-080 supporting numbers, from the same inputs as power.py (run that first: it writes
analysis/<name>/).

1. The case for R = 2: repeat-to-repeat spread against between-series spread in the pilot.
2. Supplementary RQ4 power: zscore-point, point-level CAAS (`caas-pt-PS`) minus each
   baseline per series in bcheck and bcheck2, resampled and decided by the same
   `paired_test` -- CAAS better if the mean difference < 0, ci_high < 0 and C * p < 0.05.
   2,000 sims per cell, fewer than power.py's 10,000.
"""

from __future__ import annotations

import csv
import statistics
import zlib
from collections import defaultdict

import numpy as np
from power import ALPHA, ANALYSIS, CS, NS, PILOT, SEED, pe

from vigil.pifa.metrics import paired_test

SIMS = 2_000
CAAS = "caas-pt-PS"


def repeat_spread():
    rows = list(csv.DictReader((PILOT / "repeats.csv").open(encoding="utf-8")))
    sd = [float(r["pipeline_errors_sd"]) for r in rows if r["pipeline_errors_sd"] not in ("", None)]
    print(
        f"repeats.csv: {len(sd)} rows with a pipeline-error SD; "
        f"SD == 0 in {sum(v == 0 for v in sd)}; max {max(sd):.2f}"
    )
    by = defaultdict(list)
    for r in csv.DictReader((PILOT / "per_series.csv").open(encoding="utf-8")):
        if r["is_reference"] == "True" or r.get("status", "ok") != "ok":
            continue
        e = pe(r)
        if e is not None:
            by[(r["condition"], r["detector"], r["mitigation"], r["series_id"])].append(e)
    within, changed = [], 0
    cells = defaultdict(list)
    for (c, d, m, _), v in by.items():
        if len(v) > 1:
            within.append(statistics.pvariance(v))
            changed += statistics.pvariance(v) > 0
        cells[(c, d, m)].append(statistics.fmean(v))
    between = [statistics.pvariance(v) for v in cells.values() if len(v) > 1]
    print(
        f"pilot per-series cells (condition, detector, mitigation, series): {len(by)}; "
        f"with any repeat-to-repeat difference: {changed}"
    )
    print(
        f"mean within-series repeat variance {statistics.fmean(within):.4f}; "
        f"mean between-series variance of series means {statistics.fmean(between):.4f}"
    )
    for key in (
        ("u10-dup5-eo", "zscore-point", "none"),
        ("u10-dup5-alo", "zscore", "none"),
        ("u10-crash-alo", "zscore-point", "none"),
    ):
        series = {s: v for (c, d, m, s), v in by.items() if (c, d, m) == key and any(v)}
        print(" ", key, {"_".join(s.split("_")[:2]): v for s, v in series.items()})


def point_errors(name):
    out = defaultdict(dict)
    for r in csv.DictReader((ANALYSIS / name / "per_series.csv").open(encoding="utf-8")):
        if r["is_reference"] == "True" or r["detector"] != "zscore-point":
            continue
        out[(r["condition"], r["mitigation"])][r["series_id"]] = pe(r)
    return out


def rq4_power():
    print(f"\nRQ4 supplementary (zscore-point, {CAAS} minus baseline, per series):")
    for name in ("bcheck", "bcheck2"):
        errors = point_errors(name)
        for cond, mit in sorted(k for k in errors if k[1] != CAAS):
            caas = errors[(cond, CAAS)]
            d = [caas[s] - errors[(cond, mit)][s] for s in sorted(caas)]
            nonzero = sum(x != 0 for x in d)
            worse = sum(x > 0 for x in d)
            line = (
                f"  {name:7} {cond:20} vs {mit:13} n={len(d)} nonzero={nonzero} worse={worse}"
                f" sum={sum(d):g}"
            )
            if nonzero == 0:
                print(line + "  (no difference; not simulated)")
                continue
            x = np.asarray(d)
            rng = np.random.default_rng([SEED, zlib.crc32(f"{name}|{cond}|{mit}".encode())])
            cells = []
            for n in NS:
                hit = dict.fromkeys(CS, 0)
                for _ in range(SIMS):
                    s = x[rng.integers(0, x.size, size=n)]
                    diff, p, (_, hi) = paired_test(list(s), [0.0] * n)
                    for c in CS:
                        hit[c] += diff < 0 and hi < 0 and min(1.0, c * p) < ALPHA
                cells.append(f"{n}:" + "/".join(f"{hit[c] / SIMS:.2f}" for c in CS))
            print(line + "  power N=" + " ".join(cells))


if __name__ == "__main__":
    repeat_spread()
    rq4_power()
