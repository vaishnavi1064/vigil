"""Check the vendored VUS-PR against TSB-AD's own code (ADR-072).

    python experiments/pifa/check_vendored_vus.py --original <dir with TSB-AD's
        basic_metrics.py and slidingWindows.py at the pinned commit>

Needs statsmodels, scipy and scikit-learn, which the original imports and the vendored copy
does not; run it in a throwaway environment. Compares (1) the period estimate on every
TSB-AD-U series and (2) VUS-PR on random scores and on each series scored by a simple
deviation detector. Exit status 0 only if every comparison agrees.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
from pathlib import Path

import numpy as np

from vigil.pifa.datasets import DEFAULT_ROOTS
from vigil.pifa.vendor import tsb_ad_vus


def load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--original", type=Path, required=True)
    p.add_argument("--vus-series", type=int, default=40, help="series for the VUS comparison")
    p.add_argument("--report-json", type=Path, default=None)
    args = p.parse_args(argv)
    original_metrics = load(args.original / "basic_metrics.py", "tsb_basic_metrics")
    original_windows = load(args.original / "slidingWindows.py", "tsb_sliding_windows")

    files = sorted(DEFAULT_ROOTS["tsb-ad-u"].glob("*.csv"))
    period_mismatch = []
    for path in files:
        data = np.loadtxt(path, delimiter=",", skiprows=1)[:, 0]
        a = original_windows.find_length_rank(data, rank=1)
        b = tsb_ad_vus.find_length_rank(data, rank=1)
        if int(a) != int(b):
            period_mismatch.append((path.stem, int(a), int(b)))

    rng = np.random.default_rng(0)
    vus_diffs = []
    cases = []
    for _ in range(20):
        n = int(rng.integers(500, 3_000))
        labels = np.zeros(n, dtype=int)
        start = int(rng.integers(50, n - 100))
        labels[start : start + int(rng.integers(5, 80))] = 1
        cases.append((labels, rng.random(n), int(rng.integers(5, 125))))
    for path in files[: args.vus_series]:
        raw = np.loadtxt(path, delimiter=",", skiprows=1)
        values, labels = raw[:, 0], raw[:, 1].astype(int)
        score = np.abs(values - np.median(values))
        cases.append((labels, score, tsb_ad_vus.find_length_rank(values, rank=1)))
    for labels, score, window in cases:
        a = original_metrics.generate_curve(labels, score, window, "opt", 250)[-1]
        b = tsb_ad_vus.vus_pr(labels, score, window)
        vus_diffs.append(abs(float(a) - b))

    report = {
        "series_checked_for_period": len(files),
        "period_mismatches": period_mismatch,
        "vus_cases": len(cases),
        "vus_max_abs_diff": max(vus_diffs),
    }
    print(json.dumps(report, indent=2))
    if args.report_json:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        args.report_json.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return 0 if not period_mismatch and max(vus_diffs) < 1e-12 else 1


if __name__ == "__main__":
    sys.exit(main())
