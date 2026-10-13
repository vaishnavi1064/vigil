"""Do the foundation models score the same in fp16 on this GPU as in fp32 on the CPU?

ADR-067 compared fp16 with fp32 on a consumer Ampere card; the V100 path a GPU run of the full
matrix would take had never run. This scores the same exported windows both ways and fails
unless they agree: median relative difference at most 0.5 %, Spearman rank correlation at least
0.999, and no window that fp32 scores and fp16 leaves NaN. The bars are ten times looser than
what the Ampere card measured (0.05 %, 0.99999), so a failure is a real difference rather than
rounding. The pilot does not depend on this: its foundation-model scores are CPU fp32 (ADR-078).

    python experiments/pifa/check_fp16.py <run dir> [--detectors chronos-bolt-tiny ...]
        [--series 3] [--windows 400] [--report check.json]

Exits 0 when every detector agrees, 1 when one does not, 2 when there is no CUDA device.
"""

from __future__ import annotations

import argparse
import json
import platform
import sys
from pathlib import Path

import numpy as np

from vigil.pifa.run_meta import code_commit
from vigil.pifa.scoring.detectors import SequenceSettings, build_detector
from vigil.pifa.scoring.runner import load_run, score_series

MAX_MEDIAN_RELATIVE = 0.005
MIN_RANK_CORRELATION = 0.999


def _ranks(x: np.ndarray) -> np.ndarray:
    return np.argsort(np.argsort(x, kind="stable"), kind="stable").astype(float)


def agreement(fp32: list[float], fp16: list[float]) -> dict:
    """How closely two score sequences for the same windows agree."""
    a, b = np.asarray(fp32, float), np.asarray(fp16, float)
    both = np.isfinite(a) & np.isfinite(b)
    lost = int(np.count_nonzero(np.isfinite(a) & ~np.isfinite(b)))
    rel = np.abs(b[both] - a[both]) / np.maximum(np.abs(a[both]), 1e-12)
    rank = (
        float(np.corrcoef(_ranks(a[both]), _ranks(b[both]))[0, 1])
        if both.sum() > 1
        else float("nan")
    )
    median = float(np.median(rel)) if rel.size else float("nan")
    return {
        "windows_compared": int(both.sum()),
        "nan_in_fp16_only": lost,
        "median_relative_difference": median,
        "max_relative_difference": float(rel.max()) if rel.size else float("nan"),
        "rank_correlation": rank,
        "agrees": bool(
            rel.size
            and lost == 0
            and median <= MAX_MEDIAN_RELATIVE
            and rank >= MIN_RANK_CORRELATION
        ),
    }


def _scores(name: str, data, windows: int, device: str) -> list[float]:
    settings = SequenceSettings(device=device)
    rows = score_series(
        build_detector(name, settings), data, windows=data.windows[:windows], settings=settings
    )
    return [r["score"] for r in rows]


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("run", type=Path, help="an exported Stage-1 run directory")
    p.add_argument("--detectors", nargs="+", default=["chronos-bolt-tiny"])
    p.add_argument("--series", type=int, default=3, help="how many of the run's series")
    p.add_argument("--windows", type=int, default=400, help="windows per series")
    p.add_argument("--report", type=Path)
    args = p.parse_args(argv)

    import torch

    if not torch.cuda.is_available():
        print("no CUDA device: run this on a GPU node", file=sys.stderr)
        return 2
    data = load_run(args.run)
    chosen = sorted(data)[: args.series]
    report = {
        "run": args.run.name,
        "commit": code_commit(),
        "gpu": torch.cuda.get_device_name(0),
        "torch": torch.__version__,
        "host": platform.node(),
        "bars": {"median_relative": MAX_MEDIAN_RELATIVE, "rank_correlation": MIN_RANK_CORRELATION},
        "detectors": {},
    }
    for name in args.detectors:
        fp32: list[float] = []
        fp16: list[float] = []
        for series_id in chosen:
            fp32 += _scores(name, data[series_id], args.windows, "cpu")
            fp16 += _scores(name, data[series_id], args.windows, "cuda")
        report["detectors"][name] = agreement(fp32, fp16)
        print(json.dumps({name: report["detectors"][name]}), flush=True)
    if args.report:
        args.report.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return 0 if all(d["agrees"] for d in report["detectors"].values()) else 1


if __name__ == "__main__":
    sys.exit(main())
