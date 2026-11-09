"""Compute every metric over the scored runs and write the tables and figures.

    python experiments/pifa/analyze.py --runs experiments/pifa/runs \
        --scores experiments/pifa/scores --out experiments/pifa/results/analysis \
        --grid default

`--grid ablation` expands every CAAS scoring run into the eight ablation settings;
`--grid sensitivity --sweep-config configs/sensitivity.yaml` into the sweep; `--grid caas-v2`
into CAAS v2's {A} x {C} validation settings (ADR-079); `--grid oneoff` into ADR-083's
ablation (windows one component off at a time, points the 2^3 grid). Definitions are in
METRICS.md. Thresholds must already be calibrated on each reference run (calibrate.py).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

from vigil.pifa.analysis import analyze

HERE = Path(__file__).resolve().parent


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--runs", type=Path, default=HERE / "runs")
    p.add_argument("--scores", type=Path, default=HERE / "scores")
    p.add_argument("--out", type=Path, default=HERE / "results" / "analysis")
    p.add_argument(
        "--grid",
        choices=("default", "ablation", "oneoff", "sensitivity", "caas-v2"),
        default="default",
    )
    p.add_argument("--sweep-config", type=Path, default=HERE / "configs" / "sensitivity.yaml")
    p.add_argument("--tolerance-ms", type=int, default=30_000)
    p.add_argument("--floor", help="a faultless condition to test every other one against")
    p.add_argument(
        "--batches",
        action="store_true",
        help="pool batch-run conditions back into one, each series against its batch's floor",
    )
    p.add_argument("--figures", action="store_true", help="also draw the figures")
    args = p.parse_args(argv)
    sweep = None
    if args.grid == "sensitivity":
        sweep = yaml.safe_load(args.sweep_config.read_text(encoding="utf-8"))["sweep"]
    counts = analyze(
        args.runs,
        args.scores,
        args.out,
        grid=args.grid,
        sweep=sweep,
        tolerance_ms=args.tolerance_ms,
        floor=args.floor,
        batches=args.batches,
    )
    print(json.dumps(counts))
    if args.figures:
        from vigil.pifa.figures import draw_all

        drawn = draw_all(args.out)
        print(f"{len(drawn)} figures written to {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
