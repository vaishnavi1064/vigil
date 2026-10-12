"""Calibrate alert thresholds on a clean reference run's scores (ADR-067).

    python experiments/pifa/calibrate.py --reference experiments/pifa/runs/reference-xxxx-r0 \
        --detector zscore --q 0.99

Reads `<scores>/<reference_run>/<detector>/none/*.parquet` and writes
`<scores>/<reference_run>/<detector>/thresholds.json`. No label is read.
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path

from vigil.pifa.scoring.calibration import calibrate_run, write_thresholds

HERE = Path(__file__).resolve().parent


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--reference", type=Path, required=True)
    p.add_argument("--detector", required=True)
    p.add_argument("--scores", type=Path, default=HERE / "scores")
    p.add_argument("--q", type=float, default=0.99)
    p.add_argument("--min-units", type=int, default=20)
    args = p.parse_args(argv)
    scores_dir = args.scores / args.reference.name / args.detector / "none"
    thresholds = calibrate_run(
        args.reference, scores_dir, detector=args.detector, q=args.q, min_units=args.min_units
    )
    out = args.scores / args.reference.name / args.detector / "thresholds.json"
    write_thresholds(thresholds, out)
    print(f"{len(thresholds)} series; basis {dict(Counter(t.basis for t in thresholds.values()))}")
    print(f"written to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
