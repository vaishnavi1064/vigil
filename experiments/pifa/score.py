"""Stage 2: score exported runs with one or more detectors under one mitigation.

    python experiments/pifa/score.py --runs experiments/pifa/runs/smoke-dup5-late5-r0 \
        --detectors zscore chronos-bolt-tiny --mitigation none --device cpu

Resumable per (run, series, detector, mitigation): a finished unit is skipped on rerun. On
Explorer this is what `slurm/score.sbatch` calls, one array task per detector x mitigation x
shard; `--shard i/n` scores every n-th series starting at i.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path

from vigil.pifa.scoring.detectors import DETECTORS, SequenceSettings
from vigil.pifa.scoring.runner import load_run, run_scoring

HERE = Path(__file__).resolve().parent


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--runs", type=Path, nargs="+", required=True)
    p.add_argument("--detectors", nargs="+", choices=DETECTORS, required=True)
    p.add_argument("--mitigation", default="none")
    p.add_argument("--mitigation-params", default="{}", help="JSON object")
    p.add_argument("--out", type=Path, default=HERE / "scores")
    p.add_argument("--device", default="cpu")
    p.add_argument("--batch-size", type=int, default=64)
    p.add_argument("--context-buckets", type=int, default=256)
    p.add_argument("--bucket-ms", type=int, default=1_000)
    p.add_argument("--shard", default="0/1", help="i/n: score every n-th series from i")
    p.add_argument("--max-series", type=int, default=0, help="smoke tests: score at most N")
    args = p.parse_args(argv)
    index, count = (int(x) for x in args.shard.split("/"))
    params = json.loads(args.mitigation_params)
    for run_dir in args.runs:
        series = sorted(load_run(run_dir))[index::count]
        if args.max_series:
            series = series[: args.max_series]
        for name in args.detectors:
            settings = SequenceSettings(
                bucket_ms=args.bucket_ms,
                context_buckets=args.context_buckets,
                batch_size=args.batch_size,
                device=args.device,
            )
            summary = run_scoring(
                run_dir,
                name,
                out_root=args.out,
                mitigation=args.mitigation,
                mitigation_params=params,
                settings=settings,
                series=series,
            )
            print(json.dumps(asdict(summary)), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
