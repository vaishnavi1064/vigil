"""How far the operator's watermark trails the data, per run, and what that does to lateness.

Replay speed multiplies every processing-time delay in the pipeline -- watermark emission
interval, PyFlink bundling, transport -- into event time. This reads finished run
directories and reports, for each, the gap between the event-time frontier and the
operator's watermark at each reading's arrival, and how the readings the injector delayed
were actually disposed of. It is the calibration behind ADR-058.

    python experiments/pifa/watermark_calibration.py experiments/pifa/runs/p2-* \
        --report-json experiments/pifa/results/watermark-calibration.json
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections import Counter
from pathlib import Path

from vigil.pifa.observe import operator_order, read_observations
from vigil.pifa.replay import read_ground_truth

LONG_MIN = -(2**63)


def calibrate(run_dir: Path) -> dict:
    run = json.loads((run_dir / "pipeline_run.json").read_text(encoding="utf-8"))
    observations = read_observations(run_dir / "observed.parquet")
    frontier = None
    lags = []
    for o in operator_order(observations):
        frontier = o.event_ts_ms if frontier is None else max(frontier, o.event_ts_ms)
        if o.watermark_ms != LONG_MIN:
            lags.append(frontier - o.watermark_ms)
    lags.sort()
    out = {
        "run_id": run["run_id"],
        "speedup": run["config"]["speedup"],
        "delivery_mode": run["delivery_mode"],
        "late_policy": run["late_policy"],
        "observations": len(observations),
        "watermark_lag_ms_p50": statistics.median(lags) if lags else None,
        "watermark_lag_ms_p90": lags[int(0.9 * len(lags))] if lags else None,
        "watermark_unset_observations": sum(o.watermark_ms == LONG_MIN for o in observations),
    }
    faults_path = run_dir / "faults.parquet"
    if faults_path.exists():
        faults = read_ground_truth(run_dir)
        late = {(f.channel, f.seq, f.event_ts_ms): f.shift_ms for f in faults if f.fault == "late"}
        if late:
            first = {}
            for o in operator_order(observations):
                first.setdefault(o.identity, o)
            touched = [first[i] for i in late if i in first]
            out["late_injected"] = len(late)
            out["late_injected_behind_watermark"] = sum(o.behind_watermark for o in touched)
            out["late_injected_dispositions"] = dict(Counter(o.disposition for o in touched))
            shifts = sorted(late.values())
            out["late_shift_ms_p50"] = shifts[len(shifts) // 2]
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("run_dirs", nargs="+", type=Path)
    p.add_argument("--report-json", type=Path, default=None)
    args = p.parse_args(argv)
    rows = [calibrate(d) for d in args.run_dirs if (d / "pipeline_run.json").exists()]
    for row in rows:
        print(json.dumps(row))
    if args.report_json:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        args.report_json.write_text(json.dumps(rows, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
