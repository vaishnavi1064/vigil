"""The 1x-vs-20x equivalence check (B-12), over a matrix that varies only `speedup`.

    python experiments/pifa/run_matrix.py stage1    experiments/pifa/configs/equivalence.yaml
    python experiments/pifa/run_matrix.py score     experiments/pifa/configs/equivalence.yaml
    python experiments/pifa/run_matrix.py calibrate experiments/pifa/configs/equivalence.yaml
    python experiments/pifa/equivalence_check.py    experiments/pifa/configs/equivalence.yaml

Conditions that differ only in speed are paired; the slowest is the live one. Writes
`results/<matrix>/equivalence.csv` (one row per condition and quantity) and
`equivalence.json` (the verdict per condition and overall). The protocol and its margin rule
are in EXPERIMENTS.md section 6 and `vigil.pifa.equivalence`.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import defaultdict
from pathlib import Path

from vigil.pifa.equivalence import alert_incidents, as_rows, compare, run_quantities
from vigil.pifa.matrix import load_matrix
from vigil.pifa.stage1 import Condition, reference_of

HERE = Path(__file__).resolve().parent


def quantities(
    condition: Condition,
    repeats: int,
    runs_dir: Path,
    scores_dir: Path,
    thresholds: dict,
    detector: str,
) -> list[dict[str, float]]:
    """Every compared quantity, one dict per repeat of the condition that has been run."""
    out = []
    for repeat in range(repeats):
        run_id = f"{condition.name}-r{repeat}"
        run_dir = runs_dir / run_id
        if not (run_dir / "run_meta.json").exists():
            continue
        meta = json.loads((run_dir / "run_meta.json").read_text(encoding="utf-8"))
        q = run_quantities(run_dir)
        q.update(
            alert_incidents(scores_dir / run_id / detector / "none", thresholds, meta["t0_ms"])
        )
        out.append(q)
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("config", type=Path)
    p.add_argument("--root", type=Path, default=HERE)
    p.add_argument("--detector", default="zscore")
    args = p.parse_args(argv)
    matrix = load_matrix(args.config)
    runs_dir = args.root / "runs" / matrix.name
    scores_dir = args.root / "scores" / matrix.name
    out_dir = args.root / "results" / matrix.name
    out_dir.mkdir(parents=True, exist_ok=True)

    groups: dict[str, dict[float, Condition]] = defaultdict(dict)
    for c in matrix.conditions:
        rest = {k: v for k, v in c.pipeline.items() if k != "speedup"}
        key = json.dumps({"data": c.data, "faults": c.faults, "pipeline": rest}, sort_keys=True)
        groups[key][float(c.pipeline.get("speedup", 20.0))] = c

    rows, verdicts = [], {}
    for by_speed in groups.values():
        slow_speed = min(by_speed)
        slow = by_speed[slow_speed]
        # One threshold per series for every speed: the live reference's, first repeat.
        reference = reference_of(Condition(**{**slow.__dict__, "repeat": 0}))
        thresholds = json.loads(
            (scores_dir / reference.run_id / args.detector / "thresholds.json").read_text(
                encoding="utf-8"
            )
        )

        slow_runs = quantities(
            slow, matrix.repeats, runs_dir, scores_dir, thresholds, args.detector
        )
        for speed, condition in sorted(by_speed.items()):
            if speed == slow_speed:
                continue
            fast_runs = quantities(
                condition, matrix.repeats, runs_dir, scores_dir, thresholds, args.detector
            )
            comparisons = compare(slow_runs, fast_runs)
            label = f"{slow.name} vs {condition.name}"
            rows += as_rows(label, comparisons)
            failed = [c.quantity for c in comparisons if not c.equivalent]
            verdicts[label] = {
                "quantities": len(comparisons),
                "equivalent": not failed and bool(comparisons),
                "not_equivalent": failed,
            }

    with (out_dir / "equivalence.csv").open("w", newline="", encoding="utf-8") as fh:
        if rows:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    summary = {
        "protocol": "EXPERIMENTS.md section 6, item 4",
        "conditions": verdicts,
        "equivalent": bool(verdicts) and all(v["equivalent"] for v in verdicts.values()),
    }
    (out_dir / "equivalence.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
