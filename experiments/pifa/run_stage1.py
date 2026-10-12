"""Run one Stage-1 condition, with its clean reference, from a YAML file.

    python experiments/pifa/run_stage1.py experiments/pifa/configs/smoke.yaml

The YAML holds one condition (`name`, `data`, `faults`, `pipeline`, `seed`, optional
`repeats`). The clean reference for its data selection -- exactly-once, no faults -- runs
first unless it already exists, because pipeline-induced errors are measured against it and
a `pipeline_crash` condition is derived from it. Needs Kafka and the flink profile up.
Multi-condition matrices are `run_matrix.py`'s job; this runs one.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import yaml

from vigil.pifa.stage1 import Condition, reference_of, run_condition
from vigil.settings import KafkaSettings

RUNS = Path(__file__).resolve().parent / "runs"


def load_condition(path: Path) -> tuple[Condition, int]:
    spec = yaml.safe_load(path.read_text(encoding="utf-8"))
    known = {"name", "data", "faults", "pipeline", "seed", "repeats", "vary_plan"}
    unknown = set(spec) - known
    if unknown:
        raise ValueError(f"{path}: unknown keys {sorted(unknown)}")
    condition = Condition(
        name=spec["name"],
        data=spec["data"],
        faults=spec.get("faults") or [],
        pipeline=spec.get("pipeline") or {},
        seed=int(spec.get("seed", 0)),
        vary_plan=bool(spec.get("vary_plan", False)),
    )
    return condition, int(spec.get("repeats", 1))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("config", type=Path)
    p.add_argument("--out", type=Path, default=RUNS)
    p.add_argument("--no-reference", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    base, repeats = load_condition(args.config)
    kafka = KafkaSettings.from_env()
    for repeat in range(repeats):
        condition = Condition(**{**base.__dict__, "repeat": repeat})
        if not args.no_reference:
            reference = reference_of(condition)
            if (args.out / reference.run_id / "run_meta.json").exists():
                print(f"reference {reference.run_id} exists; reusing", flush=True)
            else:
                path = run_condition(
                    reference,
                    out_root=args.out,
                    bootstrap=kafka.bootstrap,
                    partitions=kafka.readings_partitions,
                )
                print(f"reference written to {path}", flush=True)
        path = run_condition(
            condition,
            out_root=args.out,
            bootstrap=kafka.bootstrap,
            partitions=kafka.readings_partitions,
        )
        print(f"condition written to {path}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
