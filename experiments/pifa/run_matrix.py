"""Run an experiment matrix: Stage 1 here, Stage 2 here or on Explorer, then the analysis.

    python experiments/pifa/run_matrix.py plan      experiments/pifa/configs/pilot.yaml
    python experiments/pifa/run_matrix.py tasks     experiments/pifa/configs/pilot.yaml
    python experiments/pifa/run_matrix.py stage1    experiments/pifa/configs/pilot.yaml
    python experiments/pifa/run_matrix.py score     experiments/pifa/configs/pilot.yaml \
        [--task N | --detectors zscore ...] [--device cuda]
    python experiments/pifa/run_matrix.py calibrate experiments/pifa/configs/pilot.yaml
    python experiments/pifa/run_matrix.py analyze   experiments/pifa/configs/pilot.yaml

The matrix format is in `vigil.pifa.matrix`. Each matrix keeps its own `runs/<name>/`,
`scores/<name>/` and `results/<name>/`, so matrices never share a reference by accident.
Every step resumes: a finished run, scored unit or threshold file is not redone. Stage 1 needs
Kafka and the flink profile up, and refuses to start from a tree with uncommitted changes to
tracked files (ADR-065: `run_meta.json` names the commit, so the commit has to be what ran)
unless `--allow-dirty`.
"""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
import time
from dataclasses import asdict
from pathlib import Path

from vigil.pifa.matrix import Matrix, array_ranges, load_matrix, run_is_done

HERE = Path(__file__).resolve().parent
OVERHEAD_S = 40  # job submission, drain and export, measured on the smoke runs


def dirs(matrix: Matrix, root: Path) -> tuple[Path, Path, Path]:
    return (
        root / "runs" / matrix.name,
        root / "scores" / matrix.name,
        root / "results" / matrix.results_name,
    )


def existing(run_dir: Path, condition) -> bool:
    try:
        return run_is_done(run_dir, condition)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc


def plan(matrix: Matrix, root: Path) -> int:
    runs_dir, _, _ = dirs(matrix, root)
    runs = matrix.runs()
    replayed = [c for c in runs if not c.is_derived()]
    wall = 0.0
    for c in replayed:
        points = int(c.data.get("max_points") or 0)
        interval = int(c.data.get("interval_ms", 1000))
        speed = float(c.pipeline.get("speedup", 20.0))
        wall += points * interval / 1000 / speed + OVERHEAD_S
    done = sum(existing(runs_dir / c.run_id, c) for c in runs)
    print(f"matrix {matrix.name}: {len(matrix.conditions)} conditions x {matrix.repeats} repeats")
    for c in matrix.conditions:
        faults = ", ".join(f.get("type", "?") for f in c.faults) or "none"
        print(f"  {c.name:28s} faults: {faults:22s} pipeline: {json.dumps(c.pipeline)}")
    print(
        f"{len(runs)} Stage-1 runs ({len(replayed)} through the pipeline, "
        f"{len(runs) - len(replayed)} derived), {done} already done; "
        f"upper bound {wall / 3600:.1f} h of pipeline time"
    )
    tasks = matrix.score_tasks()
    print(f"{len(tasks)} Stage-2 tasks (SLURM array 0-{len(tasks) - 1}):")
    for t in tasks:
        print(f"  {t.index:3d}  {t.label}")
    return 0


def tasks(matrix: Matrix, root: Path) -> int:
    """The Stage-2 tasks as SLURM arrays for `slurm/submit_score.sh`: `matrix <name>`, then one
    `task <detector> <input level> <array spec>` line per detector. Refuses while any Stage-1
    run is missing under `root`, so a cluster never scores part of a matrix as if it were all."""
    from vigil.pifa.scoring.detectors import build_detector

    runs_dir, _, _ = dirs(matrix, root)
    missing = [c.run_id for c in matrix.runs() if not existing(runs_dir / c.run_id, c)]
    if missing:
        print(
            f"{len(missing)} Stage-1 runs missing under {runs_dir}, e.g. {missing[:3]}",
            file=sys.stderr,
        )
        return 1
    by_detector: dict[str, list[int]] = {}
    for t in matrix.score_tasks():
        by_detector.setdefault(t.detector, []).append(t.index)
    print(f"matrix {matrix.name}")
    for detector, indices in by_detector.items():
        level = build_detector(detector).level
        print(f"task {detector} {level} {array_ranges(indices)}")
    return 0


def tree_is_clean() -> bool:
    out = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=no"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return not out.strip()


def stage1(matrix: Matrix, root: Path, *, allow_dirty: bool) -> int:
    from vigil.pifa.stage1 import run_condition
    from vigil.settings import KafkaSettings

    if not allow_dirty and not tree_is_clean():
        raise SystemExit("tracked files have uncommitted changes; commit first or --allow-dirty")
    runs_dir, _, _ = dirs(matrix, root)
    kafka = KafkaSettings.from_env()
    runs = matrix.runs()
    for n, condition in enumerate(runs, 1):
        run_dir = runs_dir / condition.run_id
        if existing(run_dir, condition):
            print(f"[{n}/{len(runs)}] {condition.run_id}: done, skipped", flush=True)
            continue
        started = time.monotonic()
        run_condition(
            condition,
            out_root=runs_dir,
            bootstrap=kafka.bootstrap,
            partitions=kafka.readings_partitions,
        )
        print(
            f"[{n}/{len(runs)}] {condition.run_id}: {time.monotonic() - started:.0f} s",
            flush=True,
        )
    return 0


def score(matrix: Matrix, root: Path, args) -> int:
    from vigil.pifa.scoring.detectors import SequenceSettings
    from vigil.pifa.scoring.runner import load_run, run_scoring

    runs_dir, scores_dir, _ = dirs(matrix, root)
    tasks = matrix.score_tasks()
    if args.task is not None:
        tasks = [tasks[args.task]]
    if args.detectors:
        tasks = [t for t in tasks if t.detector in args.detectors]
    if args.mitigations:
        tasks = [t for t in tasks if t.mitigation in args.mitigations]
    done = {c.run_id: existing(runs_dir / c.run_id, c) for c in matrix.runs()}
    missing = [run_id for run_id, ok in done.items() if not ok]
    if missing:
        print(f"warning: {len(missing)} runs not made yet, skipped: {missing[:5]}", flush=True)
    run_dirs = [runs_dir / run_id for run_id, ok in done.items() if ok]
    for task in tasks:
        for run_dir in run_dirs:
            series = sorted(load_run(run_dir))[task.shard :: task.shards]
            settings = SequenceSettings(
                bucket_ms=args.bucket_ms,
                context_buckets=args.context_buckets,
                batch_size=args.batch_size,
                device=args.device,
            )
            summary = run_scoring(
                run_dir,
                task.detector,
                out_root=scores_dir,
                mitigation=task.mitigation,
                mitigation_params=task.params,
                settings=settings,
                series=series,
            )
            print(json.dumps({"task": task.index, **asdict(summary)}), flush=True)
    return 0


def calibrate(matrix: Matrix, root: Path, q: float) -> int:
    from vigil.pifa.scoring.calibration import calibrate_run, write_thresholds

    runs_dir, scores_dir, _ = dirs(matrix, root)
    references = sorted({c.run_id for c in matrix.runs() if c.name.startswith("reference-")})
    for ref in references:
        for detector in matrix.score.get("detectors", []):
            source = scores_dir / ref / detector / "none"
            if not source.exists():
                print(f"{ref}/{detector}: no `none` scores yet, skipped", flush=True)
                continue
            thresholds = calibrate_run(runs_dir / ref, source, detector=detector, q=q)
            write_thresholds(thresholds, scores_dir / ref / detector / "thresholds.json")
            print(f"{ref}/{detector}: {len(thresholds)} thresholds", flush=True)
    return 0


def analyze(matrix: Matrix, root: Path, figures: bool) -> int:
    from vigil.pifa.analysis import analyze as run_analysis

    runs_dir, scores_dir, results_dir = dirs(matrix, root)
    counts = run_analysis(
        runs_dir,
        scores_dir,
        results_dir,
        grid=matrix.analyze.get("grid", "default"),
        sweep=matrix.sweep,
        tolerance_ms=int(matrix.analyze.get("tolerance_ms", 30_000)),
        floor=matrix.analyze.get("floor"),
        batches=bool(matrix.analyze.get("batches", False)),
    )
    print(json.dumps(counts))
    if figures:
        from vigil.pifa.figures import draw_all

        print(f"{len(draw_all(results_dir))} figures written to {results_dir}")
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("step", choices=("plan", "tasks", "stage1", "score", "calibrate", "analyze"))
    p.add_argument("config", type=Path)
    p.add_argument("--root", type=Path, default=HERE, help="parent of runs/, scores/, results/")
    p.add_argument("--allow-dirty", action="store_true")
    p.add_argument("--task", type=int, help="score one task, e.g. $SLURM_ARRAY_TASK_ID")
    p.add_argument("--detectors", nargs="+")
    p.add_argument("--mitigations", nargs="+")
    p.add_argument("--device", default="cpu")
    p.add_argument("--batch-size", type=int, default=64)
    p.add_argument("--context-buckets", type=int, default=256)
    p.add_argument("--bucket-ms", type=int, default=1_000)
    p.add_argument("--q", type=float, default=0.99)
    p.add_argument("--figures", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    matrix = load_matrix(args.config)
    if args.step == "plan":
        return plan(matrix, args.root)
    if args.step == "tasks":
        return tasks(matrix, args.root)
    if args.step == "stage1":
        return stage1(matrix, args.root, allow_dirty=args.allow_dirty)
    if args.step == "score":
        return score(matrix, args.root, args)
    if args.step == "calibrate":
        return calibrate(matrix, args.root, args.q)
    return analyze(matrix, args.root, args.figures)


if __name__ == "__main__":
    sys.exit(main())
