"""Is this the Stage-2 environment `requirements-bench.txt` describes, and does every model run?

Run by `slurm/setup_env.sbatch` after it builds `~/vigilbench` (ADR-067, ADR-078): every
`package==version` line of the requirements file, plus torch 2.5.1 and momentfm 0.1.4 (installed
around it), must be what is installed; then each sequence-level detector loads through the
scorer's own code and scores a small synthetic batch on the CPU, which also puts its weights in
`HF_HOME` so the scoring jobs can run offline. Exits non-zero on the first mismatch or failure.

    python experiments/pifa/check_bench_env.py [--detectors chronos-bolt-tiny ...]
"""

from __future__ import annotations

import argparse
import math
import re
import sys
from importlib import metadata
from pathlib import Path

import numpy as np

from vigil.pifa.inputs import FiredWindow, InputLevel, SequenceInput
from vigil.pifa.scoring.detectors import DETECTORS, SequenceSettings, build_detector

REQUIREMENTS = Path(__file__).resolve().parent / "requirements-bench.txt"
# Installed around the requirements file, as its header explains.
AROUND = {"torch": "2.5.1", "momentfm": "0.1.4"}


def pinned() -> dict[str, str]:
    pins = dict(AROUND)
    for line in REQUIREMENTS.read_text(encoding="utf-8").splitlines():
        match = re.fullmatch(r"\s*([A-Za-z0-9_.-]+)==([^\s#]+)\s*(#.*)?", line)
        if match:
            pins[match.group(1)] = match.group(2)
    return pins


def mismatches(pins: dict[str, str]) -> list[str]:
    out = []
    for package, wanted in pins.items():
        try:
            found = metadata.version(package)
        except metadata.PackageNotFoundError:
            out.append(f"{package}: not installed, want {wanted}")
            continue
        # torch reports its CUDA build as a local version, 2.5.1+cu121.
        if found.split("+")[0] != wanted:
            out.append(f"{package}: {found}, want {wanted}")
    return out


def synthetic_batch(n: int = 4, points: int = 30, context: int = 256) -> list[SequenceInput]:
    rng = np.random.default_rng(0)
    batch = []
    for i in range(n):
        ts = tuple(range(i * points * 1_000, (i + 1) * points * 1_000, 1_000))
        values = tuple(float(v) for v in rng.normal(size=points))
        window = FiredWindow("c", ts[0], ts[-1] + 1_000, "fire", 0, ts, values, None, 0, 0, 0, 0, i)
        batch.append(SequenceInput(window, rng.normal(size=context), np.asarray(values)))
    return batch


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--detectors", nargs="+", default=list(DETECTORS))
    args = p.parse_args(argv)
    wrong = mismatches(pinned())
    for line in wrong:
        print(f"version mismatch: {line}", file=sys.stderr)
    if wrong:
        return 1
    print(f"{len(pinned())} pinned packages match {REQUIREMENTS.name}", flush=True)
    settings = SequenceSettings(device="cpu")
    batch = synthetic_batch()
    for name in args.detectors:
        detector = build_detector(name, settings)
        if detector.level is not InputLevel.SEQUENCE:
            continue
        scores = detector.score_batch(batch)
        if not all(s is not None and math.isfinite(s) for s in scores):
            print(f"{name}: unusable scores {scores}", file=sys.stderr)
            return 1
        print(f"{name}: loaded and scored {len(scores)} windows on cpu", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
