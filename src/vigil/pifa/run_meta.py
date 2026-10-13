"""`run_meta.json`: everything needed to say exactly what produced a run.

Git SHA and whether the tree was dirty, a hash of the canonical config, the seed, start and
end timestamps, the library versions that touched the data, and the hardware. A result whose
run cannot be traced back through this file is not a result.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import subprocess
import sys
from datetime import UTC, datetime
from importlib import metadata
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
_PACKAGES = (
    "numpy",
    "pyarrow",
    "confluent-kafka",
    "torch",
    "chronos-forecasting",
    "timesfm",
    "momentfm",
    "transformers",
    "scipy",
)


def config_hash(config: dict) -> str:
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


def _git(*args: str) -> str | None:
    try:
        out = subprocess.run(
            ["git", *args], cwd=REPO, capture_output=True, text=True, timeout=10, check=True
        )
        return out.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def _versions() -> dict[str, str]:
    out = {"python": sys.version.split()[0]}
    for name in _PACKAGES:
        try:
            out[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            continue
    return out


def _hardware() -> dict:
    hw: dict = {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "cpu_count": os.cpu_count(),
    }
    try:
        out = subprocess.run(
            ["nvidia-smi", "--query-gpu=name,memory.total", "--format=csv,noheader"],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
        hw["gpus"] = [line.strip() for line in out.stdout.splitlines() if line.strip()]
    except (OSError, subprocess.SubprocessError):
        hw["gpus"] = []
    for key in ("SLURM_JOB_ID", "SLURM_ARRAY_TASK_ID", "SLURMD_NODENAME"):
        if key in os.environ:
            hw[key.lower()] = os.environ[key]
    return hw


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def code_commit() -> str | None:
    """The commit of the code that is running. `sync_to_explorer.sh` ships `git archive HEAD`
    with a `COMMIT` file naming it, because the archive has no .git; that file is never
    tracked, so where it exists it is the answer, and a checkout falls back to git."""
    try:
        shipped = (REPO / "COMMIT").read_text(encoding="utf-8").strip()
    except OSError:
        shipped = ""
    return shipped or _git("rev-parse", "HEAD")


def git_state() -> dict:
    """The commit and whether the tree was dirty -- taken when a run starts, because a run
    takes minutes and the tree can change under it."""
    status = _git("status", "--porcelain")
    return {
        "git_sha": _git("rev-parse", "HEAD"),
        "git_dirty": bool(status) if status is not None else None,
    }


def collect(
    config: dict, *, seed: int, started: str, extra: dict | None = None, git: dict | None = None
) -> dict:
    return {
        **(git or git_state()),
        "config_hash": config_hash(config),
        "config": config,
        "seed": seed,
        "started": started,
        "finished": now_iso(),
        "versions": _versions(),
        "hardware": _hardware(),
        **(extra or {}),
    }


def write(path: Path, meta: dict) -> None:
    path.write_text(json.dumps(meta, indent=2, default=str), encoding="utf-8")
