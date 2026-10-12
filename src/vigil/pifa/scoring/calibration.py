"""Alert thresholds, calibrated on the clean reference run and never on faulted data.

A detector's threshold for a series is the `q` quantile of its scores on the **clean
reference run** over the series' **training span** -- the leading stretch TSB-AD marks as
the region for fitting (`tr_<n>` in the file name), which the benchmark intends as normal.
No label is read. A faulted run is scored with the reference's threshold, so a fault can
move a detector's scores but never its operating point (ADR-067).

Where the training span holds too few scored units to estimate a quantile, the threshold
falls back to the same quantile over the whole reference run and says so; the reference may
contain real anomalies, so that fallback is a weaker threshold and is reported per series.

Scores are taken at series level: for a multivariate series, the maximum across its channels
for each window, as the platform's benchmark does (`benchmark.py`).
"""

from __future__ import annotations

import json
import math
from collections import defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np

from vigil.pifa.export import read_table


@dataclass
class Threshold:
    series_id: str
    detector: str
    threshold: float
    q: float
    units: int
    basis: str  # train_span | whole_reference | none


def series_level(rows: list[dict]) -> dict[tuple[int, int], float]:
    """(start, end) -> the largest score across the series' channels, NaN ignored."""
    out: dict[tuple[int, int], float] = {}
    for r in rows:
        s = r["score"]
        if s is None or (isinstance(s, float) and math.isnan(s)):
            continue
        key = (r["start_ms"], r["end_ms"])
        out[key] = max(out.get(key, -math.inf), float(s))
    return out


def calibrate(
    score_rows: list[dict],
    *,
    detector: str,
    series_id: str,
    train_end_ms: int,
    q: float = 0.99,
    min_units: int = 20,
) -> Threshold:
    scores = series_level(score_rows)
    train = [s for (_, end), s in scores.items() if end <= train_end_ms]
    if len(train) >= min_units:
        return Threshold(
            series_id, detector, float(np.quantile(train, q)), q, len(train), "train_span"
        )
    everything = list(scores.values())
    if everything:
        return Threshold(
            series_id,
            detector,
            float(np.quantile(everything, q)),
            q,
            len(everything),
            "whole_reference",
        )
    return Threshold(series_id, detector, math.inf, q, 0, "none")


def calibrate_run(
    reference_dir: Path, scores_dir: Path, *, detector: str, q: float = 0.99, min_units: int = 20
) -> dict[str, Threshold]:
    """Thresholds for every series of a reference run, from its score files."""
    meta = json.loads((reference_dir / "run_meta.json").read_text(encoding="utf-8"))
    t0, interval = int(meta["t0_ms"]), int(meta["interval_ms"])
    series = {r["series_id"]: r for r in read_table(reference_dir / "series.parquet")}
    by_series: dict[str, list[dict]] = defaultdict(list)
    for path in sorted(scores_dir.glob("*.parquet")):
        for row in read_table(path):
            if row.get("series_id"):
                by_series[row["series_id"]].append(row)
    out = {}
    for series_id, rows in by_series.items():
        train_points = int(series.get(series_id, {}).get("train_points") or 0)
        out[series_id] = calibrate(
            rows,
            detector=detector,
            series_id=series_id,
            train_end_ms=t0 + train_points * interval,
            q=q,
            min_units=min_units,
        )
    return out


def write_thresholds(thresholds: dict[str, Threshold], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({k: asdict(v) for k, v in sorted(thresholds.items())}, indent=2),
        encoding="utf-8",
    )


def read_thresholds(path: Path) -> dict[str, Threshold]:
    return {k: Threshold(**v) for k, v in json.loads(path.read_text(encoding="utf-8")).items()}
