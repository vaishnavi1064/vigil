"""The 1x-versus-20x equivalence check (B-12), by the protocol fixed in EXPERIMENTS.md.

Per run: the fraction of readings in each disposition, the mean window completeness, the
number of readings that reached the operator behind its watermark, the mean watermark lag,
and per series the number of z-score alert incidents at one threshold per series calibrated
on a single clean 1x reference -- one threshold for both speeds, so a difference in alerts is
a difference in the stream and not in the calibration.

Per condition and quantity the 1x and 20x repeats are compared by two one-sided Welch
t-tests (Schuirmann's TOST) at alpha 0.05. The margin is two between-repeat standard
deviations at 1x, floored at one percentage point for a fraction and, since the 2026-11-09
amendment, at one for a count (`margin_for`); a quantity is equivalent
when both one-sided nulls are rejected. With no spread in either group there is no test to
run, and the quantity is equivalent exactly when the difference lies within the margin.
"""

from __future__ import annotations

import math
import statistics
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path

from vigil.pifa.alerting import baseline_units
from vigil.pifa.export import read_table
from vigil.pifa.metrics import episodes

SLIDE_MS = 10_000
FRACTION_FLOOR = 0.01
COUNT_FLOOR = 1.0
FRACTION_QUANTITIES = frozenset({"completeness_mean"})
COUNT_QUANTITIES = frozenset({"late_count"})
ALPHA = 0.05


def run_quantities(run_dir: Path) -> dict[str, float]:
    """The per-run stream quantities the protocol compares."""
    stream = read_table(run_dir / "stream.parquet")
    windows = read_table(run_dir / "windows.parquet")
    total = len(stream)
    out: dict[str, float] = {
        f"fraction_{d}": n / total for d, n in Counter(r["disposition"] for r in stream).items()
    }
    completeness = [w["completeness"] for w in windows if _finite(w.get("completeness"))]
    out["completeness_mean"] = statistics.fmean(completeness) if completeness else math.nan
    out["late_count"] = float(sum(bool(r["behind_watermark"]) for r in stream))
    lags = [r["watermark_lag_ms"] for r in stream if _finite(r.get("watermark_lag_ms"))]
    out["watermark_lag_mean_ms"] = statistics.fmean(lags) if lags else math.nan
    return out


def alert_incidents(scores_dir: Path, thresholds: dict, t0_ms: int) -> dict[str, float]:
    """Per series, z-score alert incidents (ADR-073's merge) at the given thresholds."""
    out = {}
    for path in sorted(scores_dir.glob("*.parquet")):
        if path.name.endswith(".dropped.parquet") or path.stem not in thresholds:
            continue
        tau = float(thresholds[path.stem]["threshold"])
        units = baseline_units(read_table(path), tau)
        out[f"alerts:{path.stem}"] = float(len(episodes(units, t0_ms, SLIDE_MS)))
    return out


def _finite(v) -> bool:
    return v is not None and not (isinstance(v, float) and math.isnan(v))


@dataclass
class Comparison:
    quantity: str
    n_1x: int
    n_fast: int
    mean_1x: float
    mean_fast: float
    sd_1x: float
    sd_fast: float
    difference: float
    margin: float
    p_lower: float
    p_upper: float
    equivalent: bool


def tost(slow: list[float], fast: list[float], margin: float, alpha: float = ALPHA):
    """Welch TOST on mean(fast) - mean(slow) against (-margin, margin).

    Returns (difference, p for H0: diff <= -margin, p for H0: diff >= margin, equivalent).
    """
    from scipy.stats import t as student_t

    diff = statistics.fmean(fast) - statistics.fmean(slow)
    v1 = statistics.variance(slow) / len(slow) if len(slow) > 1 else 0.0
    v2 = statistics.variance(fast) / len(fast) if len(fast) > 1 else 0.0
    se = math.sqrt(v1 + v2)
    if se == 0.0:
        inside = abs(diff) <= margin
        return diff, 0.0 if inside else 1.0, 0.0 if inside else 1.0, inside
    terms = [v**2 / (len(g) - 1) for v, g in ((v1, slow), (v2, fast)) if len(g) > 1 and v > 0]
    df = (v1 + v2) ** 2 / sum(terms)
    p_lower = float(student_t.sf((diff + margin) / se, df))
    p_upper = float(student_t.cdf((diff - margin) / se, df))
    return diff, p_lower, p_upper, bool(max(p_lower, p_upper) < alpha)


def margin_for(quantity: str, slow: list[float]) -> float:
    """Two between-repeat SDs at 1x, floored by the quantity's kind (amended 2026-11-09).

    Without a floor a quantity with no spread at 1x had a margin of 0, so a single unit of
    scheduling noise at 20x failed it. A fraction (completeness_mean is a mean ratio in [0, 1])
    is floored at one percentage point, a count at one. The watermark lag keeps no floor: it
    is the quantity a real difference between the speeds would move first.
    """
    spread = 2.0 * statistics.stdev(slow) if len(slow) > 1 else 0.0
    if quantity.startswith("fraction_") or quantity in FRACTION_QUANTITIES:
        return max(spread, FRACTION_FLOOR)
    if quantity.startswith("alerts:") or quantity in COUNT_QUANTITIES:
        return max(spread, COUNT_FLOOR)
    return spread


def compare(slow_runs: list[dict[str, float]], fast_runs: list[dict[str, float]]):
    """Every quantity either speed reported; a disposition one run never produced counts as
    a fraction of zero there, any other missing value is left out of that group."""
    keys = sorted({k for r in slow_runs + fast_runs for k in r})
    out = []
    for key in keys:

        def values(runs, key=key):
            default = 0.0 if key.startswith("fraction_") else math.nan
            return [v for v in (r.get(key, default) for r in runs) if not math.isnan(v)]

        slow, fast = values(slow_runs), values(fast_runs)
        if not slow or not fast:
            continue
        margin = margin_for(key, slow)
        diff, p_lo, p_hi, ok = tost(slow, fast, margin)
        out.append(
            Comparison(
                quantity=key,
                n_1x=len(slow),
                n_fast=len(fast),
                mean_1x=statistics.fmean(slow),
                mean_fast=statistics.fmean(fast),
                sd_1x=statistics.stdev(slow) if len(slow) > 1 else 0.0,
                sd_fast=statistics.stdev(fast) if len(fast) > 1 else 0.0,
                difference=diff,
                margin=margin,
                p_lower=p_lo,
                p_upper=p_hi,
                equivalent=ok,
            )
        )
    return out


def as_rows(condition: str, comparisons: list[Comparison]) -> list[dict]:
    return [{"condition": condition, **asdict(c)} for c in comparisons]
