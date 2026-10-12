"""Per-series metrics for one (run, detector, mitigation), and the statistics over series.

Definitions are in `experiments/pifa/METRICS.md`; this module is their implementation and
the two must agree. Everything is computed on event-time **offsets** from each run's
`t0_ms`, because every run anchors its own event time (ADR-065).

Evaluation-only inputs -- anomaly labels and fault ground truth -- are read here and nowhere
on the detector side.
"""

from __future__ import annotations

import math
import statistics
from dataclasses import asdict, dataclass, field

import numpy as np

from vigil.evaluation.metrics import auc_pr
from vigil.pifa.alerting import AlertUnit


@dataclass
class SeriesContext:
    """What evaluation needs to know about one series in one run, all as offsets."""

    series_id: str
    t0_ms: int
    interval_ms: int
    points: int
    anomalies: list[tuple[int, int]]  # [start, end] offsets, inclusive end
    fault_offsets: list[int] = field(default_factory=list)  # event times touched by a fault
    vus_window: int = 125


@dataclass
class SeriesMetrics:
    series_id: str
    anomalies: int
    alert_episodes: int
    false_alarm_episodes: int
    pipeline_false_alarms: int | None
    detected: int
    pipeline_missed: int | None
    pipeline_missed_inside_faults: int | None
    pipeline_missed_outside_faults: int | None
    pipeline_recovered: int | None
    suppressed_true_anomalies: int
    retractions: int
    unsettled: int
    version_flaps: int
    episode_flaps: int
    time_to_first_alert_ms: float | None  # median over detected anomalies
    time_to_confirmed_alert_ms: float | None
    point_precision: float | None
    point_recall: float | None
    auc_pr: float | None
    vus_pr: float | None

    def as_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class Episode:
    start: int
    end: int
    first_raised: int | None
    first_confirmed: int | None


def _offset(value: int | None, t0: int) -> int | None:
    return None if value is None else value - t0


def episodes(units: list[AlertUnit], t0: int, gap_ms: int, *, confirmed_only: bool = True):
    """Merge alerting windows into incidents: overlapping or within `gap_ms` of each other.
    An operator is paged once per incident, so incidents are what get counted (ADR-016)."""
    chosen = sorted(
        (u for u in units if u.confirmed or not confirmed_only), key=lambda u: u.start_ms
    )
    out: list[Episode] = []
    for u in chosen:
        s, e = u.start_ms - t0, u.end_ms - t0
        raised = _offset(u.raised_event_ms, t0)
        confirmed = _offset(u.confirmed_event_ms, t0)
        if out and s <= out[-1].end + gap_ms:
            last = out[-1]
            out[-1] = Episode(
                last.start,
                max(last.end, e),
                _min(last.first_raised, raised),
                _min(last.first_confirmed, confirmed),
            )
        else:
            out.append(Episode(s, e, raised, confirmed))
    return out


def _min(a, b):
    if a is None:
        return b
    if b is None:
        return a
    return min(a, b)


def _overlaps(a0: int, a1: int, b0: int, b1: int) -> bool:
    return a0 <= b1 and b0 <= a1


def episode_flaps(eps: list[Episode], flap_ms: int) -> int:
    """Incidents that re-opened soon after closing. Incidents are already merged across gaps
    up to one slide, so these are ones that closed and a new one began within `flap_ms`."""
    return sum(1 for a, b in zip(eps, eps[1:], strict=False) if b.start - a.end <= flap_ms)


def point_scores(scored: list[tuple[dict, float]], ctx: SeriesContext) -> np.ndarray:
    """Each point's score: the largest over the windows (or points) covering it, using each
    window's last version -- its final opinion. Uncovered points take the series' lowest."""
    last: dict[tuple[str, int, int], tuple[int, float]] = {}
    for row, score in scored:
        key = (row["channel"], row["start_ms"], row["end_ms"])
        if key not in last or row["arrival_index"] >= last[key][0]:
            last[key] = (row["arrival_index"], score)
    out = np.full(ctx.points, -np.inf)
    for (_, start, end), (_, score) in last.items():
        lo = max(0, (start - ctx.t0_ms) // ctx.interval_ms)
        hi = min(ctx.points, max(lo + 1, (end - ctx.t0_ms) // ctx.interval_ms))
        if lo < ctx.points:
            out[lo:hi] = np.maximum(out[lo:hi], score)
    finite = out[np.isfinite(out)]
    out[~np.isfinite(out)] = finite.min() if finite.size else 0.0
    return out


def point_labels(ctx: SeriesContext) -> np.ndarray:
    labels = np.zeros(ctx.points, dtype=np.int8)
    for s, e in ctx.anomalies:
        labels[max(0, s // ctx.interval_ms) : min(ctx.points, e // ctx.interval_ms + 1)] = 1
    return labels


def evaluate_series(
    units: list[AlertUnit],
    scored: list[tuple[dict, float]],
    ctx: SeriesContext,
    *,
    reference_units: list[AlertUnit] | None,
    reference_t0_ms: int | None,
    suppressed: list[tuple[int, int]],
    tolerance_ms: int,
    gap_ms: int,
    window_ms: int,
) -> SeriesMetrics:
    from vigil.pifa.vendor.tsb_ad_vus import vus_pr

    t0 = ctx.t0_ms
    eps = episodes(units, t0, gap_ms)
    early = episodes(units, t0, gap_ms, confirmed_only=False)
    padded = [(s - tolerance_ms, e + tolerance_ms) for s, e in ctx.anomalies]
    false_eps = [ep for ep in eps if not any(_overlaps(ep.start, ep.end, a, b) for a, b in padded)]

    detected, first_delays, confirmed_delays = set(), [], []
    for i, (s, e) in enumerate(ctx.anomalies):
        hit = [ep for ep in eps if _overlaps(ep.start, ep.end, s - tolerance_ms, e + tolerance_ms)]
        any_hit = [
            ep for ep in early if _overlaps(ep.start, ep.end, s - tolerance_ms, e + tolerance_ms)
        ]
        if hit:
            detected.add(i)
            times = [ep.first_confirmed for ep in hit if ep.first_confirmed is not None]
            if times:
                confirmed_delays.append(min(times) - s)
        if any_hit:
            times = [ep.first_raised for ep in any_hit if ep.first_raised is not None]
            if times:
                first_delays.append(min(times) - s)

    pi_fa = pi_missed = inside = outside = recovered = None
    if reference_units is not None and reference_t0_ms is not None:
        ref_eps = episodes(reference_units, reference_t0_ms, gap_ms)
        pi_fa = sum(
            1
            for ep in false_eps
            if not any(
                _overlaps(ep.start, ep.end, r.start - tolerance_ms, r.end + tolerance_ms)
                for r in ref_eps
            )
        )
        ref_detected = {
            i
            for i, (s, e) in enumerate(ctx.anomalies)
            if any(_overlaps(r.start, r.end, s - tolerance_ms, e + tolerance_ms) for r in ref_eps)
        }
        missed = ref_detected - detected
        recovered = len(detected - ref_detected)
        faulted = sorted(ctx.fault_offsets)
        inside = outside = 0
        for i in missed:
            s, e = ctx.anomalies[i]
            lo, hi = s - window_ms, e + window_ms
            j = np.searchsorted(faulted, lo)
            if j < len(faulted) and faulted[j] <= hi:
                inside += 1
            else:
                outside += 1
        pi_missed = len(missed)

    suppressed_true = 0
    for i, (s, e) in enumerate(ctx.anomalies):
        if i in detected:
            continue
        if any(
            _overlaps(a - t0, b - t0, s - tolerance_ms, e + tolerance_ms) for a, b in suppressed
        ):
            suppressed_true += 1

    labels = point_labels(ctx)
    precision = recall = ap = vus = None
    predicted = np.zeros(ctx.points, dtype=bool)
    for ep in eps:
        predicted[
            max(0, ep.start // ctx.interval_ms) : min(ctx.points, ep.end // ctx.interval_ms)
        ] = True
    if predicted.any():
        precision = float(labels[predicted].mean())
    if labels.any():
        recall = float(predicted[labels.astype(bool)].mean())
        if scored:
            pts = point_scores(scored, ctx)
            ap = float(auc_pr(pts, labels))
            vus = vus_pr(labels, pts, ctx.vus_window)

    return SeriesMetrics(
        series_id=ctx.series_id,
        anomalies=len(ctx.anomalies),
        alert_episodes=len(eps),
        false_alarm_episodes=len(false_eps),
        pipeline_false_alarms=pi_fa,
        detected=len(detected),
        pipeline_missed=pi_missed,
        pipeline_missed_inside_faults=inside,
        pipeline_missed_outside_faults=outside,
        pipeline_recovered=recovered,
        suppressed_true_anomalies=suppressed_true,
        retractions=sum(u.retracted for u in units),
        unsettled=sum(u.unsettled for u in units),
        version_flaps=sum(u.flaps for u in units),
        episode_flaps=episode_flaps(eps, window_ms),
        time_to_first_alert_ms=statistics.median(first_delays) if first_delays else None,
        time_to_confirmed_alert_ms=statistics.median(confirmed_delays)
        if confirmed_delays
        else None,
        point_precision=precision,
        point_recall=recall,
        auc_pr=ap,
        vus_pr=vus,
    )


# -- statistics over series -------------------------------------------------------------


def bootstrap_ci(values: list[float], *, reps: int = 2_000, seed: int = 0, alpha: float = 0.05):
    """Percentile bootstrap interval for the mean, resampling series."""
    clean = np.asarray([v for v in values if v is not None and not math.isnan(v)], dtype=float)
    if clean.size == 0:
        return (math.nan, math.nan, math.nan)
    rng = np.random.default_rng(seed)
    means = clean[rng.integers(0, clean.size, size=(reps, clean.size))].mean(axis=1)
    return (
        float(clean.mean()),
        float(np.quantile(means, alpha / 2)),
        float(np.quantile(means, 1 - alpha / 2)),
    )


def paired_test(a: list[float], b: list[float], *, reps: int = 10_000, seed: int = 0):
    """Paired sign-flip permutation test on per-series differences a - b.

    Returns (mean difference, two-sided p, bootstrap 95 % interval of the mean difference).
    Series where either value is missing are dropped from the pair.
    """
    pairs = [
        (x, y)
        for x, y in zip(a, b, strict=True)
        if x is not None and y is not None and not math.isnan(x) and not math.isnan(y)
    ]
    if not pairs:
        return (math.nan, math.nan, (math.nan, math.nan))
    d = np.asarray([x - y for x, y in pairs], dtype=float)
    observed = abs(d.mean())
    rng = np.random.default_rng(seed)
    signs = rng.choice((-1.0, 1.0), size=(reps, d.size))
    p = float((np.abs((signs * d).mean(axis=1)) >= observed - 1e-12).mean())
    _, lo, hi = bootstrap_ci(list(d), seed=seed)
    return (float(d.mean()), p, (lo, hi))
