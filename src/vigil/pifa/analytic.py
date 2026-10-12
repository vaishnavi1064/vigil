"""A simulation harness for checking analytical claims about duplicates and the z-score.

No pipeline: synthetic series, duplicates injected directly into the sample sequence, and the
platform's own z-score (`vigil.detectors.zscore`) on point-indexed sliding windows. For each
setting it measures, by Monte Carlo over seeds:

  * how far the detector's reference mean and standard deviation move from a clean run's,
  * the null false-alarm probability per window at a threshold (no anomaly present),
  * the detection probability for a level shift of known size and position,
  * the spread of the window mean-term statistic under the null, which is what any bound on
    duplicate-induced score inflation would be about.

It exists to validate a bound once one is derived, not to make one: its outputs are tables and
plots, and nothing it produces is written into the docs as a claim.

Duplicate placement, two shapes:
  `scatter` -- each chosen sample repeated once, immediately after itself (a producer retry);
  `burst`   -- contiguous spans re-sent after themselves (a replay after a crash).
"""

from __future__ import annotations

import math
import random
from dataclasses import asdict, dataclass

import numpy as np

from vigil.detectors.zscore import RollingZScoreDetector
from vigil.windows import Window


@dataclass(frozen=True)
class Setting:
    noise: str  # gaussian | ar1
    phi: float
    duplicate_rate: float
    placement: str  # scatter | burst
    shift_sigma: float
    window: int = 30
    slide: int = 10
    points: int = 3_000
    threshold: float = 8.0
    burst_len: int = 20


@dataclass
class Outcome:
    setting: Setting
    trials: int
    reference_mean_shift: float  # mean over trials of (dup run - clean run), in sigma
    reference_sd_ratio: float  # mean over trials of dup sd / clean sd
    null_false_alarm_rate: float  # alarmed windows / scored windows, no anomaly
    null_mean_z_sd: float  # sd of the mean-term statistic over null windows
    detection_rate: float  # trials where a window overlapping the shift alarmed

    def as_row(self) -> dict:
        return asdict(self.setting) | {k: v for k, v in asdict(self).items() if k != "setting"}


def noise(setting: Setting, rng: np.random.Generator) -> np.ndarray:
    eps = rng.normal(0.0, 1.0, setting.points)
    if setting.noise == "gaussian" or setting.phi == 0.0:
        return eps
    # Innovation scaled by sqrt(1 - phi^2) so the stationary variance stays 1 (ADR-014).
    x = np.empty(setting.points)
    x[0] = eps[0]
    scale = math.sqrt(1.0 - setting.phi**2)
    for i in range(1, setting.points):
        x[i] = setting.phi * x[i - 1] + scale * eps[i]
    return x


def with_duplicates(
    values: np.ndarray, setting: Setting, rng: random.Random
) -> tuple[np.ndarray, np.ndarray]:
    """Insert duplicates at exactly round(rate * n) samples (scatter) or as bursts covering
    that many samples (burst). Returns the longer sequence the detector would receive and, for
    each of its samples, the index of the original sample it is a copy of."""
    n = len(values)
    k = int(round(setting.duplicate_rate * n))
    if k == 0:
        return values.copy(), np.arange(n)
    if setting.placement == "scatter":
        chosen = set(rng.sample(range(n), k))
        origin = []
        for i in range(n):
            origin.append(i)
            if i in chosen:
                origin.append(i)
    elif setting.placement == "burst":
        # Spans are drawn from non-overlapping slots, so the duplicated count is exact to a
        # whole span: round(k / burst_len) spans of burst_len samples.
        length = setting.burst_len
        spans = max(1, int(round(k / length)))
        starts = sorted(slot * length for slot in rng.sample(range(n // length), spans))
        origin = []
        cursor = 0
        for s in starts:
            origin.extend(range(cursor, s + length))
            origin.extend(range(s, s + length))  # the span, re-sent
            cursor = s + length
        origin.extend(range(cursor, n))
    else:
        raise ValueError(f"unknown placement {setting.placement!r}")
    origin = np.asarray(origin)
    return values[origin], origin


def _windows(values: np.ndarray, window: int, slide: int) -> list[tuple[int, Window]]:
    out = []
    for start in range(0, len(values) - window + 1, slide):
        chunk = values[start : start + window]
        out.append(
            (
                start,
                Window(
                    channel="sim",
                    start_ms=start,
                    end_ms=start + window,
                    values=tuple(float(v) for v in chunk),
                    event_ts_ms=tuple(range(start, start + window)),
                ),
            )
        )
    return out


def _run(values: np.ndarray, setting: Setting):
    det = RollingZScoreDetector()
    scores = []
    mean_z = []
    for start, w in _windows(values, setting.window, setting.slide):
        result = det.score(w)
        det.observe(w)
        if result is not None:
            scores.append((start, result.score))
            mean_z.append(result.detail["mean_z"])
    ref = det._reference["sim"]
    return scores, mean_z, ref.mean, ref.stddev


def simulate(setting: Setting, trials: int, seed: int = 0) -> Outcome:
    mean_shift, sd_ratio, alarms, scored, null_mz, detected = [], [], 0, 0, [], 0
    shift_at = setting.points * 3 // 4
    shift_len = setting.window
    for t in range(trials):
        rng = np.random.default_rng(seed * 100_003 + t)
        base = noise(setting, rng)
        dup_rng = random.Random(f"analytic:{seed}:{t}")
        clean_scores, _, clean_mean, clean_sd = _run(base, setting)
        null, _ = with_duplicates(base, setting, dup_rng)
        null_scores, mz, dup_mean, dup_sd = _run(null, setting)
        mean_shift.append(dup_mean - clean_mean)
        sd_ratio.append(dup_sd / clean_sd if clean_sd else math.nan)
        alarms += sum(s >= setting.threshold for _, s in null_scores)
        scored += len(null_scores)
        null_mz.extend(mz)
        if setting.shift_sigma:
            shifted = base.copy()
            shifted[shift_at : shift_at + shift_len] += setting.shift_sigma
            faulted, origin = with_duplicates(
                shifted, setting, random.Random(f"analytic:{seed}:{t}")
            )
            fs, _, _, _ = _run(faulted, setting)
            # A window detects the shift if any of its samples is a copy of a shifted one.
            in_shift = (origin >= shift_at) & (origin < shift_at + shift_len)
            hits = [
                s >= setting.threshold
                for start, s in fs
                if in_shift[start : start + setting.window].any()
            ]
            if any(hits):
                detected += 1
        del clean_scores
    return Outcome(
        setting=setting,
        trials=trials,
        reference_mean_shift=float(np.mean(mean_shift)),
        reference_sd_ratio=float(np.nanmean(sd_ratio)),
        null_false_alarm_rate=alarms / scored if scored else math.nan,
        null_mean_z_sd=float(np.std(null_mz)) if null_mz else math.nan,
        detection_rate=detected / trials if setting.shift_sigma else math.nan,
    )
