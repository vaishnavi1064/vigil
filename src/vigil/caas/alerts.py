"""CAAS components 1 and 2: which alerts are raised, when, and how sure they are.

Input: one series' scored window versions from `vigil.caas.scoring` -- each window's on-time
firing, its revisions, and its `expire` marker -- and the series' base threshold, calibrated
on the clean reference run (ADR-067). Output: alert events, each stamped with the
event-time frontier at which it could have been raised, so detection delay is measurable.

Per window, in arrival order:

  * **component 2** -- every version is judged against tau_eff = tau * (1 + kappa * u), where
    the uncertainty u grows with the version's missing fraction, duplicate fraction and late
    fraction (`CAASConfig`). A complete, clean window has u = 0 and is judged against tau.
  * **component 1** -- a version that clears its threshold while the window is incomplete or
    duplicate-suspect raises a `provisional` alert. The version that completes the window
    settles it: `confirm` if that version clears its threshold, `retract` if not. If the
    window never completes, the decision is taken when its horizon runs out (`expire`),
    against the last version; if the stream ends first, the alert stays provisional and is
    counted as unsettled. A window complete at its first firing raises an `alert` at once.

With component 1 off every window is decided once, at its first firing, and revisions are
ignored -- which, with component 2 also off, is plain threshold alerting on the reader-side
windows: the `reader-windows` baseline.

CAAS v2 (ADR-079), both off by default: with **A** the wait reads the cadence completeness
(`completeness_cadence`), so a window a source stall cut short is provisional until it
completes; the threshold never reads it, so A cannot raise tau. With **C** the late term of u
applies only while the version is incomplete, so a window the backlog completed is judged
against the base threshold.

Every decision uses only the versions that had arrived by then, so the process is causal.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import asdict, dataclass

from vigil.caas.config import CAASConfig


@dataclass(frozen=True)
class AlertEvent:
    series_id: str
    channel: str
    start_ms: int
    end_ms: int
    event: str  # alert | provisional | confirm | retract
    decision_event_ms: int | None
    arrival_index: int
    score: float
    threshold: float
    completeness: float
    revision: int

    def as_dict(self) -> dict:
        return asdict(self)


def _number(row: dict, key: str, default: float = 0.0) -> float:
    value = row.get(key)
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return default
    return float(value)


def uncertainty(row: dict, config: CAASConfig) -> float:
    # The reconciled completeness, never the cadence one: A only makes CAAS wait (ADR-079).
    completeness = _number(row, "completeness", 1.0)
    observed = max(_number(row, "observed", 1.0), 1.0)
    expected = max(_number(row, "expected", 1.0), 1.0)
    late = config.w_late * _number(row, "late_in_span") / expected
    if config.late_penalty_only_incomplete and is_complete(row, config):
        late = 0.0
    return (
        config.w_missing * max(0.0, 1.0 - completeness)
        + config.w_duplicate * _number(row, "duplicate_suspects") / observed
        + late
    )


def effective_threshold(tau: float, row: dict, config: CAASConfig) -> float:
    if not config.adaptive:
        return tau
    return tau * (1.0 + config.kappa * uncertainty(row, config))


def wait_completeness(row: dict, config: CAASConfig) -> float:
    """The completeness the wait reads: the cadence one with A on, the reconciled one without."""
    if not config.expected_from_cadence:
        return _number(row, "completeness", 0.0)
    if "completeness_cadence" not in row:
        raise ValueError(
            "CAAS v2's A reads `completeness_cadence`, and this row was scored without it; "
            "re-score with expected_from_cadence on, or with protection off (ADR-079)"
        )
    return _number(row, "completeness_cadence", 0.0)


def is_complete(row: dict, config: CAASConfig) -> bool:
    return (
        wait_completeness(row, config) >= config.confirm_completeness
        and _number(row, "duplicate_suspects") == 0
    )


# What a window-level scorer emits. Any other kind is a reading scored by a point (RAW)
# detector, which this process has no rule for: `_decide_window` would keep none of its rows
# and report a detector that never alerts -- what the pilot's zscore-point under caas-PAS was.
_WINDOW_KINDS = frozenset({"fire", "revision", "expire"})


def decide(rows: list[dict], tau: float, config: CAASConfig) -> list[AlertEvent]:
    if rows and not any(r.get("kind") in _WINDOW_KINDS for r in rows):
        first = rows[0]
        raise ValueError(
            "point-level rows reached window-level CAAS: series "
            f"{first.get('series_id')!r}, channel {first.get('channel')!r}, {len(rows)} rows of "
            f"kind {sorted({str(r.get('kind')) for r in rows})}"
        )
    windows: dict[tuple[str, int], list[dict]] = defaultdict(list)
    for row in sorted(rows, key=lambda r: (r["arrival_index"], r["kind"] == "expire")):
        windows[(row["channel"], row["start_ms"])].append(row)
    events: list[AlertEvent] = []
    for group in windows.values():
        events.extend(_decide_window(group, tau, config))
    events.sort(key=lambda e: (e.arrival_index, e.channel, e.start_ms))
    return events


def _event(row: dict, kind: str, threshold: float, at: dict | None = None) -> AlertEvent:
    at = at or row
    score = row.get("score")
    return AlertEvent(
        series_id=row["series_id"],
        channel=row["channel"],
        start_ms=row["start_ms"],
        end_ms=row["end_ms"],
        event=kind,
        decision_event_ms=at.get("decision_event_ms"),
        arrival_index=at["arrival_index"],
        score=math.nan if score is None else float(score),
        threshold=threshold,
        completeness=_number(row, "completeness", math.nan),
        revision=int(row.get("revision") or 0),
    )


def _fires(row: dict, threshold: float) -> bool:
    score = row.get("score")
    return score is not None and not math.isnan(score) and score >= threshold


def _decide_window(group: list[dict], tau: float, config: CAASConfig) -> list[AlertEvent]:
    versions = [r for r in group if r["kind"] in ("fire", "revision")]
    expire = next((r for r in group if r["kind"] == "expire"), None)
    out: list[AlertEvent] = []
    if not versions:
        return out
    if not config.provisional:
        first = next((v for v in versions if v["kind"] == "fire"), versions[0])
        threshold = effective_threshold(tau, first, config)
        if _fires(first, threshold):
            out.append(_event(first, "alert", threshold))
        return out
    state = "open"
    for v in versions:
        threshold = effective_threshold(tau, v, config)
        fires = _fires(v, threshold)
        if is_complete(v, config):
            if state == "provisional":
                out.append(_event(v, "confirm" if fires else "retract", threshold))
            elif fires:
                out.append(_event(v, "alert", threshold))
            return out
        if fires and state == "open":
            out.append(_event(v, "provisional", threshold))
            state = "provisional"
    if state == "provisional" and expire is not None:
        # Never completed: settle against the last version, at the moment it could no longer
        # change. A window still open when the stream ended has no such moment; its alert is
        # left provisional, and the metrics count it as unsettled rather than guess.
        last = versions[-1]
        threshold = effective_threshold(tau, last, config)
        out.append(
            _event(last, "confirm" if _fires(last, threshold) else "retract", threshold, at=expire)
        )
    return out
