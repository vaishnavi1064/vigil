"""From scored units to alerts: when each window alerted, whether it was confirmed, and how
often it changed its mind.

Baselines act on a score the moment it is available: a window alerts when a version clears the
threshold and the mitigation has not suppressed it, and every later version can turn it off or
on again -- which, under allowed lateness, is flapping. CAAS raises provisional alerts and
settles them (`vigil.caas.alerts`). Both end up as `AlertUnit`s, one per alerting window (or
point), carrying the event-time frontier at which the alert was first raised and at which it
became trustworthy. For a baseline those are the same moment; for CAAS a provisional alert is
raised first and confirmed later.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass

from vigil.caas.alerts import decide
from vigil.caas.config import CAASConfig


@dataclass(frozen=True)
class AlertUnit:
    series_id: str
    channel: str
    start_ms: int
    end_ms: int
    raised_event_ms: int | None
    confirmed_event_ms: int | None  # None if never confirmed
    retracted: bool  # raised, then withdrawn (CAAS retract, or a baseline revision turning it off)
    unsettled: bool  # CAAS provisional still open when the stream ended
    flaps: int  # off -> on transitions after the first, within this window's versions

    @property
    def confirmed(self) -> bool:
        return self.confirmed_event_ms is not None


def _clears(row: dict, tau: float) -> bool:
    score = row.get("score")
    return (
        score is not None and not (isinstance(score, float) and math.isnan(score)) and score >= tau
    )


def baseline_units(rows: list[dict], tau: float) -> list[AlertUnit]:
    """Alert state per window (or point) across its versions; suppressed versions never alert."""
    groups: dict[tuple[str, int, int], list[dict]] = defaultdict(list)
    for r in rows:
        if r.get("kind") == "expire":
            continue
        groups[(r["channel"], r["start_ms"], r["end_ms"])].append(r)
    out = []
    for (channel, start, end), versions in groups.items():
        versions.sort(key=lambda r: r["arrival_index"])
        on = False
        raised = None
        turned_on = 0
        for v in versions:
            now = _clears(v, tau) and not v.get("suppressed")
            if now and not on:
                turned_on += 1
                if raised is None:
                    raised = v.get("decision_event_ms")
            on = now
        if raised is None:
            continue
        out.append(
            AlertUnit(
                series_id=versions[0]["series_id"],
                channel=channel,
                start_ms=start,
                end_ms=end,
                raised_event_ms=raised,
                confirmed_event_ms=raised,
                retracted=not on,
                unsettled=False,
                flaps=max(0, turned_on - 1),
            )
        )
    return out


def _points(rows: list[dict]) -> bool:
    return bool(rows) and rows[0].get("unit") == "point"


def caas_units(rows: list[dict], tau: float, config: CAASConfig) -> list[AlertUnit]:
    if _points(rows):
        from vigil.caas.points import decide_points

        events = decide_points(rows, tau, config)
    else:
        events = decide(rows, tau, config)
    by_window: dict[tuple[str, int], list] = defaultdict(list)
    for e in events:
        by_window[(e.channel, e.start_ms)].append(e)
    out = []
    for (channel, start), es in by_window.items():
        kinds = [e.event for e in es]
        raised = es[0].decision_event_ms
        confirmed = next((e.decision_event_ms for e in es if e.event in ("alert", "confirm")), None)
        out.append(
            AlertUnit(
                series_id=es[0].series_id,
                channel=channel,
                start_ms=start,
                end_ms=es[0].end_ms,
                raised_event_ms=raised,
                confirmed_event_ms=confirmed,
                retracted="retract" in kinds,
                unsettled=kinds == ["provisional"],
                flaps=0,
            )
        )
    return out


def suppressed_spans(rows: list[dict], tau: float) -> list[tuple[int, int]]:
    """Units whose score cleared the threshold but which the mitigation suppressed."""
    return [
        (r["start_ms"], r["end_ms"])
        for r in rows
        if r.get("kind") != "expire" and r.get("suppressed") and _clears(r, tau)
    ]


def effective_scores(rows: list[dict], config: CAASConfig | None) -> list[tuple[dict, float]]:
    """Each unit's score as the threshold-free metrics should see it: CAAS's adaptive
    threshold divides the score by its own scale factor; everything else is the raw score."""
    from vigil.caas.alerts import uncertainty

    if config is not None and _points(rows):
        return _effective_point_scores(rows, config)
    out = []
    for r in rows:
        if r.get("kind") == "expire":
            continue
        score = r.get("score")
        if score is None or (isinstance(score, float) and math.isnan(score)):
            continue
        if config is not None and config.adaptive:
            score = score / (1.0 + config.kappa * uncertainty(r, config))
        out.append((r, float(score)))
    return out


def _effective_point_scores(rows: list[dict], config: CAASConfig) -> list[tuple[dict, float]]:
    """Point-level CAAS: each unit's decided version is its settle version with P1 on and its
    arrive version with P1 off, so only those versions are offered to the point scores, which
    keep each unit's last; P2's scale is divided out as for windows."""
    from vigil.caas.points import point_uncertainty

    decided = "settle" if config.point_provisional else "arrive"
    out = []
    for r in rows:
        if r.get("kind") != decided:
            continue
        score = r.get("score")
        if score is None or (isinstance(score, float) and math.isnan(score)):
            continue
        if config.point_trailing:
            score = score / (1.0 + config.kappa * point_uncertainty(r, config))
        out.append((r, float(score)))
    return out
