"""Point-level CAAS (ADR-081): the path a RAW detector takes under `caas`.

Every forwarded reading is scored twice. Its `arrive` version is scored when it is delivered;
its `settle` version when the pipeline's watermark has passed its event time by the horizon
(`vigil.pifa.settle`), against a state folded in event-time order. Three components, each
behind its own switch:

  * **P1 `point_provisional`** -- an `arrive` version that clears its threshold raises a
    `provisional` alert; the first `settle` version confirms or retracts it, or raises an
    `alert` if nothing was provisional and it clears. Off, each reading is decided at its
    first `arrive` version alone.
  * **P2 `point_trailing`** -- each version's threshold is tau * (1 + kappa * u), with
    u = w_missing * (1 - trailing completeness): the share of the last W cadence slots before
    the reading that no delivered reading filled. The cadence is the median spacing of the
    channel's first delivered event times. A complete span leaves tau unchanged.
  * **P3 `point_protect`** -- a reading the live signals mark as a copy never folds, and
    `arrive` versions are scored against the settled state, so nothing folds out of event
    order. Off, `arrive` versions are scored against a live state folded at arrival with
    every copy, exactly as under `none`.

P1 and P2 are decisions over the scored versions, so settings differing only there share one
scoring run. The path reads only live fields of the delivered stream; nothing here opens
labels or fault ground truth.
"""

from __future__ import annotations

import bisect
import copy
import math
import statistics
from collections import defaultdict

from vigil.caas.alerts import AlertEvent
from vigil.caas.config import CAASConfig
from vigil.pifa.inputs import FORWARDED
from vigil.pifa.scoring.runner import SeriesData, _point_row, observation_of
from vigil.pifa.settle import EventOrderSettler, settled_row

POINT_KINDS = frozenset({"arrive", "settle"})


class TrailingCompleteness:
    """Per channel: how much of the last W expected readings before a point was delivered.

    Learned from delivered (forwarded) event times only. The cadence is the median spacing
    between consecutive distinct event times among the first `warmup` distinct ones, sorted;
    until it is known, every span counts as complete.
    """

    def __init__(self, *, span: int, warmup: int) -> None:
        self.span = span
        self.warmup = warmup
        self._seen: dict[str, list[int]] = defaultdict(list)  # sorted distinct event times
        self._first: dict[str, list[int]] = defaultdict(list)  # warm-up, arrival order
        self._cadence: dict[str, float] = {}

    def observe(self, channel: str, ts: int) -> None:
        seen = self._seen[channel]
        i = bisect.bisect_left(seen, ts)
        if i < len(seen) and seen[i] == ts:
            return
        seen.insert(i, ts)
        if channel in self._cadence:
            return
        first = self._first[channel]
        first.append(ts)
        if len(first) >= self.warmup:
            ordered = sorted(first)
            gaps = [b - a for a, b in zip(ordered, ordered[1:], strict=False) if b > a]
            if gaps:
                self._cadence[channel] = float(statistics.median(gaps))
            del self._first[channel]

    def measure(self, channel: str, ts: int) -> tuple[int, int, float]:
        """(expected, present, completeness) over [ts - W * cadence, ts), as delivered now."""
        cadence = self._cadence.get(channel)
        seen = self._seen.get(channel)
        if not cadence or not seen:
            return 0, 0, 1.0
        expected = min(self.span, int((ts - seen[0]) // cadence))
        if expected <= 0:
            return 0, 0, 1.0
        lo = ts - self.span * cadence
        present = bisect.bisect_left(seen, ts) - bisect.bisect_left(seen, lo)
        return expected, present, min(1.0, present / expected)


def score_points(detector, data: SeriesData, config: CAASConfig) -> list[dict]:
    """Every forwarded reading's `arrive` version, and its `settle` version once its slot
    settles, in the order the decisions became possible."""
    settler = EventOrderSettler(
        detector, horizon_ms=config.horizon_ms, fold_copies=not config.point_protect
    )
    # Without protection, arrivals are scored against a second state folded as they arrive,
    # which is what `none` does; the settled state is kept apart either way.
    live = None if config.point_protect else copy.deepcopy(detector)
    trailing = TrailingCompleteness(
        span=config.point_trailing_n, warmup=config.point_cadence_warmup
    )
    rows: list[dict] = []
    for r in data.readings:
        if r["disposition"] in FORWARDED:
            trailing.observe(r["channel"], r["event_time_ms"])
            observation = observation_of(r)
            if live is None:
                score = settler.detector.score(observation)
            else:
                score = live.score(observation)
                live.update(observation)
            rows.append(_version(_point_row(r, score), r, "arrive", trailing))
            settler.hold(r)
        for held, score in settler.advance(r):
            rows.append(_version(settled_row(held, score, at=r), held, "settle", trailing))
    return rows


def _version(row: dict, reading: dict, kind: str, trailing: TrailingCompleteness) -> dict:
    expected, present, completeness = trailing.measure(reading["channel"], reading["event_time_ms"])
    return row | {
        "kind": kind,
        "revision": 0 if kind == "arrive" else 1,
        "seq": reading["seq"],
        "reading_arrival_index": reading["arrival_index"],
        "point_expected": expected,
        "point_present": present,
        "point_completeness": completeness,
    }


def point_uncertainty(row: dict, config: CAASConfig) -> float:
    completeness = row.get("point_completeness")
    if completeness is None or (isinstance(completeness, float) and math.isnan(completeness)):
        return 0.0
    return config.w_missing * max(0.0, 1.0 - float(completeness))


def point_threshold(tau: float, row: dict, config: CAASConfig) -> float:
    if not config.point_trailing:
        return tau
    return tau * (1.0 + config.kappa * point_uncertainty(row, config))


def _clears(row: dict, threshold: float) -> bool:
    score = row.get("score")
    return score is not None and not math.isnan(score) and score >= threshold


def decide_points(rows: list[dict], tau: float, config: CAASConfig) -> list[AlertEvent]:
    """P1 and P2 over one series' point versions. A unit is a (channel, event time): copies
    of a reading join its unit, and the first `settle` version decides it."""
    stale = {str(r.get("kind")) for r in rows} - POINT_KINDS
    if stale:
        first = rows[0]
        raise ValueError(
            "point rows without arrive/settle versions reached point-level CAAS: series "
            f"{first.get('series_id')!r}, kinds {sorted(stale)}; they were scored before "
            "ADR-081 and must be re-scored"
        )
    units: dict[tuple[str, int], list[dict]] = defaultdict(list)
    for row in sorted(rows, key=lambda r: (r["arrival_index"], r["kind"] == "settle")):
        units[(row["channel"], row["start_ms"])].append(row)
    events: list[AlertEvent] = []
    for versions in units.values():
        events.extend(_decide_unit(versions, tau, config))
    events.sort(key=lambda e: (e.arrival_index, e.channel, e.start_ms))
    return events


def _decide_unit(versions: list[dict], tau: float, config: CAASConfig) -> list[AlertEvent]:
    if not config.point_provisional:
        first = next((v for v in versions if v["kind"] == "arrive"), versions[0])
        threshold = point_threshold(tau, first, config)
        return [_event(first, "alert", threshold)] if _clears(first, threshold) else []
    provisional = False
    out: list[AlertEvent] = []
    for v in versions:
        threshold = point_threshold(tau, v, config)
        fires = _clears(v, threshold)
        if v["kind"] == "settle":
            if provisional:
                out.append(_event(v, "confirm" if fires else "retract", threshold))
            elif fires:
                out.append(_event(v, "alert", threshold))
            return out
        if fires and not provisional:
            out.append(_event(v, "provisional", threshold))
            provisional = True
    return out  # never settled: a provisional stays open and is counted as unsettled


def _event(row: dict, kind: str, threshold: float) -> AlertEvent:
    score = row.get("score")
    completeness = row.get("point_completeness")
    return AlertEvent(
        series_id=row["series_id"],
        channel=row["channel"],
        start_ms=row["start_ms"],
        end_ms=row["end_ms"],
        event=kind,
        decision_event_ms=row.get("decision_event_ms"),
        arrival_index=row["arrival_index"],
        score=math.nan if score is None else float(score),
        threshold=threshold,
        completeness=math.nan if completeness is None else float(completeness),
        revision=int(row.get("revision") or 0),
    )
