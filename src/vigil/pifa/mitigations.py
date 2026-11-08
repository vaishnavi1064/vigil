"""Mitigations: what a detector is shown, which units may change its state, and which alerts
survive.

A mitigation wraps any detector and sees only the export's detector-side tables and the live
pipeline-state signals in them -- never ground truth. The baselines (RQ3):

  none            the raw pipeline output: every window the pipeline delivered, as delivered.
  dedup-perfect   drop any reading whose (channel, seq, event time) identity was seen before,
                  remembering every identity forever; then window at the reader.
  dedup-ttl       the same with identities forgotten `ttl_ms` of event time after they were
                  seen, as a deduplicator with bounded state does: a replay older than the TTL
                  gets through.
  dedup-content   for sources without sequence ids: drop a reading whose (channel, value) was
                  seen within `horizon_ms` of event time. It also drops a sensor's legitimate
                  identical readings -- a stuck or quantised sensor -- and the metrics count
                  that (B-8).
  allowed-lateness  window at the reader, fire on time, then keep each window `lateness_ms`
                  past its end and re-score it as a flagged revision whenever a late reading
                  for it arrives (Flink's allowed lateness, reader-side).
  fixed-delay     window at the reader and score each window once, `delay_ms` of event time
                  after its end, with whatever had arrived by then (the industry's
                  "evaluation delay").
  gate            the pipeline's windows, with alerts suppressed on any window the
                  reconciliation signals call incomplete or duplicate-suspect.
  point-reorder   point detectors only: hold each reading until its slot settles on the
                  pipeline's watermark, then score and fold in event-time order (ADR-081).

The reader-side windows use the job's geometry and the pipeline's own watermark (carried on
every delivered reading) as their clock, so "on time" means what it means to the job. They are
built from every reading the pipeline delivered downstream, late ones included -- the
pipeline's per-reading output carries them, as a side output would.

Every scored unit carries `decision_event_ms`: the event-time frontier delivered so far when
its score became available. Detection delay is measured on that clock, so it does not depend
on the replay speed.
"""

from __future__ import annotations

import bisect
import math
from collections import OrderedDict

from vigil.pifa.inputs import FiredWindow, InputLevel
from vigil.pifa.observe import Observation
from vigil.pifa.scoring.runner import SeriesData, score_series
from vigil.pifa.signals import LONG_MIN, PipelineStateTracker

WINDOW_MS = 30_000
SLIDE_MS = 10_000
MIN_POINTS = 8


class Mitigation:
    name = "none"
    allowed: tuple[str, ...] = ()

    def __init__(self, **params) -> None:
        unknown = set(params) - set(self.allowed)
        if unknown:
            raise ValueError(f"{self.name} does not take {sorted(unknown)}")
        self.params = params
        self.dropped: list[dict] = []  # readings removed before scoring, evaluation sidecar

    @property
    def scoring_params(self) -> dict:
        """The parameters that change what is scored, which name the output directory."""
        return self.params

    def scoring_params_for(self, level: InputLevel) -> dict:
        """The same, for a detector at `level`; only CAAS scores points and windows by
        different rules."""
        return self.scoring_params

    def score(self, detector, data: SeriesData, *, settings=None) -> list[dict]:
        rows = self._score(detector, data, settings)
        frontier = _Frontier(data.readings)
        for row in rows:
            row["mitigation"] = self.name
            row["detector"] = detector.name
            row["level"] = str(detector.level)
            row.setdefault("suppressed", False)
            row["decision_event_ms"] = frontier.at(row["arrival_index"])
        return rows

    def _score(self, detector, data, settings):
        return score_series(detector, data, settings=settings)


class _Frontier:
    """The largest event time among readings delivered before a given arrival index."""

    def __init__(self, readings: list[dict]) -> None:
        self.indices: list[int] = []
        self.values: list[int] = []
        best = None
        for r in sorted(readings, key=lambda r: r["arrival_index"]):
            best = r["event_time_ms"] if best is None else max(best, r["event_time_ms"])
            self.indices.append(r["arrival_index"])
            self.values.append(best)

    def at(self, arrival_index: int) -> int | None:
        i = bisect.bisect_right(self.indices, arrival_index) - 1
        return self.values[i] if i >= 0 else None


# -- the gate ----------------------------------------------------------------------------


class ReconciliationGate(Mitigation):
    """Suppress alerts on windows the live signals mark incomplete or duplicate-suspect."""

    name = "gate"
    allowed = ("min_completeness", "max_duplicate_suspects", "during_recovery")

    def _score(self, detector, data, settings):
        rows = score_series(detector, data, settings=settings)
        min_c = float(self.params.get("min_completeness", 1.0))
        max_dup = int(self.params.get("max_duplicate_suspects", 0))
        block_recovery = bool(self.params.get("during_recovery", True))
        for row in rows:
            if row["unit"] == "window":
                completeness = row.get("completeness")
                incomplete = (
                    completeness is not None
                    and not math.isnan(completeness)
                    and completeness < min_c
                )
                duplicates = (row.get("duplicate_suspects") or 0) > max_dup
            else:
                incomplete = bool(row.get("behind_watermark"))
                duplicates = bool(row.get("duplicate_suspect"))
            recovering = block_recovery and bool(row.get("recovery_in_progress"))
            row["suppressed"] = bool(incomplete or duplicates or recovering)
        return rows


# -- reader-side windowing -----------------------------------------------------------------


class _ReaderWindows:
    """Event-time sliding windows at the reader, clocked by the pipeline's watermark.

    `delay_ms` holds every window open that long past its end and fires it once; with
    `lateness_ms` a window fires on time and is then re-fired, as a revision, for each late
    reading that arrives within the lateness. With both zero this is the job's `drop`.
    """

    def __init__(
        self,
        *,
        delay_ms: int = 0,
        lateness_ms: int = 0,
        cadence: tuple[int, float] | None = None,
    ) -> None:
        self.delay_ms = delay_ms
        self.lateness_ms = lateness_ms
        # Only CAAS v2 asks for the cadence completeness (ADR-079); every baseline's rows
        # stay exactly as they were.
        self.cadence = cadence
        self._open: dict[str, OrderedDict[int, list[tuple[int, float]]]] = {}
        self._fired: dict[tuple[str, int], int] = {}  # (channel, start) -> revisions so far
        self._watermark = LONG_MIN
        self.tracker = PipelineStateTracker(cadence=cadence)
        # Windows whose last chance to change has passed, with the reading whose arrival
        # retired them: the moment a confirm/retract decision can no longer wait.
        self.expired: list[dict] = []

    def _starts(self, ts: int) -> range:
        first = ((ts - WINDOW_MS) // SLIDE_MS + 1) * SLIDE_MS
        return range(first, ts + 1, SLIDE_MS)

    def add(self, row: dict) -> list[dict]:
        """Fold one delivered reading in; return the windows its arrival fires."""
        observation = _observation(row)
        self.tracker.on_observation(observation)
        channel, ts = row["channel"], row["event_time_ms"]
        out: list[dict] = []
        if row["watermark_ms"] != LONG_MIN:
            self._watermark = max(self._watermark, row["watermark_ms"])
        windows = self._open.setdefault(channel, OrderedDict())
        for start in self._starts(ts):
            end = start + WINDOW_MS
            key = (channel, start)
            if key in self._fired:
                # Already fired: only a revision within the allowed lateness can take it.
                if self.lateness_ms and self._watermark < end + self.lateness_ms:
                    members = windows.setdefault(start, [])
                    members.append((ts, row["value"]))
                    self._fired[key] += 1
                    out.append(
                        self._emit(row, channel, start, members, "revision", self._fired[key])
                    )
                continue
            # A window this reading never reached is closed once the watermark passes the
            # point it would have stopped accepting readings: its end, its end plus the
            # evaluation delay, or its end plus the allowed lateness.
            if self._watermark >= end + max(self.delay_ms, self.lateness_ms):
                continue
            windows.setdefault(start, []).append((ts, row["value"]))
        out.extend(self._due(row))
        return out

    def _due(self, row: dict) -> list[dict]:
        out = []
        for channel, windows in self._open.items():
            for start in sorted(windows):
                end = start + WINDOW_MS
                key = (channel, start)
                if key not in self._fired and self._watermark >= end + self.delay_ms:
                    self._fired[key] = 0
                    out.append(self._emit(row, channel, start, windows[start], "fire", 0))
                if key in self._fired and self._watermark >= end + max(
                    self.lateness_ms, self.delay_ms
                ):
                    del windows[start]  # no later reading can change it
                    self.expired.append(
                        {
                            "series_id": row["series_id"],
                            "channel": channel,
                            "start_ms": start,
                            "end_ms": end,
                            "arrival_index": row["arrival_index"],
                            "delivered_ms": row["arrival_time_ms"],
                        }
                    )
        return out

    def _emit(self, row, channel, start, members, kind, revision) -> dict:
        members = sorted(members)
        w = FiredWindow(
            channel=channel,
            start_ms=start,
            end_ms=start + WINDOW_MS,
            kind=kind,
            revision=revision,
            ts=tuple(t for t, _ in members),
            values=tuple(v for _, v in members),
            score=None,
            operator_ms=row["operator_time_ms"],
            watermark_ms=self._watermark,
            attempt=row["attempt"],
            delivered_ms=row["arrival_time_ms"],
            arrival_index=row["arrival_index"],
        )
        signals = self.tracker.on_window(w)
        out = {
            "series_id": row["series_id"],
            "channel": channel,
            "start_ms": start,
            "end_ms": start + WINDOW_MS,
            "kind": kind,
            "revision": revision,
            "ts": list(w.ts),
            "values": list(w.values),
            "score": None,
            "operator_ms": w.operator_ms,
            "watermark_ms": w.watermark_ms,
            "attempt": w.attempt,
            "delivered_ms": w.delivered_ms,
            "arrival_index": w.arrival_index,
            "completeness": signals.completeness,
            "expected": signals.expected,
            "observed": signals.observed,
            "duplicate_suspects": signals.duplicate_suspects,
            "late_in_span": signals.late_in_span,
            "watermark_lag_ms": signals.watermark_lag_ms,
            "recovery_in_progress": signals.recovery_in_progress,
        }
        if self.cadence is not None:
            out["completeness_cadence"] = signals.completeness_cadence
        return out


def _observation(row: dict) -> Observation:
    return Observation(
        channel=row["channel"],
        seq=row["seq"],
        event_ts_ms=row["event_time_ms"],
        value=row["value"],
        operator_ms=row["operator_time_ms"],
        watermark_ms=row["watermark_ms"],
        disposition=row["disposition"],
        behind_watermark=row["behind_watermark"],
        attempt=row["attempt"],
        subtask=-1,
        delivered_ms=row["arrival_time_ms"],
        partition=-1,
        offset=-1,
        arrival_index=row["arrival_index"],
    )


class _ReaderWindowed(Mitigation):
    """Base for mitigations that re-window the delivered readings at the reader."""

    delay_ms = 0
    lateness_ms = 0

    def keep(self, row: dict) -> bool:
        return True

    def _readings(self, data: SeriesData) -> list[dict]:
        kept = []
        for row in data.readings:
            if self.keep(row):
                kept.append(row)
            else:
                self.dropped.append(
                    {
                        k: row[k]
                        for k in ("channel", "seq", "event_time_ms", "value", "arrival_index")
                    }
                )
        return kept

    def _score(self, detector, data, settings):
        readings = self._readings(data)
        if detector.level is InputLevel.RAW:
            # A point detector has no window to delay or hold open; it sees the readings the
            # pipeline forwarded that survive the mitigation's filter, as they arrive.
            return score_series(detector, data, readings=readings, settings=settings)
        windower = _ReaderWindows(delay_ms=self.delay_ms, lateness_ms=self.lateness_ms)
        windows = [w for r in readings for w in windower.add(r)]
        # A revision re-scores a window already folded into the detector; folding it again
        # would count its readings twice, so only first firings update state.
        gate = lambda row: row["kind"] == "fire"  # noqa: E731
        return score_series(detector, data, windows=windows, update_gate=gate, settings=settings)


class PerfectDedup(_ReaderWindowed):
    name = "dedup-perfect"

    def __init__(self, **params) -> None:
        super().__init__(**params)
        self._seen: set[tuple[str, int, int]] = set()

    def keep(self, row):
        identity = (row["channel"], row["seq"], row["event_time_ms"])
        if identity in self._seen:
            return False
        self._seen.add(identity)
        return True


class TTLDedup(_ReaderWindowed):
    """Identities kept for `ttl_ms` of event time, measured against the delivered frontier."""

    name = "dedup-ttl"
    allowed = ("ttl_ms",)

    def __init__(self, **params) -> None:
        super().__init__(**params)
        self.ttl_ms = int(params.get("ttl_ms", 60_000))
        self._seen: OrderedDict[tuple[str, int, int], int] = OrderedDict()
        self._frontier: int | None = None

    def keep(self, row):
        ts = row["event_time_ms"]
        self._frontier = ts if self._frontier is None else max(self._frontier, ts)
        while self._seen:
            identity, seen_at = next(iter(self._seen.items()))
            if self._frontier - seen_at <= self.ttl_ms:
                break
            self._seen.popitem(last=False)
        identity = (row["channel"], row["seq"], ts)
        if identity in self._seen:
            return False
        self._seen[identity] = self._frontier
        return True


class ContentDedup(_ReaderWindowed):
    """No sequence ids: a reading repeating its channel's value within `horizon_ms` of event
    time is taken for a duplicate."""

    name = "dedup-content"
    allowed = ("horizon_ms",)

    def __init__(self, **params) -> None:
        super().__init__(**params)
        self.horizon_ms = int(params.get("horizon_ms", WINDOW_MS))
        self._last: dict[tuple[str, float], int] = {}

    def keep(self, row):
        key = (row["channel"], row["value"])
        ts = row["event_time_ms"]
        previous = self._last.get(key)
        if previous is not None and abs(ts - previous) <= self.horizon_ms:
            return False
        self._last[key] = ts
        return True


class AllowedLateness(_ReaderWindowed):
    name = "allowed-lateness"
    allowed = ("lateness_ms",)

    def __init__(self, **params) -> None:
        super().__init__(**params)
        self.lateness_ms = int(params.get("lateness_ms", WINDOW_MS))


class FixedDelay(_ReaderWindowed):
    name = "fixed-delay"
    allowed = ("delay_ms",)

    def __init__(self, **params) -> None:
        super().__init__(**params)
        self.delay_ms = int(params.get("delay_ms", SLIDE_MS))


class ReaderWindowsOnly(_ReaderWindowed):
    """Reader-side windowing with nothing else: the control for every reader-side baseline,
    so a difference between them and `none` is not just the windower's."""

    name = "reader-windows"


class PointReorder(Mitigation):
    """Reordering alone, for point detectors: every forwarded reading is held until its slot
    settles on the pipeline's watermark, then scored and folded in event-time order, copies
    included, and decided once, there. No provisional alert, no adaptive threshold, no
    de-duplication: it is the baseline point-level CAAS has to beat (ADR-081)."""

    name = "point-reorder"
    allowed = ("horizon_ms",)

    def _score(self, detector, data, settings):
        from vigil.pifa.inputs import FORWARDED
        from vigil.pifa.settle import EventOrderSettler, settled_row

        if detector.level is not InputLevel.RAW:
            raise ValueError(
                f"point-reorder orders readings for a point detector; {detector.name} scores "
                f"{detector.level} input"
            )
        settler = EventOrderSettler(
            detector, horizon_ms=int(self.params.get("horizon_ms", WINDOW_MS)), fold_copies=True
        )
        rows = []
        for r in data.readings:
            if r["disposition"] in FORWARDED:
                settler.hold(r)
            rows += [settled_row(held, score, at=r) for held, score in settler.advance(r)]
        return rows


MITIGATIONS: dict[str, type[Mitigation]] = {
    m.name: m
    for m in (
        Mitigation,
        ReconciliationGate,
        ReaderWindowsOnly,
        PerfectDedup,
        TTLDedup,
        ContentDedup,
        AllowedLateness,
        FixedDelay,
        PointReorder,
    )
}


def build_mitigation(name: str, params: dict) -> Mitigation:
    if name == "caas":
        from vigil.caas.scoring import CAASMitigation

        return CAASMitigation(**params)
    try:
        cls = MITIGATIONS[name]
    except KeyError as exc:
        raise ValueError(f"unknown mitigation {name!r}; use one of {sorted(MITIGATIONS)}") from exc
    return cls(**params)
