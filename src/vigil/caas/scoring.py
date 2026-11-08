"""CAAS scoring: reader-side windows with a revision horizon, and detector-state protection.

Every window is scored when it fires on time and again, as a revision, each time a late
reading inside the horizon reaches it -- which is what lets the alert process
(`vigil.caas.alerts`) confirm or retract a provisional alert once the window completes. When a
window's horizon runs out, an `expire` row marks the last moment its alert could still
change; it carries no score.

**Component 3, detector-state protection**, is the update gate. With it on, a window updates
the detector only once its completeness reaches `protect_completeness` -- at its first firing
if it is already complete, or at the revision that completes it -- and it updates with its
known repeats removed: the members de-duplicated by event time, which is what the reader's
reconciliation knows to be the same reading delivered twice. A window that never completes
never updates the detector. With it off, every window updates the detector once, at its first
firing, exactly as the reader-side baselines do.

With CAAS v2's A on (ADR-079), the completeness the gate reads is the cadence completeness, so a
window a source stall cut short waits for its completion before it updates the detector.

A point (RAW) detector does not take this path: it takes point-level CAAS (`vigil.caas.points`,
ADR-081), with its own switches and its own scoring parameters.
"""

from __future__ import annotations

import math

from vigil.caas.config import CAASConfig
from vigil.pifa.inputs import InputLevel
from vigil.pifa.mitigations import Mitigation, _ReaderWindowed, _ReaderWindows
from vigil.pifa.scoring.runner import SeriesData, score_series


def deduplicated(row: dict) -> dict:
    """The window with each event time kept once: the reconciled view of its members."""
    seen: dict[int, float] = {}
    for ts, v in zip(row["ts"], row["values"], strict=True):
        seen.setdefault(ts, v)
    ts = sorted(seen)
    return row | {"ts": ts, "values": [seen[t] for t in ts]}


class CAASMitigation(_ReaderWindowed):
    name = "caas"

    def __init__(self, **params) -> None:
        Mitigation.__init__(self)
        self.config = CAASConfig.from_dict(params)
        self.params = self.config.as_dict()
        self.lateness_ms = self.config.horizon_ms

    @property
    def scoring_params(self) -> dict:
        return self.config.scoring_params()

    def scoring_params_for(self, level: InputLevel) -> dict:
        # A point detector takes the point path (ADR-081), named by its own settings, so a
        # window-level scoring directory and its decisions are exactly what they were.
        if level is InputLevel.RAW:
            return self.config.point_scoring_params()
        return self.scoring_params

    def _window_gate(self):
        folded: set[tuple[str, int]] = set()
        protect_c = self.config.protect_completeness
        key_c = "completeness_cadence" if self.config.expected_from_cadence else "completeness"

        def gate(row: dict) -> bool:
            key = (row["channel"], row["start_ms"])
            if key in folded:
                return False
            if not self.config.protect:
                if row["kind"] == "fire":
                    folded.add(key)
                    return True
                return False
            completeness = row.get(key_c)
            if (
                completeness is not None
                and not math.isnan(completeness)
                and completeness >= protect_c
            ):
                folded.add(key)
                return True
            return False

        return gate

    def _score(self, detector, data: SeriesData, settings):
        if detector.level is InputLevel.RAW:
            from vigil.caas.points import score_points

            return score_points(detector, data, self.config)
        readings = self._readings(data)
        cadence = (
            (self.config.cadence_k, self.config.cadence_max_cv)
            if self.config.carries_cadence
            else None
        )
        windower = _ReaderWindows(lateness_ms=self.config.horizon_ms, cadence=cadence)
        windows = [w for r in readings for w in windower.add(r)]
        rows = score_series(
            detector,
            data,
            windows=windows,
            update_gate=self._window_gate(),
            update_view=deduplicated if self.config.protect else None,
            settings=settings,
        )
        for e in windower.expired:
            expire = {
                "series_id": e["series_id"],
                "channel": e["channel"],
                "unit": "window",
                "start_ms": e["start_ms"],
                "end_ms": e["end_ms"],
                "kind": "expire",
                "revision": -1,
                "arrival_index": e["arrival_index"],
                "delivered_ms": e["delivered_ms"],
                "score": math.nan,
                "completeness": math.nan,
                "expected": None,
                "observed": None,
                "duplicate_suspects": None,
                "late_in_span": None,
                "watermark_lag_ms": math.nan,
                "recovery_in_progress": None,
            }
            if cadence is not None:
                expire["completeness_cadence"] = math.nan
            rows.append(expire)
        rows.sort(key=lambda r: (r["arrival_index"], r["kind"] == "expire"))
        return rows
