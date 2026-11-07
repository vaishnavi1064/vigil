"""Readings held until their slot settles, then scored and folded in event-time order (ADR-081).

The clock is the pipeline's own: per series, the running maximum of the watermark carried on
every delivered row, in arrival order -- the reader-side windows' clock (ADR-069). A reading at
event time t settles at the first delivered row that brings that frontier to t + horizon.
Since the condition is monotone in t, readings settle in event-time order, so the state they
fold into is built in event-time order however they arrived. A reading whose slot had already
settled when it arrived settles on its own arrival and is folded then; under `drop` with a
30 s horizon a forwarded reading cannot arrive that late, because it is still in an open
window.

Shared by the `point-reorder` baseline and point-level CAAS, so the two confirm on the same
scores when CAAS's other components are off.
"""

from __future__ import annotations

import heapq

from vigil.pifa.scoring.runner import _point_row, observation_of
from vigil.pifa.signals import LONG_MIN


class EventOrderSettler:
    """A detector state folded only at settle moments, in event-time order.

    `fold_copies` decides whether a reading the live signals mark as a copy
    (`duplicate_suspect`: its channel, seq and event time were delivered before) is folded.
    """

    def __init__(self, detector, *, horizon_ms: int, fold_copies: bool) -> None:
        self.detector = detector
        self.horizon_ms = horizon_ms
        self.fold_copies = fold_copies
        self.frontier = LONG_MIN
        self._held: list[tuple[int, int, dict]] = []

    def hold(self, row: dict) -> None:
        heapq.heappush(self._held, (row["event_time_ms"], row["arrival_index"], row))

    def advance(self, row: dict) -> list[tuple[dict, float | None]]:
        """Move the frontier by one delivered row's watermark -- forwarded or not, since a
        dropped reading's watermark is still the pipeline's progress -- and score, then fold,
        every held reading that settles, earliest event time first."""
        watermark = row.get("watermark_ms")
        if watermark is not None and watermark != LONG_MIN:
            self.frontier = max(self.frontier, watermark)
        out = []
        while self._held and self.frontier >= self._held[0][0] + self.horizon_ms:
            _, _, held = heapq.heappop(self._held)
            observation = observation_of(held)
            score = self.detector.score(observation)
            if self.fold_copies or not held.get("duplicate_suspect"):
                self.detector.update(observation)
            out.append((held, score))
        return out


def settled_row(held: dict, score: float | None, *, at: dict, kind: str = "settle") -> dict:
    """The scored version of a settled reading. Its arrival index is that of the row whose
    watermark settled it -- the moment the decision became possible -- so the decision
    frontier and every delay are measured from there; the reading's own stays beside it."""
    return _point_row(held, score) | {
        "kind": kind,
        "revision": 1,
        "arrival_index": at["arrival_index"],
        "delivered_ms": at["arrival_time_ms"],
        "seq": held["seq"],
        "reading_arrival_index": held["arrival_index"],
    }
