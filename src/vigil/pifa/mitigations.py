"""Mitigations: what a detector is shown, and which units may change its state.

A mitigation wraps any detector. It may transform the delivered streams before scoring
(dedup removes repeats, allowed lateness admits late readings into windows), gate which
units update detector state, and post-process scores into alerts (a fixed evaluation delay,
a reconciliation gate, completeness-aware scoring). Every one of them sees only the export's
detector-side tables and the live pipeline-state signals in them -- never ground truth.

`none` is the raw pipeline output: every delivered window scored as delivered, every unit
allowed to update the detector. The baselines (PIFA Phase 7) and CAAS (Phase 8) build on it.
"""

from __future__ import annotations

from vigil.pifa.scoring.runner import SeriesData, score_series


class Mitigation:
    name = "none"

    def __init__(self, **params) -> None:
        if params:
            raise ValueError(f"{self.name} takes no parameters, got {sorted(params)}")
        self.params: dict = {}

    def score(self, detector, data: SeriesData, *, settings=None) -> list[dict]:
        rows = score_series(detector, data, settings=settings)
        for row in rows:
            row["mitigation"] = self.name
            row["detector"] = detector.name
            row["level"] = str(detector.level)
        return rows


MITIGATIONS: dict[str, type[Mitigation]] = {"none": Mitigation}


def build_mitigation(name: str, params: dict) -> Mitigation:
    try:
        cls = MITIGATIONS[name]
    except KeyError as exc:
        raise ValueError(f"unknown mitigation {name!r}; use one of {sorted(MITIGATIONS)}") from exc
    return cls(**params)
