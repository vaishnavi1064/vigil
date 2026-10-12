"""CAAS settings: three switches and the parameters each one reads.

Every default is set before any run and tuned, if at all, only on the benchmark's Tuning
split (ADR-071); the sensitivity configuration sweeps them there.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, fields


@dataclass(frozen=True)
class CAASConfig:
    # The three components (ADR-070).
    provisional: bool = True
    adaptive: bool = True
    protect: bool = True
    # How long after its end a window may still be completed by late readings and
    # re-scored: the confirm/retract horizon, in event-time milliseconds.
    horizon_ms: int = 30_000
    # A window counts as complete at or above this completeness with no duplicate suspect.
    # 1.0 means one missing reading is enough to make an alert provisional.
    confirm_completeness: float = 1.0
    # State protection: a window updates detector state only at or above this completeness.
    protect_completeness: float = 1.0
    # Adaptive threshold: tau_eff = tau * (1 + kappa * u), with
    # u = w_missing * (1 - completeness) + w_duplicate * duplicates / observed
    #     + w_late * late / expected.
    kappa: float = 1.0
    w_missing: float = 1.0
    w_duplicate: float = 1.0
    w_late: float = 0.5

    @classmethod
    def from_dict(cls, params: dict) -> CAASConfig:
        known = {f.name for f in fields(cls)}
        unknown = set(params) - known
        if unknown:
            raise ValueError(f"unknown CAAS settings {sorted(unknown)}")
        return cls(**params)

    def as_dict(self) -> dict:
        return asdict(self)

    # The settings that change what is scored. Everything else -- components 1 and 2 and
    # their parameters -- only changes which alerts are raised from the same scores, so
    # configurations differing only there share one scoring run.
    SCORING_SETTINGS = ("protect", "protect_completeness", "horizon_ms")

    def scoring_params(self) -> dict:
        return {k: getattr(self, k) for k in self.SCORING_SETTINGS}

    @property
    def label(self) -> str:
        on = [
            n for n, v in (("P", self.provisional), ("A", self.adaptive), ("S", self.protect)) if v
        ]
        return "caas-" + ("".join(on) if on else "none")
