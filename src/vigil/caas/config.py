"""CAAS settings: three switches for windows (ADR-070), three for points (ADR-081), and the
parameters each one reads.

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
    # Point-level CAAS (ADR-081), the path a RAW detector takes. These never enter the window
    # path, and the window settings above never enter this one except `horizon_ms`, `kappa`
    # and `w_missing`, which mean the same thing in both.
    point_provisional: bool = True  # P1: provisional at arrival, settled in event order
    # P2: threshold raised by trailing cadence completeness. Off by default since its dev
    # evaluation, where it cost a true anomaly after stalls (ADR-082); kept for the ablation.
    point_trailing: bool = False
    point_protect: bool = True  # P3: copies never fold; folding only at settle, in event order
    # W expected readings in the trailing span: the point z-score's effective memory,
    # 1 / (1 - 0.995) updates, because a missing reading biases the reference that long.
    point_trailing_n: int = 200
    # Distinct event times the cadence is learned from, the point z-score's own warm-up.
    point_cadence_warmup: int = 120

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

    # The same split for the point path: P1 and P2 are decisions over scored versions.
    POINT_SCORING_SETTINGS = (
        "point_protect",
        "horizon_ms",
        "point_trailing_n",
        "point_cadence_warmup",
    )

    def point_scoring_params(self) -> dict:
        return {k: getattr(self, k) for k in self.POINT_SCORING_SETTINGS}

    @property
    def label(self) -> str:
        on = [
            n for n, v in (("P", self.provisional), ("A", self.adaptive), ("S", self.protect)) if v
        ]
        return "caas-" + ("".join(on) if on else "none")

    @property
    def point_label(self) -> str:
        on = [
            n
            for n, v in (
                ("P", self.point_provisional),
                ("T", self.point_trailing),
                ("S", self.point_protect),
            )
            if v
        ]
        return "caas-pt-" + ("".join(on) if on else "none")
