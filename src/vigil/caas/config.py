"""CAAS settings: three switches for windows (ADR-070) and two more for CAAS v2 (ADR-079),
three for points (ADR-081), and the parameters each one reads.

Every default is set before any run and tuned, if at all, only on the benchmark's Tuning
split (ADR-071); the sensitivity configuration sweeps them there.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, fields

# ADR-079's cadence estimate: the point z-score's own warm-up of distinct readings, and the
# largest spacing coefficient of variation at which a cadence is trusted.
CADENCE_K = 120
CADENCE_MAX_CV = 0.1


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
    # CAAS v2 (ADR-079), window-level only.
    # (A) completeness from the channel's own cadence, for the wait (`is_complete`) and the
    # update gate only. It never enters the threshold: `w_missing` keeps reading the reconciled
    # completeness, because a completeness that raised tau after stalls is how P2 cost a true
    # anomaly (ADR-081). On by default since it passed its fresh test (ADR-084, 308e458); v1
    # results reproduce with it off.
    expected_from_cadence: bool = True
    # The cadence is the median spacing of the last `cadence_k` distinct readings delivered,
    # trusted only while that spacing's coefficient of variation is at most `cadence_max_cv`.
    cadence_k: int = CADENCE_K
    cadence_max_cv: float = CADENCE_MAX_CV
    # (C) the late term of the threshold only while the version is incomplete. Off: it raised
    # pipeline errors on Tuning and again on ADR-084's fresh series, a negative result kept as a
    # switch for the ablation.
    late_penalty_only_incomplete: bool = False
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

    @property
    def carries_cadence(self) -> bool:
        """Whether scored rows carry the cadence completeness beside the reconciled one: when A
        reads it, and whenever protection is off, because that one scoring run then serves A on
        and A off alike (the gate it would change is not applied)."""
        return self.expected_from_cadence or not self.protect

    def scoring_params(self) -> dict:
        params = {k: getattr(self, k) for k in self.SCORING_SETTINGS}
        # A changes what is scored only through the update gate, so it is a scoring setting
        # only while protection is on. Recorded only when it matters, so every v1 scoring
        # directory keeps its name and its decisions.
        if self.protect and self.expected_from_cadence:
            params |= {
                "expected_from_cadence": True,
                "cadence_k": self.cadence_k,
                "cadence_max_cv": self.cadence_max_cv,
            }
        elif self.carries_cadence and (self.cadence_k, self.cadence_max_cv) != (
            CADENCE_K,
            CADENCE_MAX_CV,
        ):
            params |= {"cadence_k": self.cadence_k, "cadence_max_cv": self.cadence_max_cv}
        return params

    # The same split for the point path: P1 and P2 are decisions over scored versions.
    POINT_SCORING_SETTINGS = (
        "point_protect",
        "horizon_ms",
        "point_trailing_n",
        "point_cadence_warmup",
    )

    def point_scoring_params(self) -> dict:
        return {k: getattr(self, k) for k in self.POINT_SCORING_SETTINGS}

    def point_reads(self) -> dict:
        """Every setting that can change a point-level decision. Trailing completeness is
        recorded on every row but enters only P2's threshold, so with P2 off its span, its
        warm-up, `kappa` and `w_missing` change nothing for a RAW detector -- nor does any
        window-only setting. The sensitivity table labels such settings "no effect"."""
        reads = {
            "point_provisional": self.point_provisional,
            "point_trailing": self.point_trailing,
            "point_protect": self.point_protect,
            "horizon_ms": self.horizon_ms,
        }
        if self.point_trailing:
            reads |= {
                "kappa": self.kappa,
                "w_missing": self.w_missing,
                "point_trailing_n": self.point_trailing_n,
                "point_cadence_warmup": self.point_cadence_warmup,
            }
        return reads

    @property
    def label(self) -> str:
        # v2's switches have their own letters, K (cadence, A) and L (late penalty, C), so a v1
        # and a v2 setting never share a label.
        on = [
            n
            for n, v in (
                ("P", self.provisional),
                ("A", self.adaptive),
                ("S", self.protect),
                ("K", self.expected_from_cadence),
                ("L", self.late_penalty_only_incomplete),
            )
            if v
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
