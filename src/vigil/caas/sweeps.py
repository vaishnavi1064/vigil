"""The ablation grid and the sensitivity grid, as mitigation parameter sets.

The ablation runs each component alone and every combination -- eight configurations, all
other settings at their defaults -- so each component's contribution is isolated on
identical scored inputs. Only component 3 changes the scores, so the eight need two scoring
runs (protection on and off); components 1 and 2 are applied to those scores afterwards.

The sensitivity grid sweeps the hyperparameters one at a time around the defaults (a full
factorial over four of them would be 72 settings per detector per run) and is scored on the
benchmark's Tuning split only (ADR-071). Only `horizon_ms` and `protect_completeness` need
re-scoring; the rest are decision settings.
"""

from __future__ import annotations

import itertools

from vigil.caas.config import CAASConfig


def ablation_grid() -> list[dict]:
    """All 2^3 on/off combinations of the three components."""
    out = []
    for provisional, adaptive, protect in itertools.product((False, True), repeat=3):
        out.append(
            CAASConfig(provisional=provisional, adaptive=adaptive, protect=protect).as_dict()
        )
    return out


def v2_grid() -> list[dict]:
    """CAAS v2's Tuning validation (ADR-079): {A off, on} x {C off, on} with the three v1
    components on. Only A changes the scores (through the update gate), so the four need two
    scoring runs; C is a decision setting."""
    return [
        CAASConfig(expected_from_cadence=a, late_penalty_only_incomplete=c).as_dict()
        for a, c in itertools.product((False, True), repeat=2)
    ]


def window_oneoff_grid() -> list[dict]:
    """ADR-083's window ablation on Eva (amended for ADR-084): all on (P, A, S and v2's A, the
    default), each of those four off alone, and all off -- six settings, five compared with all
    on. C stays off throughout. Three scoring runs serve them: S on with A on, S on with A off,
    and S off, whose rows carry both completeness values."""
    base = CAASConfig().as_dict()
    off = ("provisional", "adaptive", "protect", "expected_from_cadence")
    return [base] + [base | {k: False} for k in off] + [base | dict.fromkeys(off, False)]


def point_ablation_grid() -> list[dict]:
    """The same for point-level CAAS (ADR-081): all 2^3 combinations of P1, P2 and P3. Only
    P3 changes the scores, so the eight need two scoring runs."""
    out = []
    for provisional, trailing, protect in itertools.product((False, True), repeat=3):
        out.append(
            CAASConfig(
                point_provisional=provisional, point_trailing=trailing, point_protect=protect
            ).as_dict()
        )
    return out


def sensitivity_grid(spec: dict[str, list]) -> list[dict]:
    """One-at-a-time sweeps around the defaults: for each named setting, every listed value
    with everything else at its default. The defaults themselves appear once."""
    base = CAASConfig().as_dict()
    seen = {tuple(sorted(base.items()))}
    out = [base]
    for name, values in spec.items():
        if name not in base:
            raise ValueError(f"unknown CAAS setting {name!r}")
        for value in values:
            candidate = base | {name: value}
            key = tuple(sorted(candidate.items()))
            if key not in seen:
                seen.add(key)
                out.append(candidate)
    return out
