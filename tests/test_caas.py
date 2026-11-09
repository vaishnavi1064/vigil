"""CAAS: each component on hand-built examples, causality, and the all-off identity."""

from __future__ import annotations

import math

import pytest

from vigil.caas.alerts import decide, effective_threshold, uncertainty
from vigil.caas.config import CAASConfig
from vigil.caas.scoring import CAASMitigation, deduplicated
from vigil.pifa.mitigations import build_mitigation
from vigil.pifa.scoring.detectors import AggregateZScore
from vigil.pifa.scoring.runner import SeriesData
from vigil.pifa.signals import LONG_MIN

TAU = 10.0
# These tests pin v1's wait, which reads the reconciled completeness: their hand-built rows carry
# no cadence completeness, and A (on by default since ADR-084) would refuse them.
V1 = {"expected_from_cadence": False}


def version(
    i, score, *, kind="fire", completeness=1.0, dup=0, late=0, start=0, revision=0, decided=None
):
    return {
        "series_id": "s",
        "channel": "c",
        "start_ms": start,
        "end_ms": start + 30_000,
        "kind": kind,
        "revision": revision,
        "arrival_index": i,
        "score": score,
        "completeness": completeness,
        "observed": 30,
        "expected": 30,
        "duplicate_suspects": dup,
        "late_in_span": late,
        "decision_event_ms": decided if decided is not None else 40_000 + i * 1_000,
    }


def expire(i, start=0):
    return version(i, math.nan, kind="expire", completeness=math.nan, start=start, revision=-1)


def events(rows, **config):
    return [(e.event, e.revision) for e in decide(rows, TAU, CAASConfig(**(V1 | config)))]


# -- component 1: provisional, confirm, retract --------------------------------------------


def test_a_complete_window_alerts_at_once_or_not_at_all():
    assert events([version(0, 12.0)]) == [("alert", 0)]
    assert events([version(0, 8.0)]) == []


def point(i, score, *, kind="in"):
    """A reading scored by a RAW detector, as the runner writes it: its kind is the reading's
    disposition, never a window firing."""
    return {
        "series_id": "s",
        "channel": "c",
        "unit": "point",
        "start_ms": i * 1_000,
        "end_ms": i * 1_000,
        "kind": kind,
        "revision": 0,
        "arrival_index": i,
        "score": score,
        "decision_event_ms": i * 1_000,
    }


def test_point_rows_are_refused_rather_than_decided_as_never_alerting():
    rows = [point(0, 50.0), point(1, 2.0, kind="partial")]
    with pytest.raises(ValueError, match="point-level rows reached window-level CAAS") as raised:
        decide(rows, TAU, CAASConfig())
    assert "'s'" in str(raised.value) and "'c'" in str(raised.value)


def test_no_rows_and_window_rows_still_decide_as_before():
    assert decide([], TAU, CAASConfig(**V1)) == []
    assert events([expire(0)]) == []
    assert events([version(0, 12.0)]) == [("alert", 0)]


def test_an_incomplete_alert_is_provisional_until_the_window_completes():
    rows = [version(0, 15.0, completeness=0.9), version(1, 14.0, kind="revision", revision=1)]
    assert events(rows, adaptive=False) == [("provisional", 0), ("confirm", 1)]


def test_a_provisional_alert_is_retracted_when_the_complete_window_does_not_clear():
    rows = [version(0, 15.0, completeness=0.9), version(1, 7.0, kind="revision", revision=1)]
    assert events(rows, adaptive=False) == [("provisional", 0), ("retract", 1)]


def test_an_incomplete_window_that_does_not_clear_is_not_alerted_until_it_does():
    rows = [version(0, 6.0, completeness=0.9), version(1, 11.0, kind="revision", revision=1)]
    assert events(rows, adaptive=False) == [("alert", 1)]


def test_a_window_that_never_completes_is_settled_at_its_horizon_against_its_last_version():
    rows = [
        version(0, 15.0, completeness=0.9),
        version(1, 9.0, kind="revision", completeness=0.95, revision=1),
        expire(2),
    ]
    out = decide(rows, TAU, CAASConfig(**V1, adaptive=False))
    assert [(e.event, e.arrival_index) for e in out] == [("provisional", 0), ("retract", 2)]


def test_a_provisional_alert_open_when_the_stream_ends_stays_unsettled():
    assert events([version(0, 15.0, completeness=0.9)], adaptive=False) == [("provisional", 0)]


def test_without_component_one_each_window_is_decided_once_at_its_first_firing():
    rows = [version(0, 15.0, completeness=0.9), version(1, 7.0, kind="revision", revision=1)]
    assert events(rows, provisional=False, adaptive=False) == [("alert", 0)]


def test_duplicates_alone_make_an_alert_provisional():
    rows = [version(0, 15.0, dup=2), version(1, 15.0, kind="revision", revision=1)]
    rows[1]["duplicate_suspects"] = 2
    out = events(rows + [expire(2)], adaptive=False)
    assert out[0] == ("provisional", 0)


# -- component 2: adaptive threshold ------------------------------------------------------


def test_uncertainty_adds_missing_duplicate_and_late_fractions():
    config = CAASConfig(w_missing=1.0, w_duplicate=1.0, w_late=0.5)
    row = version(0, 0.0, completeness=0.8, dup=3, late=6)
    assert uncertainty(row, config) == pytest.approx(0.2 + 3 / 30 + 0.5 * 6 / 30)


def test_a_complete_clean_window_keeps_the_base_threshold():
    assert effective_threshold(TAU, version(0, 0.0), CAASConfig(kappa=5.0)) == TAU


def test_large_deviations_still_fire_on_an_incomplete_window_and_small_ones_do_not():
    config = dict(kappa=2.0, provisional=False)
    # completeness 0.8 -> u = 0.2 -> tau_eff = 10 * 1.4 = 14
    assert events([version(0, 12.0, completeness=0.8)], **config) == []
    assert events([version(0, 15.0, completeness=0.8)], **config) == [("alert", 0)]
    assert events([version(0, 12.0, completeness=0.8)], provisional=False, adaptive=False) == [
        ("alert", 0)
    ]


# -- causality ----------------------------------------------------------------------------


def test_no_decision_depends_on_a_version_that_arrived_after_it():
    rows = [
        version(0, 15.0, completeness=0.9, start=0),
        version(1, 11.0, start=10_000),
        version(2, 7.0, kind="revision", start=0, revision=1),
        version(3, 3.0, start=20_000),
        expire(4, start=10_000),
    ]
    full = decide(rows, TAU, CAASConfig(**V1))
    for k in range(len(rows)):
        part = decide(rows[: k + 1], TAU, CAASConfig(**V1))
        assert part == [e for e in full if e.arrival_index <= rows[k]["arrival_index"]]


# -- component 3: detector-state protection --------------------------------------------------


class SpyZScore(AggregateZScore):
    def __init__(self):
        super().__init__(warmup_samples=10_000)  # never warm: only updates are of interest
        self.updates: list[tuple[int, int]] = []

    def update(self, w):
        self.updates.append((w.start_ms, len(w.values)))
        super().update(w)


def reading(i, ts, value=1.0, *, wm=None, seq=None):
    return {
        "series_id": "c",
        "source_id": "c",
        "channel": "c",
        "seq": seq if seq is not None else ts // 1_000 + 1,
        "event_time_ms": ts,
        "arrival_index": i,
        "arrival_time_ms": i,
        "operator_time_ms": i,
        "value": value,
        "window_slot": ts // 10_000,
        "disposition": "in",
        "attempt": 0,
        "watermark_ms": wm if wm is not None else max(ts - 5_000, LONG_MIN),
        "delivery_mode": "exactly_once",
        "duplicate_suspect": False,
        "sequence_gap_before": 0,
        "behind_watermark": False,
        "watermark_lag_ms": 5_000.0,
        "recovery_in_progress": False,
    }


def stream_with_one_late_reading():
    """The reading at 75 s arrives after 95 s: windows 50-80 s and 60-90 s fire without it
    (incomplete) and are completed by it inside a 30 s horizon."""
    rows = [reading(0, ts) for ts in range(0, 96_000, 1_000) if ts != 75_000]
    rows.append(reading(0, 75_000, 5.0, wm=90_000))
    rows += [reading(0, ts) for ts in range(96_000, 160_001, 1_000)]
    for i, r in enumerate(rows):
        r["arrival_index"] = r["arrival_time_ms"] = r["operator_time_ms"] = i
    return rows


def updates_with(**config):
    spy = SpyZScore()
    CAASMitigation(**config).score(spy, SeriesData("c", [], stream_with_one_late_reading()))
    return spy.updates


def test_protection_holds_an_incomplete_window_back_until_it_is_completed():
    protected = updates_with(protect=True)
    # 50-80 s first updates the detector only in its completed, 30-reading form.
    assert [n for start, n in protected if start == 50_000] == [30]
    unprotected = updates_with(protect=False)
    assert [n for start, n in unprotected if start == 50_000] == [29]  # its incomplete firing


def test_protection_never_updates_with_a_window_that_never_completes():
    rows = [reading(i, ts) for i, ts in enumerate(range(0, 120_001, 1_000)) if ts != 45_000]
    spy = SpyZScore()
    CAASMitigation(protect=True).score(spy, SeriesData("c", [], rows))
    assert not [s for s, _ in spy.updates if s in (20_000, 30_000, 40_000)]


def test_the_reconciled_view_keeps_each_event_time_once():
    row = {"ts": [1, 2, 2, 3], "values": [1.0, 2.0, 2.0, 3.0]}
    assert deduplicated(row) == {"ts": [1, 2, 3], "values": [1.0, 2.0, 3.0]}


def test_with_every_component_off_caas_is_the_reader_windows_baseline():
    rows = stream_with_one_late_reading()
    caas = CAASMitigation(provisional=False, adaptive=False, protect=False).score(
        AggregateZScore(warmup_samples=30), SeriesData("c", [], rows)
    )
    baseline = build_mitigation("reader-windows", {}).score(
        AggregateZScore(warmup_samples=30), SeriesData("c", [], rows)
    )
    first = {(r["start_ms"]): r["score"] for r in caas if r["kind"] == "fire"}
    base = {(r["start_ms"]): r["score"] for r in baseline if r["kind"] == "fire"}
    assert set(first) == set(base)
    for k in first:
        assert (math.isnan(first[k]) and math.isnan(base[k])) or first[k] == pytest.approx(base[k])


def test_the_ablation_labels_name_the_components_that_are_on():
    assert CAASConfig(**V1).label == "caas-PAS"
    assert CAASConfig().label == "caas-PASK"  # A on by default since ADR-084
    assert CAASConfig(provisional=False, adaptive=False, protect=False, **V1).label == "caas-none"
    with pytest.raises(ValueError):
        CAASConfig.from_dict({"kapa": 1})


def test_the_ablation_grid_is_every_on_off_combination_exactly_once():
    from vigil.caas.sweeps import ablation_grid

    grid = ablation_grid()
    combos = {(g["provisional"], g["adaptive"], g["protect"]) for g in grid}
    assert len(grid) == 8 and len(combos) == 8


def test_the_sensitivity_grid_moves_one_setting_at_a_time_from_the_defaults():
    from vigil.caas.sweeps import sensitivity_grid

    base = CAASConfig().as_dict()
    grid = sensitivity_grid({"kappa": [0.5, 1.0, 2.0], "horizon_ms": [10_000, 30_000]})
    assert grid[0] == base
    assert len(grid) == 1 + 2 + 1  # the defaults (kappa 1.0, horizon 30 s) appear once
    for g in grid[1:]:
        assert sum(g[k] != base[k] for k in base) == 1
    with pytest.raises(ValueError):
        sensitivity_grid({"alpha": [1]})


def test_settings_that_only_change_decisions_share_one_scoring_run():
    from vigil.pifa.scoring.runner import mitigation_dir

    def directory(**params):
        return mitigation_dir("caas", CAASMitigation(**params).scoring_params)

    assert directory(kappa=0.5, provisional=False) == directory(kappa=4.0, adaptive=False)
    assert directory(protect=False) != directory(protect=True)
    assert directory(horizon_ms=60_000) != directory()
