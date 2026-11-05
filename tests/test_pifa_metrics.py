"""PIFA metrics on hand-built cases whose answers are known (METRICS.md is the specification)."""

from __future__ import annotations

import math

import numpy as np
import pytest

from vigil.caas.config import CAASConfig
from vigil.pifa.alerting import AlertUnit, baseline_units, caas_units, suppressed_spans
from vigil.pifa.analysis import (
    OK,
    POINT_CAAS_NA,
    against_floor,
    analyze,
    holm,
    paired,
    pareto,
    point_level_caas,
)
from vigil.pifa.metrics import (
    SeriesContext,
    bootstrap_ci,
    episodes,
    evaluate_series,
    paired_test,
)
from vigil.pifa.vendor.tsb_ad_vus import vus_pr

T0 = 1_000_000


def row(
    start, score, *, version=0, arrival=None, decided=None, suppressed=False, kind="fire", **extra
):
    return {
        "series_id": "s",
        "channel": "c",
        "start_ms": T0 + start,
        "end_ms": T0 + start + 30_000,
        "kind": kind,
        "revision": version,
        "arrival_index": arrival if arrival is not None else start // 1_000 + version,
        "score": score,
        "suppressed": suppressed,
        "decision_event_ms": decided if decided is not None else T0 + start + 35_000,
        "completeness": 1.0,
        "observed": 30,
        "expected": 30,
        "duplicate_suspects": 0,
        "late_in_span": 0,
        **extra,
    }


def unit(start, end=None, *, raised=None, confirmed="same"):
    end = end if end is not None else start + 30_000
    raised = raised if raised is not None else start + 35_000
    return AlertUnit(
        "s",
        "c",
        T0 + start,
        T0 + end,
        T0 + raised,
        T0 + raised if confirmed == "same" else (None if confirmed is None else T0 + confirmed),
        False,
        False,
        0,
    )


# -- alerting ------------------------------------------------------------------------------


def test_a_baseline_alerts_at_once_and_a_suppressed_unit_never_does():
    units = baseline_units(
        [row(0, 12.0), row(10_000, 5.0), row(20_000, 12.0, suppressed=True)], tau=10.0
    )
    assert [(u.start_ms - T0, u.confirmed) for u in units] == [(0, True)]
    assert suppressed_spans([row(20_000, 12.0, suppressed=True)], 10.0) == [
        (T0 + 20_000, T0 + 50_000)
    ]


def test_revisions_that_turn_an_alert_off_and_on_again_are_flaps():
    rows = [
        row(0, 12.0, arrival=0),
        row(0, 4.0, version=1, arrival=1, kind="revision"),
        row(0, 13.0, version=2, arrival=2, kind="revision"),
    ]
    (u,) = baseline_units(rows, tau=10.0)
    assert u.flaps == 1 and not u.retracted
    rows.append(row(0, 2.0, version=3, arrival=3, kind="revision"))
    assert baseline_units(rows, tau=10.0)[0].retracted


def test_caas_units_keep_the_provisional_and_the_confirmed_moments_apart():
    rows = [
        row(0, 15.0, arrival=0, decided=T0 + 31_000, completeness=0.9),
        row(0, 14.0, arrival=5, decided=T0 + 47_000, kind="revision", version=1),
    ]
    (u,) = caas_units(rows, tau=10.0, config=CAASConfig(adaptive=False))
    assert (u.raised_event_ms - T0, u.confirmed_event_ms - T0) == (31_000, 47_000)


# -- incidents and per-series metrics ---------------------------------------------------------


def test_overlapping_or_near_alerts_merge_into_one_incident():
    eps = episodes([unit(0), unit(10_000), unit(70_000)], T0, gap_ms=10_000)
    assert [(e.start, e.end) for e in eps] == [(0, 40_000), (70_000, 100_000)]


def ctx(anomalies, faults=()):
    return SeriesContext("s", T0, 1_000, 600, anomalies, list(faults), vus_window=10)


def evaluate(units, reference, *, anomalies, faults=(), suppressed=()):
    return evaluate_series(
        units,
        [],
        ctx(anomalies, faults),
        reference_units=reference,
        reference_t0_ms=T0,
        suppressed=list(suppressed),
        tolerance_ms=30_000,
        gap_ms=10_000,
        window_ms=30_000,
    )


def test_a_false_alarm_is_pipeline_induced_only_if_the_reference_did_not_raise_it():
    anomalies = [(300_000, 320_000)]
    faulted = [unit(0), unit(150_000), unit(300_000)]
    reference = [unit(0), unit(300_000)]
    m = evaluate(faulted, reference, anomalies=anomalies)
    assert m.false_alarm_episodes == 2
    assert m.pipeline_false_alarms == 1  # the one at 150 s; the one at 0 s the clean run had too


def test_a_missed_anomaly_is_pipeline_induced_only_if_the_reference_caught_it():
    anomalies = [(100_000, 110_000), (400_000, 410_000)]
    reference = [unit(100_000), unit(400_000)]
    m = evaluate([unit(400_000)], reference, anomalies=anomalies, faults=[95_000])
    assert (m.detected, m.pipeline_missed) == (1, 1)
    assert (m.pipeline_missed_inside_faults, m.pipeline_missed_outside_faults) == (1, 0)
    m2 = evaluate([unit(400_000)], reference, anomalies=anomalies, faults=[500_000])
    assert (m2.pipeline_missed_inside_faults, m2.pipeline_missed_outside_faults) == (0, 1)


def test_an_anomaly_detected_only_under_faults_is_recovered_not_subtracted():
    m = evaluate([unit(100_000)], [], anomalies=[(100_000, 110_000)])
    assert (m.pipeline_recovered, m.pipeline_missed) == (1, 0)


def test_a_suppressed_unit_that_would_have_caught_an_anomaly_is_counted():
    m = evaluate([], [], anomalies=[(100_000, 110_000)], suppressed=[(T0 + 95_000, T0 + 125_000)])
    assert m.suppressed_true_anomalies == 1


def test_delays_are_measured_from_the_anomalys_start_to_the_decision_frontier():
    anomaly = [(100_000, 130_000)]
    caas_like = [unit(100_000, raised=105_000, confirmed=160_000)]
    m = evaluate(caas_like, [], anomalies=anomaly)
    assert (m.time_to_first_alert_ms, m.time_to_confirmed_alert_ms) == (5_000, 60_000)


# -- standard quality and statistics ----------------------------------------------------------


def test_vus_pr_scores_a_perfect_detector_one_as_adr_023_requires():
    labels = np.zeros(800, dtype=int)
    labels[300:340] = 1
    assert vus_pr(labels, labels.astype(float), 40) == pytest.approx(1.0)
    assert vus_pr(labels, labels * 7.0 + 2.0, 40) == pytest.approx(1.0)  # rank-invariant
    assert vus_pr(labels, np.random.default_rng(0).random(800), 40) < 0.3


def test_the_bootstrap_interval_brackets_the_mean():
    mean, lo, hi = bootstrap_ci([1.0, 2.0, 3.0, 4.0, 5.0])
    assert lo <= mean <= hi and mean == 3.0
    assert all(math.isnan(v) for v in bootstrap_ci([]))


def test_the_paired_test_separates_a_consistent_difference_from_none():
    a = [5.0] * 12
    diff, p, _ = paired_test(a, [3.0] * 12)
    assert diff == 2.0 and p < 0.01
    _, p_same, _ = paired_test(a, a)
    assert p_same == 1.0


def test_holm_adjustment_is_monotone_and_never_below_the_raw_p():
    raw = [0.01, 0.04, 0.03, 0.5]
    adjusted = holm(raw)
    assert all(a >= r for a, r in zip(adjusted, raw, strict=True))
    assert adjusted[0] == pytest.approx(0.04)  # 4 * 0.01


def test_pareto_marks_a_setting_dominated_only_by_one_better_on_both():
    rows = [
        {
            "condition": "c",
            "repeat": 0,
            "detector": "z",
            "mitigation": m,
            "is_reference": False,
            "pipeline_errors": e,
            "time_to_confirmed_alert_ms": d,
        }
        for m, e, d in (("none", 5, 10), ("delay", 2, 40), ("caas", 2, 20), ("bad", 6, 50))
    ]
    optimal = {r["mitigation"]: r["pareto_optimal"] for r in pareto(rows)}
    assert optimal == {"none": True, "delay": False, "caas": True, "bad": False}


# -- a point-level detector under CAAS is not applicable, never "a detector that never alerts" --


def _cell(condition, detector, mitigation, errors, *, status=OK, series="s0"):
    return {
        "condition": condition,
        "run_id": f"{condition}-r0",
        "repeat": 0,
        "is_reference": False,
        "detector": detector,
        "mitigation": mitigation,
        "series_id": series,
        "status": status,
        "pipeline_false_alarms": errors,
        "pipeline_missed": 0,
        "detected": 1,
    }


def test_only_point_units_under_caas_are_not_applicable():
    points, windows = [{"unit": "point"}], [{"unit": "window"}]
    assert point_level_caas(points, CAASConfig())
    assert not point_level_caas(windows, CAASConfig())
    assert not point_level_caas(points, None)  # a baseline alerts per point as it always has


def test_not_applicable_cells_are_left_out_of_the_paired_and_floor_tables():
    # The n/a cells carry error counts on purpose: only their status may keep them out.
    rows = []
    for s in range(4):
        sid = f"s{s}"
        for condition, errs in (("floor", 0), ("dup", 2)):
            rows.append(_cell(condition, "zscore-point", "none", errs, series=sid))
            rows.append(
                _cell(condition, "zscore-point", "caas-PAS", 0, status=POINT_CAAS_NA, series=sid)
            )
            rows.append(_cell(condition, "zscore", "none", errs, series=sid))
            rows.append(_cell(condition, "zscore", "caas-PAS", 0, series=sid))
    floor = against_floor(rows, "floor")
    assert {(r["detector"], r["mitigation"]) for r in floor} == {
        ("zscore-point", "none"),
        ("zscore", "none"),
        ("zscore", "caas-PAS"),
    }
    assert {r["detector"] for r in paired(rows)} == {"zscore"}


def _write(path, rows):
    import pyarrow as pa
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


def test_analysis_reports_point_level_caas_as_not_applicable_without_deciding_it(tmp_path):
    import csv
    import json

    from vigil.pifa.stage1 import Condition, reference_of

    runs, scores, out = tmp_path / "runs", tmp_path / "scores", tmp_path / "results"
    data = {"dataset": "tsb-ad-u", "split": "tuning", "series": ["s0"]}
    pipeline = {"delivery_mode": "exactly_once", "late_policy": "drop"}
    ref = reference_of(Condition(name="floor", data=data, pipeline=pipeline))
    n, t0 = 60, 1_000_000
    for name in (ref.name, "floor", "dup"):
        run_dir = runs / f"{name}-r0"
        _write(run_dir / "series.parquet", [{"series_id": "s0", "points": n}])
        _write(
            run_dir / "stream.parquet",
            [{"channel": "s0", "seq": i, "value": float(i % 7)} for i in range(n)],
        )
        meta = {
            "run_id": f"{name}-r0",
            "t0_ms": t0,
            "interval_ms": 1_000,
            "config": {"name": name, "data": data, "faults": [], "pipeline": pipeline},
        }
        (run_dir / "run_meta.json").write_text(json.dumps(meta), encoding="utf-8")
        spike = 30 if name == "dup" else None  # one pipeline-induced false alarm, in dup only
        rows = [
            {
                "series_id": "s0",
                "channel": "s0",
                "unit": "point",
                "level": "raw",
                "start_ms": t0 + i * 1_000,
                "end_ms": t0 + i * 1_000,
                "kind": "in",
                "revision": 0,
                "arrival_index": i,
                "delivered_ms": t0 + i * 1_000,
                "decision_event_ms": t0 + i * 1_000,
                "score": 9.0 if i == spike else 1.0,
                "suppressed": False,
            }
            for i in range(n)
        ]
        _write(scores / f"{name}-r0" / "zscore-point" / "none" / "s0.parquet", rows)
        caas_dir = scores / f"{name}-r0" / "zscore-point" / "caas-x"
        _write(caas_dir / "s0.parquet", rows)
        (caas_dir / "mitigation.json").write_text(
            json.dumps({"mitigation": "caas", "scoring_params": CAASConfig().scoring_params()}),
            encoding="utf-8",
        )
    threshold = {"s0": {"threshold": 3.0, "basis": "train_span"}}
    (scores / ref.run_id / "zscore-point" / "thresholds.json").write_text(
        json.dumps(threshold), encoding="utf-8"
    )

    # decide() refuses point rows, so reaching it at all would raise here.
    analyze(runs, scores, out, floor="floor")

    def table(name):
        with (out / name).open(encoding="utf-8") as fh:
            return list(csv.DictReader(fh))

    by_cell = {(r["condition"], r["mitigation"]): r for r in table("per_series.csv")}
    assert by_cell[("dup", "caas-PAS")]["status"] == POINT_CAAS_NA
    assert by_cell[("dup", "caas-PAS")]["pipeline_false_alarms"] == ""
    assert by_cell[("dup", "none")]["status"] == OK
    assert by_cell[("dup", "none")]["pipeline_false_alarms"] == "1"
    assert {r["mitigation"] for r in table("effect.csv")} == {"none"}
    assert (out / "paired.csv").read_text(encoding="utf-8") == ""
    assert {r["status"] for r in table("summary.csv") if r["mitigation"] == "caas-PAS"} == {
        POINT_CAAS_NA
    }
