"""The equivalence test and the floor comparison, on cases whose answers are known."""

from __future__ import annotations

import math

import pytest

from vigil.pifa.analysis import against_floor, paired
from vigil.pifa.equivalence import compare, margin_for, tost


def test_tost_matches_a_hand_computed_welch_case():
    slow = fast = [1.0, 2.0, 3.0, 4.0, 5.0]
    # se = sqrt(2.5/5 + 2.5/5) = 1, df = 8; at margin 3.162 both one-sided p are sf(3.162, 8).
    diff, p_lo, p_hi, ok = tost(slow, fast, margin_for("x", slow))
    assert diff == 0.0 and ok
    assert p_lo == pytest.approx(0.00669, abs=2e-4) and p_hi == pytest.approx(p_lo)


def test_tost_rejects_equivalence_when_the_means_are_far_apart():
    slow = [1.0, 2.0, 3.0, 4.0, 5.0]
    fast = [11.0, 12.0, 13.0, 14.0, 15.0]
    *_, ok = tost(slow, fast, margin_for("x", slow))
    assert not ok


def test_tost_cannot_claim_equivalence_from_too_few_noisy_repeats():
    # Equal means, but so few and so noisy that the interval cannot sit inside the margin.
    *_, ok = tost([0.0, 10.0], [0.0, 10.0], margin=1.0)
    assert not ok


def test_with_no_spread_the_difference_is_compared_with_the_margin_directly():
    assert tost([3.0] * 5, [3.0] * 5, margin=0.0)[3]
    assert not tost([3.0] * 5, [4.0] * 5, margin=0.0)[3]


def test_a_fraction_margin_is_floored_at_one_percentage_point():
    assert margin_for("fraction_in", [0.5] * 5) == 0.01
    assert margin_for("late_count", [7.0] * 5) == 0.0


def test_a_disposition_a_run_never_produced_counts_as_zero_there():
    slow = [{"fraction_in": 1.0}] * 3
    fast = [{"fraction_in": 0.996, "fraction_dropped": 0.004}] * 3
    rows = {c.quantity: c for c in compare(slow, fast)}
    assert rows["fraction_dropped"].mean_1x == 0.0
    assert rows["fraction_dropped"].equivalent  # 0.4 pp is inside the 1 pp floor


def _row(condition, series, errors, repeat=0, mitigation="none"):
    return {
        "condition": condition,
        "repeat": repeat,
        "is_reference": False,
        "detector": "zscore",
        "mitigation": mitigation,
        "series_id": series,
        "pipeline_false_alarms": errors,
        "pipeline_missed": 0,
    }


def test_a_condition_is_tested_against_the_floor_after_averaging_repeats_per_series():
    rows = []
    for s in range(12):
        for repeat in (0, 1):
            rows.append(_row("floor", f"s{s}", repeat, repeat=repeat))  # mean 0.5 per series
            rows.append(_row("dup", f"s{s}", 3, repeat=repeat))
            rows.append(_row("quiet", f"s{s}", 1 - repeat, repeat=repeat))  # also mean 0.5
    out = {r["condition"]: r for r in against_floor(rows, "floor")}
    assert set(out) == {"dup", "quiet"}
    assert out["dup"]["excess_over_floor"] == 2.5 and out["dup"]["p_holm"] < 0.01
    assert out["quiet"]["excess_over_floor"] == 0.0 and out["quiet"]["p_value"] == 1.0
    assert out["dup"]["series"] == 12 and not math.isnan(out["dup"]["ci_low"])


def test_caas_is_compared_once_per_condition_with_repeats_averaged_per_series():
    rows = []
    for s in range(10):
        for repeat in range(3):
            rows.append(_row("dup", f"s{s}", 4, repeat=repeat, mitigation="none"))
            rows.append(_row("dup", f"s{s}", repeat % 2, repeat=repeat, mitigation="caas-PASK"))
    (only,) = paired(rows)
    assert (only["against"], only["series"]) == ("none", 10)
    assert only["mean_error_difference"] == pytest.approx(1 / 3 - 4)
    assert "repeat" not in only and only["p_holm"] < 0.01
