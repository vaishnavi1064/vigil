"""ADR-083's Holm families: a floor per late policy, the ablation compared only with its own
variants, RQ4 compared only with the baselines, and batches pooled back into one condition."""

from __future__ import annotations

import json

import pytest

from vigil.caas.config import CAASConfig
from vigil.caas.scoring import CAASMitigation
from vigil.pifa.analysis import OK, against_floor, decision_settings, paired
from vigil.pifa.scoring.runner import mitigation_dir


def cell(condition, detector, mitigation, errors, *, series="s0", late_policy="drop"):
    return {
        "condition": condition,
        "run_id": f"{condition}-r0",
        "repeat": 0,
        "is_reference": False,
        "detector": detector,
        "mitigation": mitigation,
        "series_id": series,
        "status": OK,
        "late_policy": late_policy,
        "pipeline_false_alarms": errors,
        "pipeline_missed": 0,
        "detected": 1,
    }


SERIES = [f"s{i}" for i in range(6)]


# -- (a) a floor per late policy, a family per block ----------------------------------------


def test_a_late_policy_block_is_tested_against_its_own_floor_in_its_own_family():
    rows = []
    for s in SERIES:
        rows.append(cell("d-clean-eo", "zscore", "none", 0, series=s))
        rows.append(cell("d-dup5-eo", "zscore", "none", 2, series=s))
        rows.append(cell("d-late10-eo", "zscore", "none", 3, series=s))
        for policy in ("rescore", "buffer"):
            rows.append(
                cell(f"d-clean-eo-{policy}", "zscore", "none", 1, series=s, late_policy=policy)
            )
            rows.append(
                cell(f"d-late10-eo-{policy}", "zscore", "none", 4, series=s, late_policy=policy)
            )
    floors = {"drop": "d-clean-eo", "rescore": "d-clean-eo-rescore", "buffer": "d-clean-eo-buffer"}
    out = against_floor(rows, floors)
    blocks = {(r["block"], r["condition"], r["floor"]) for r in out}
    assert blocks == {
        ("drop", "d-dup5-eo", "d-clean-eo"),
        ("drop", "d-late10-eo", "d-clean-eo"),
        ("rescore", "d-late10-eo-rescore", "d-clean-eo-rescore"),
        ("buffer", "d-late10-eo-buffer", "d-clean-eo-buffer"),
    }
    # The secondary conditions never enter the primary family, so they never share its Holm
    # correction: two members in drop, one each in rescore and buffer.
    primary = [r for r in out if r["block"] == "drop"]
    assert {r["condition"] for r in primary} == {"d-dup5-eo", "d-late10-eo"}
    rescore = next(r for r in out if r["block"] == "rescore")
    assert rescore["excess_over_floor"] == 3 and rescore["p_holm"] == rescore["p_value"]


def test_one_floor_name_still_tests_every_condition_against_it():
    rows = [cell(c, "zscore", "none", e, series=s) for s in SERIES for c, e in (("f", 0), ("x", 1))]
    (only,) = against_floor(rows, "f")
    assert only["condition"] == "x" and only["excess_over_floor"] == 1


# -- (b) the ablation against its own variants; RQ4 against the baselines -------------------


WINDOW_VARIANTS = ["caas-ASK", "caas-PSK", "caas-PAK", "caas-PAS", "caas-none"]


def _point_variants():
    from vigil.caas.sweeps import point_ablation_grid

    labels = {CAASConfig(**g).point_label for g in point_ablation_grid()}
    labels.discard("caas-pt-PS")
    return sorted(labels)


def _rows_for(detector, mitigations):
    return [
        cell("d-dup5-eo", detector, m, i % 3, series=s)
        for s in SERIES
        for i, m in enumerate(mitigations)
    ]


def test_the_ablation_family_holds_only_caas_variants_five_for_windows_seven_for_points():
    baselines = ["none", "reader-windows", "gate", "dedup-perfect"]
    window = _rows_for("zscore", ["caas-PASK", *WINDOW_VARIANTS, *baselines])
    point = _rows_for("zscore-point", ["caas-pt-PS", *_point_variants(), "none", "point-reorder"])
    out = paired(window + point, family="ablation")
    by_detector = {}
    for r in out:
        by_detector.setdefault(r["detector"], set()).add(r["against"])
    assert by_detector["zscore"] == set(WINDOW_VARIANTS)
    assert len(by_detector["zscore-point"]) == 7
    assert all(a.startswith("caas-pt-") for a in by_detector["zscore-point"])


def test_rq4_compares_caas_with_the_baselines_only_six_for_zscore_point():
    point_baselines = [
        "none",
        "dedup-perfect",
        "dedup-ttl",
        "dedup-content",
        "gate",
        "point-reorder",
    ]
    rows = _rows_for("zscore-point", ["caas-pt-PS", *point_baselines, "caas-pt-none"])
    out = paired(rows, family="baselines")
    assert {r["against"] for r in out} == set(point_baselines)
    assert len(out) == 6


def test_the_one_off_grid_decides_the_six_window_settings_from_three_scoring_runs(tmp_path):
    def labels(**params):
        d = tmp_path / mitigation_dir("caas", CAASMitigation(**params).scoring_params)
        d.mkdir(exist_ok=True)
        meta = {
            "mitigation": "caas",
            "level": "aggregate",
            "scoring_params": CAASMitigation(**params).scoring_params,
        }
        (d / "mitigation.json").write_text(json.dumps(meta), encoding="utf-8")
        return {label for label, _ in decision_settings(d, "oneoff", None)}

    on = labels()
    a_off = labels(expected_from_cadence=False)
    s_off = labels(protect=False)
    assert on == {"caas-PASK", "caas-ASK", "caas-PSK"}
    assert a_off == {"caas-PAS"}
    assert s_off == {"caas-PAK", "caas-none"}
    assert len(on | a_off | s_off) == 6


# -- (c) batches pooled back into one condition, each series against its batch's floor ------


def test_batches_are_pooled_into_one_condition_with_each_series_against_its_own_floor():
    from vigil.pifa.analysis import pool_batches

    rows = []
    for batch, offset in (("b1", 0), ("b2", 3)):
        for s in SERIES[offset : offset + 3]:
            rows.append(
                cell(f"{batch}-clean-eo", "zscore", "none", 1 if batch == "b2" else 0, series=s)
            )
            rows.append(cell(f"{batch}-dup5-eo", "zscore", "none", 2, series=s))
    pooled = pool_batches(rows)
    assert {r["condition"] for r in pooled} == {"clean-eo", "dup5-eo"}
    assert {r["batch"] for r in pooled} == {"b1", "b2"}
    (only,) = against_floor(pooled, "clean-eo")
    assert only["series"] == 6
    assert only["excess_over_floor"] == pytest.approx((3 * 2 + 3 * 1) / 6)


def test_a_series_in_two_batches_is_refused():
    from vigil.pifa.analysis import pool_batches

    rows = [cell("b1-dup5-eo", "zscore", "none", 2), cell("b2-dup5-eo", "zscore", "none", 2)]
    with pytest.raises(ValueError, match="s0"):
        pool_batches(rows)
