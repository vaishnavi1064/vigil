"""The CAAS sensitivity sweep: its config, and ADR-071's selection rule as amended 2026-11-09."""

from __future__ import annotations

from pathlib import Path

import pytest

from vigil.caas.config import CAASConfig
from vigil.pifa.analysis import OK, sensitivity_table
from vigil.pifa.matrix import build_matrix, load_matrix

CONFIGS = Path(__file__).resolve().parents[1] / "experiments" / "pifa" / "configs"
SWEEP = {"kappa": [0.0, 1.0, 2.0], "horizon_ms": [10_000, 30_000]}


def _spec(**extra):
    return {
        "name": "m",
        "data": {"d": {"dataset": "tsb-ad-u", "split": "tuning", "series": ["s"]}},
        "grid": [{"data": ["d"], "faults": ["clean"]}],
        **extra,
    }


def test_a_matrix_admits_a_sweep_and_rejects_an_unknown_setting_in_it():
    assert build_matrix(_spec(sweep=SWEEP)).sweep == SWEEP
    assert build_matrix(_spec()).sweep is None
    with pytest.raises(ValueError, match="unknown CAAS setting"):
        build_matrix(_spec(sweep={"alpha": [1]}))


def test_a_sensitivity_analysis_needs_a_sweep():
    with pytest.raises(ValueError, match="no sweep"):
        build_matrix(_spec(analyze={"grid": "sensitivity"}))


def test_analyze_out_moves_the_results_and_only_names_a_directory():
    assert build_matrix(_spec()).results_name == "m"
    assert build_matrix(_spec(analyze={"out": "sensitivity"})).results_name == "sensitivity"
    with pytest.raises(ValueError, match="analyze.out"):
        build_matrix(_spec(analyze={"out": "../caas_v2_val"}))


def test_the_sweep_config_reuses_caas_v2_vals_runs_exactly_and_writes_elsewhere():
    sweep = load_matrix(CONFIGS / "sensitivity.yaml")
    val = load_matrix(CONFIGS / "caas_v2_val.yaml")
    assert sweep.name == val.name
    assert [c.as_config() for c in sweep.runs()] == [c.as_config() for c in val.runs()]
    assert sweep.results_name == "sensitivity"
    assert sweep.score["detectors"] == ["zscore", "zscore-point", "chronos-bolt-tiny"]
    assert "cadence_k" not in sweep.sweep and "cadence_max_cv" not in sweep.sweep


def test_with_p2_off_the_point_path_reads_neither_kappa_nor_the_trailing_span():
    base = CAASConfig().point_reads()
    assert CAASConfig(kappa=4.0).point_reads() == base
    assert CAASConfig(point_trailing_n=50, confirm_completeness=0.9).point_reads() == base
    assert CAASConfig(horizon_ms=10_000).point_reads() != base
    on = CAASConfig(point_trailing=True)
    assert CAASConfig(point_trailing=True, kappa=4.0).point_reads() != on.point_reads()


def _cells(
    setting,
    errors,
    *,
    delay=10_000.0,
    detectors=("zscore", "chronos-bolt-tiny"),
    series=24,
    runs=("tun24-dup5-eo-r0", "tun24-stall10-eo-r0"),
):
    """One per-series row per (run, detector, series); `errors(series index)` per cell."""
    return [
        {
            "condition": run.rsplit("-r", 1)[0],
            "run_id": run,
            "is_reference": False,
            "detector": det,
            "mitigation": setting,
            "series_id": f"s{i:02d}",
            "pipeline_false_alarms": errors(i),
            "pipeline_missed": 0,
            "time_to_confirmed_alert_ms": delay,
            "status": OK,
        }
        for run in runs
        for det in detectors
        for i in range(series)
    ]


def _window(table):
    return {r["setting"]: r for r in table if r["level"] == "window"}


def test_errors_are_summed_per_series_over_runs_and_both_window_detectors():
    rows = _cells("caas-PASK", lambda i: 1)
    (default,) = [r for r in sensitivity_table(rows, SWEEP) if r["setting"] == "caas-PASK"]
    # 2 runs x 2 detectors x 1 error, over 24 series; a constant has a zero-width interval.
    assert default["errors_total"] == 96 and default["series"] == 24 and default["cells"] == 96
    assert default["errors_ci_low"] == default["errors_ci_high"] == pytest.approx(96)


def test_the_default_is_kept_while_its_interval_overlaps_the_best_even_if_slower():
    noisy = lambda i: i % 4  # noqa: E731 - mean 1.5, wide interval
    rows = _cells("caas-PASK", noisy, delay=30_000.0)
    rows += _cells("caas-PASK-kappa2.0", lambda i: (i + 1) % 4, delay=5_000.0)
    rows += _cells("caas-PASK-kappa0.0", lambda i: max(0, i % 4 - 1), delay=20_000.0)
    table = _window(sensitivity_table(rows, SWEEP))
    assert table["caas-PASK-kappa0.0"]["errors_total"] < table["caas-PASK"]["errors_total"]
    assert table["caas-PASK"]["overlaps_best"]
    assert [s for s, r in table.items() if r["chosen"]] == ["caas-PASK"]


def test_when_the_default_is_clearly_beaten_time_to_confirm_ranks_the_others():
    rows = _cells("caas-PASK", lambda i: 6, delay=1_000.0)  # fastest, but far worse
    rows += _cells("caas-PASK-kappa0.0", lambda i: i % 2, delay=40_000.0)  # fewest errors
    rows += _cells("caas-PASK-kappa2.0", lambda i: (i + 1) % 2, delay=9_000.0)  # overlaps it
    rows += _cells("caas-PASK-horizon_ms10000", lambda i: 3, delay=500.0)  # no overlap
    table = _window(sensitivity_table(rows, SWEEP))
    assert not table["caas-PASK"]["overlaps_best"]
    assert not table["caas-PASK-horizon_ms10000"]["overlaps_best"]
    assert [s for s, r in table.items() if r["chosen"]] == ["caas-PASK-kappa2.0"]


def test_a_setting_missing_cells_is_incomplete_and_never_chosen():
    rows = _cells("caas-PASK", lambda i: 3)
    rows += _cells("caas-PASK-kappa0.0", lambda i: 0, series=20)
    table = _window(sensitivity_table(rows, SWEEP))
    assert table["caas-PASK-kappa0.0"]["status"] == "incomplete"
    assert table["caas-PASK"]["chosen"]


def test_point_rows_a_point_detector_cannot_feel_are_no_effect_and_never_chosen():
    point = dict(detectors=("zscore-point",))
    rows = _cells("caas-pt-PS", lambda i: 4, **point)
    rows += _cells("caas-pt-PS-kappa0.0", lambda i: 0, **point)  # inert with P2 off
    rows += _cells("caas-pt-PS-horizon_ms10000", lambda i: 3, **point)
    table = {r["setting"]: r for r in sensitivity_table(rows, SWEEP) if r["level"] == "point"}
    assert table["caas-pt-PS-kappa0.0"]["effect"] == "no effect"
    assert table["caas-pt-PS-horizon_ms10000"]["effect"] == "live"
    assert table["caas-pt-PS"]["effect"] == "default"
    assert not table["caas-pt-PS-kappa0.0"]["chosen"]
    assert {r["level"] for r in sensitivity_table(rows, SWEEP)} == {"point"}
