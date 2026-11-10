"""Experiment matrices expand into the conditions and tasks they say, and refuse what is wrong."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from vigil.pifa.matrix import array_ranges, build_matrix, expand_fault_sets, load_matrix
from vigil.pifa.stage1 import reference_of

CONFIGS = Path(__file__).resolve().parents[1] / "experiments" / "pifa" / "configs"


def test_the_pilot_expands_into_its_six_conditions_and_shares_one_reference_per_repeat():
    m = load_matrix(CONFIGS / "pilot.yaml")
    assert sorted(c.name for c in m.conditions) == [
        "u10-clean-alo",
        "u10-clean-eo",
        "u10-crash-alo",
        "u10-crash-eo",
        "u10-dup5-alo",
        "u10-dup5-eo",
    ]
    assert len({reference_of(c).run_id for c in m.conditions}) == 1
    runs = m.runs()
    assert len(runs) == 5 * (1 + 6)
    for repeat in range(5):
        batch = [c for c in runs if c.repeat == repeat]
        kinds = [
            "ref" if c.name.startswith("reference-") else "derived" if c.is_derived() else "run"
            for c in batch
        ]
        # A derived crash is built from its reference, so the reference must come first.
        assert kinds == ["ref"] + ["run"] * 4 + ["derived"] * 2


def test_the_crash_conditions_carry_the_delivery_mode_of_their_trace():
    m = load_matrix(CONFIGS / "pilot.yaml")
    by_name = {c.name: c for c in m.conditions}
    assert by_name["u10-crash-alo"].pipeline["delivery_mode"] == "at_least_once"
    assert by_name["u10-crash-eo"].pipeline["delivery_mode"] == "exactly_once"


def test_score_tasks_are_numbered_detector_major_so_an_array_index_names_one():
    m = load_matrix(CONFIGS / "pilot.yaml")
    tasks = m.score_tasks()
    assert len(tasks) == 3 * 7
    assert [t.index for t in tasks] == list(range(21))
    assert (tasks[0].detector, tasks[0].mitigation) == ("zscore", "none")
    assert (tasks[7].detector, tasks[7].mitigation) == ("zscore-point", "none")
    assert tasks[3].params == {"ttl_ms": 60000}


def test_first_repeat_references_run_once_per_selection_and_speed():
    m = load_matrix(CONFIGS / "equivalence.yaml")
    runs = m.runs()
    refs = [c for c in runs if c.name.startswith("reference-")]
    assert len(refs) == 3 and all(c.repeat == 0 for c in refs)
    assert sorted({c.pipeline["speedup"] for c in refs}) == [1, 5, 20]
    # dup5, late5 and (amendment 2026-11-09) stall10, each at 1x, 5x (second amendment) and
    # 20x, share those three.
    assert len(runs) == 3 + 9 * 5


def _spec(**over):
    spec = {
        "name": "t",
        "data": {"d": {"dataset": "tsb-ad-u", "limit": 1}},
        "faults": {"clean": []},
        "grid": [{"data": ["d"], "faults": ["clean"]}],
    }
    spec.update(over)
    return spec


def test_rates_become_labelled_fault_sets():
    sets = expand_fault_sets({"dup": {"template": {"type": "duplicate"}, "rates": [0.005, 0.2]}})
    assert [(s.label, s.faults[0]["rate"]) for s in sets["dup"]] == [
        ("dup0.5", 0.005),
        ("dup20", 0.2),
    ]


def test_a_crash_condition_mislabelled_against_its_trace_is_refused(tmp_path):
    trace = tmp_path / "t.json"
    trace.write_text(json.dumps({"delivery_mode": "at_least_once"}), encoding="utf-8")
    spec = _spec(faults={"crash": [{"type": "pipeline_crash", "trace": str(trace)}]})
    spec["grid"] = [{"data": ["d"], "faults": ["crash"]}]
    with pytest.raises(ValueError, match="recorded under at_least_once"):
        build_matrix(spec)


def test_two_different_cells_with_one_name_are_refused():
    same = _spec(grid=[{"data": ["d"], "faults": ["clean"]}] * 2)
    assert len(build_matrix(same).conditions) == 1  # identical cells collapse into one
    clash = _spec(
        faults={
            "dup": {"template": {"type": "duplicate"}, "rates": [0.05]},
            "dup5": [{"type": "late", "rate": 0.05}],
        },
        grid=[{"data": ["d"], "faults": ["dup", "dup5"]}],
    )
    with pytest.raises(ValueError, match="both named 'd-dup5'"):
        build_matrix(clash)


def test_unknown_keys_fail_loudly():
    with pytest.raises(ValueError, match="unknown matrix keys"):
        build_matrix(_spec(repeat=3))
    with pytest.raises(ValueError, match="unknown keys"):
        build_matrix(_spec(grid=[{"data": ["d"], "faults": ["clean"], "speed": [1]}]))
    with pytest.raises(ValueError, match="not defined"):
        build_matrix(_spec(grid=[{"data": ["d"], "faults": ["nope"]}]))


def _write_meta(run_dir, condition, delivered):
    from vigil.pifa.run_meta import config_hash

    run_dir.mkdir(parents=True, exist_ok=True)
    meta = {
        "config_hash": config_hash(condition.as_config()),
        "export": {"readings_delivered": delivered},
    }
    (run_dir / "run_meta.json").write_text(json.dumps(meta), encoding="utf-8")


def test_resume_skips_only_a_finished_run_with_readings(tmp_path):
    from vigil.pifa.matrix import run_is_done

    condition = load_matrix(CONFIGS / "pilot.yaml").conditions[0]
    run_dir = tmp_path / condition.run_id
    assert not run_is_done(run_dir, condition)  # never made
    run_dir.mkdir()
    (run_dir / "stream.parquet").write_bytes(b"")
    assert not run_is_done(run_dir, condition)  # partial: files but no run_meta.json
    (run_dir / "run_meta.json").write_text("{not json", encoding="utf-8")
    assert not run_is_done(run_dir, condition)  # unreadable
    _write_meta(run_dir, condition, delivered=0)
    assert not run_is_done(run_dir, condition)  # an empty capture is never done
    _write_meta(run_dir, condition, delivered=52874)
    assert run_is_done(run_dir, condition)


def test_resume_refuses_a_finished_run_of_a_different_config(tmp_path):
    from vigil.pifa.matrix import run_is_done

    a, b = load_matrix(CONFIGS / "pilot.yaml").conditions[:2]
    _write_meta(tmp_path / "r", b, delivered=10)
    with pytest.raises(ValueError, match="different config"):
        run_is_done(tmp_path / "r", a)


def test_task_indices_become_a_slurm_array_spec():
    assert array_ranges([0, 1, 2, 3, 4, 5, 6]) == "0-6"
    assert array_ranges([14, 7, 8, 20]) == "7-8,14,20"
    assert array_ranges([3]) == "3"
    # Detector-major numbering gives each detector of the pilot one contiguous array.
    tasks = load_matrix(CONFIGS / "pilot.yaml").score_tasks()
    by_detector: dict[str, list[int]] = {}
    for t in tasks:
        by_detector.setdefault(t.detector, []).append(t.index)
    assert {d: array_ranges(ix) for d, ix in by_detector.items()} == {
        "zscore": "0-6",
        "zscore-point": "7-13",
        "chronos-bolt-tiny": "14-20",
    }


def test_the_matrix_and_the_analysis_import_without_confluent_kafka():
    # Stage 2 runs on Explorer, where the Kafka client is not needed: it imports the matrix and
    # the analysis for their condition and reference logic only (ADR-083's build list).
    import subprocess
    import sys

    code = "\n".join(
        [
            "import sys",
            "for m in ('confluent_kafka', 'confluent_kafka.admin'):",
            "    sys.modules[m] = None",
            "import vigil.pifa.matrix, vigil.pifa.analysis, vigil.pifa.scoring.runner",
            "from vigil.pifa.stage1 import reference_of",
            "print('imported')",
        ]
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "imported"


# ADR-083's score section: mitigations by input level, three window-CAAS scoring runs (A on, A
# off, protection off) and two point-CAAS runs (P3 on and off).
_WINDOW = [
    "none",
    "reader-windows",
    "dedup-perfect",
    {"name": "dedup-ttl", "params": {"ttl_ms": 60000}},
    {"name": "dedup-content", "params": {"horizon_ms": 30000}},
    "gate",
    "allowed-lateness",
    "fixed-delay",
    "caas",
    {"name": "caas", "params": {"expected_from_cadence": False}},
    {"name": "caas", "params": {"protect": False}},
]
_RAW = [
    "none",
    "dedup-perfect",
    {"name": "dedup-ttl", "params": {"ttl_ms": 60000}},
    {"name": "dedup-content", "params": {"horizon_ms": 30000}},
    "gate",
    "point-reorder",
    "caas",
    {"name": "caas", "params": {"point_protect": False}},
]


def _draft(mitigations, shards=1) -> dict:
    return {
        "name": "draft",
        "data": {"d": {"dataset": "tsb-ad-u", "split": "eval", "series": ["x"]}},
        "faults": {"clean": []},
        "grid": [{"data": ["d"], "faults": ["clean"]}],
        "score": {
            "detectors": ["zscore", "zscore-point", "chronos-bolt-tiny"],
            "mitigations": mitigations,
            "shards": shards,
        },
    }


def test_mitigations_listed_per_input_level_give_each_detector_its_own():
    by_level = {"aggregate": _WINDOW, "sequence": _WINDOW, "raw": _RAW}
    tasks = build_matrix(_draft(by_level)).score_tasks()
    assert len(tasks) == 30
    assert [t.index for t in tasks] == list(range(30))  # still detector-major
    window = {"zscore", "chronos-bolt-tiny"}
    assert not [t for t in tasks if t.mitigation == "point-reorder" and t.detector in window]
    point = {t.mitigation for t in tasks if t.detector == "zscore-point"}
    assert point.isdisjoint({"reader-windows", "allowed-lateness", "fixed-delay"})
    assert "point-reorder" in point
    assert sum(t.detector == "zscore-point" for t in tasks) == 8
    assert sum(t.detector == "zscore" for t in tasks) == 11
    # Shards multiply the array, not the pairs.
    sharded = build_matrix(_draft(by_level, shards=3)).score_tasks()
    assert len(sharded) == 90
    assert len({(t.detector, t.mitigation, json.dumps(t.params)) for t in sharded}) == 30


def test_a_plain_mitigation_list_still_applies_to_every_detector():
    tasks = build_matrix(_draft(["none", "gate"])).score_tasks()
    assert len(tasks) == 6


def test_a_level_without_a_list_or_an_unknown_level_fails_loudly():
    with pytest.raises(ValueError, match="sequence"):
        build_matrix(_draft({"aggregate": _WINDOW, "raw": _RAW})).score_tasks()
    with pytest.raises(ValueError, match="window"):
        build_matrix(_draft({"window": _WINDOW, "raw": _RAW})).score_tasks()
