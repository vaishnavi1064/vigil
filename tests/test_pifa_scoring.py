"""The offline scorer: parity with the job, the sequence path, gating, resumption, thresholds."""

from __future__ import annotations

import json
import math
import random

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from flink_job_harness import KeyedHarness, load_job
from vigil.pifa.inputs import InputLevel
from vigil.pifa.scoring.calibration import calibrate, series_level
from vigil.pifa.scoring.detectors import (
    AggregateZScore,
    PointZScore,
    SequenceSettings,
    _SequenceDetector,
    build_detector,
)
from vigil.pifa.scoring.runner import SeriesData, run_scoring, score_series

JOB = load_job()


def window_row(i, ts, values, *, channel="s", series="s", kind="fire", score=None, **signals):
    return {
        "series_id": series,
        "channel": channel,
        "start_ms": ts[0] if ts else 0,
        "end_ms": (ts[-1] + 1_000) if ts else 1,
        "kind": kind,
        "revision": 0,
        "ts": list(ts),
        "values": list(values),
        "score": score,
        "operator_ms": 0,
        "watermark_ms": 0,
        "attempt": 0,
        "delivered_ms": i,
        "arrival_index": i,
        "completeness": 1.0,
        "expected": len(ts),
        "observed": len(set(ts)),
        "duplicate_suspects": 0,
        "late_in_span": 0,
        "watermark_lag_ms": 0.0,
        "recovery_in_progress": False,
        **signals,
    }


def test_the_offline_zscore_reproduces_the_jobs_own_scores_window_by_window():
    fn = JOB.WindowedZScore(
        window_ms=30_000,
        slide_ms=10_000,
        decay=0.995,
        warmup=120,
        min_points=8,
        windows=JOB.OutputTag("windows"),
    )
    harness = KeyedHarness(fn)
    rng = random.Random(3)
    for i, ts in enumerate(range(0, 900_001, 500)):
        harness.send("s", i + 1, ts, rng.gauss(0, 1) + (5 if 400_000 <= ts < 420_000 else 0))
        harness.advance(ts - 5_000)
    rows = [window_row(i, w["ts"], w["v"], score=w["score"]) for i, w in enumerate(harness.windows)]
    scored = score_series(AggregateZScore(), SeriesData("s", rows, []))
    compared = 0
    for row, out in zip(rows, scored, strict=True):
        if row["score"] is None:
            assert math.isnan(out["score"])
        else:
            assert out["score"] == pytest.approx(row["score"], abs=1e-9)
            compared += 1
    assert compared > 50


def test_the_point_zscore_scores_before_it_learns():
    det = PointZScore(warmup_samples=3)

    class Reading:
        def __init__(self, v):
            self.channel, self.value = "a", v

    for v in (1.0, 2.0, 1.0):
        assert det.score(Reading(v)) is None
        det.update(Reading(v))
    assert det.score(Reading(1.3)) == pytest.approx(
        abs(1.3 - det._refs["a"].mean) / det._refs["a"].stddev
    )


class FakeForecaster(_SequenceDetector):
    """Scores a window as the number of non-NaN context buckets: makes context visible."""

    def __init__(self, settings):
        super().__init__("fake", settings)
        self.batches = []

    def _score_chunk(self, inputs):
        self.batches.append(len(inputs))
        return [float(np.count_nonzero(~np.isnan(x.context))) for x in inputs]


def sequence_rows(n=12):
    return [
        window_row(i, list(range(i * 10_000, i * 10_000 + 10_000, 1_000)), [float(i)] * 10)
        for i in range(n)
    ]


def test_sequence_windows_are_batched_and_cold_ones_left_unscored():
    settings = SequenceSettings(
        bucket_ms=1_000, context_buckets=50, min_context_buckets=30, batch_size=4
    )
    det = FakeForecaster(settings)
    out = score_series(det, SeriesData("s", sequence_rows(), []), settings=settings)
    scores = [r["score"] for r in out]
    assert all(math.isnan(s) for s in scores[:3])  # under 30 buckets of history
    assert scores[3] == 30.0 and scores[-1] == 50.0
    assert det.batches == [4, 4, 1]


def test_a_gated_window_never_enters_the_history_later_contexts_are_built_from():
    settings = SequenceSettings(bucket_ms=1_000, context_buckets=50, min_context_buckets=1)
    rows = sequence_rows()
    gate = lambda r: r["arrival_index"] != 5  # noqa: E731
    gated = score_series(
        FakeForecaster(settings), SeriesData("s", rows, []), update_gate=gate, settings=settings
    )
    open_ = score_series(FakeForecaster(settings), SeriesData("s", rows, []), settings=settings)
    assert gated[6]["score"] == open_[6]["score"] - 10  # window 5's ten buckets are missing


def test_scoring_resumes_and_rescoring_happens_only_when_the_inputs_change(tmp_path):
    run = tmp_path / "run-r0"
    run.mkdir()
    rows = sequence_rows(20)
    for r in rows:
        r["series_id"] = r["channel"] = "only"
    pq.write_table(pa.Table.from_pylist(rows), run / "windows.parquet")
    pq.write_table(
        pa.table(
            {"series_id": pa.array([], pa.string()), "arrival_index": pa.array([], pa.int64())}
        ),
        run / "stream.parquet",
    )
    (run / "run_meta.json").write_text(json.dumps({"config_hash": "abc"}))
    first = run_scoring(run, "zscore", out_root=tmp_path / "scores")
    again = run_scoring(run, "zscore", out_root=tmp_path / "scores")
    assert (first.series_scored, again.series_scored, again.series_skipped) == (1, 0, 1)
    (run / "run_meta.json").write_text(json.dumps({"config_hash": "changed"}))
    assert run_scoring(run, "zscore", out_root=tmp_path / "scores").series_scored == 1


def test_a_redone_run_with_the_same_condition_but_new_content_is_scored_again(tmp_path):
    # A re-derived crash run keeps its condition, so its config hash; only its content moves.
    run = tmp_path / "run-r0"
    run.mkdir()
    rows = sequence_rows(20)
    for r in rows:
        r["series_id"] = r["channel"] = "only"

    def export(rows):
        pq.write_table(pa.Table.from_pylist(rows), run / "windows.parquet")
        pq.write_table(
            pa.table(
                {"series_id": pa.array([], pa.string()), "arrival_index": pa.array([], pa.int64())}
            ),
            run / "stream.parquet",
        )

    export(rows)
    (run / "run_meta.json").write_text(json.dumps({"config_hash": "same"}))
    first = run_scoring(run, "zscore", out_root=tmp_path / "scores")
    assert run_scoring(run, "zscore", out_root=tmp_path / "scores").series_skipped == 1
    rows[7]["values"] = [v + 9.0 for v in rows[7]["values"]]
    export(rows)
    redone = run_scoring(run, "zscore", out_root=tmp_path / "scores")
    assert (first.series_scored, redone.series_scored, redone.series_skipped) == (1, 1, 0)


def test_every_scored_unit_names_the_commit_and_device_that_scored_it(tmp_path, monkeypatch):
    from vigil.pifa import run_meta
    from vigil.pifa.scoring import runner

    run = tmp_path / "run-r0"
    run.mkdir()
    rows = sequence_rows(20)
    for r in rows:
        r["series_id"] = r["channel"] = "only"
    pq.write_table(pa.Table.from_pylist(rows), run / "windows.parquet")
    pq.write_table(
        pa.table(
            {"series_id": pa.array([], pa.string()), "arrival_index": pa.array([], pa.int64())}
        ),
        run / "stream.parquet",
    )
    (run / "run_meta.json").write_text(json.dumps({"config_hash": "c"}))
    monkeypatch.setattr(runner, "code_commit", lambda: "f" * 40)
    run_scoring(run, "zscore", out_root=tmp_path / "scores")
    (marker,) = (tmp_path / "scores").rglob("*.done.json")
    recorded = json.loads(marker.read_text())
    assert (recorded["commit"], recorded["device"]) == ("f" * 40, "cpu")
    # An archived tree on Explorer has no .git; the shipped COMMIT file names it instead.
    monkeypatch.setattr(run_meta, "REPO", tmp_path)
    monkeypatch.setattr(run_meta, "_git", lambda *args: None)
    assert run_meta.code_commit() is None
    (tmp_path / "COMMIT").write_text("a" * 40 + "\n")
    assert run_meta.code_commit() == "a" * 40


def test_thresholds_come_from_the_training_span_of_the_reference_only():
    rows = [{"start_ms": t, "end_ms": t + 10, "score": float(t)} for t in range(0, 1_000, 10)]
    th = calibrate(rows, detector="d", series_id="s", train_end_ms=500, q=0.5, min_units=10)
    assert th.basis == "train_span" and th.units == 50
    assert th.threshold == pytest.approx(
        np.quantile([float(t) for t in range(0, 500, 10) if t + 10 <= 500], 0.5)
    )


def test_a_short_training_span_falls_back_to_the_whole_reference_and_says_so():
    rows = [{"start_ms": t, "end_ms": t + 10, "score": 1.0} for t in range(0, 300, 10)]
    th = calibrate(rows, detector="d", series_id="s", train_end_ms=50, q=0.9, min_units=10)
    assert th.basis == "whole_reference" and th.units == 30
    assert calibrate([], detector="d", series_id="s", train_end_ms=0).basis == "none"


def test_a_multivariate_series_is_scored_at_its_most_anomalous_channel():
    rows = [
        {"start_ms": 0, "end_ms": 10, "score": 1.0},
        {"start_ms": 0, "end_ms": 10, "score": 7.0},
        {"start_ms": 10, "end_ms": 20, "score": math.nan},
    ]
    assert series_level(rows) == {(0, 10): 7.0}


def test_every_named_detector_builds_and_declares_its_level():
    levels = {
        name: build_detector(name).level
        for name in ("zscore", "zscore-point", "chronos-bolt-tiny", "timesfm-2.5", "moment-large")
    }
    assert levels["zscore"] is InputLevel.AGGREGATE
    assert levels["zscore-point"] is InputLevel.RAW
    assert {levels["chronos-bolt-tiny"], levels["timesfm-2.5"], levels["moment-large"]} == {
        InputLevel.SEQUENCE
    }
    with pytest.raises(ValueError):
        build_detector("isolation-forest")


@pytest.mark.slow
def test_chronos_bolt_tiny_scores_a_level_shift_above_its_noise():
    pytest.importorskip("chronos")
    settings = SequenceSettings(
        bucket_ms=1_000, context_buckets=64, min_context_buckets=32, batch_size=8
    )
    rng = np.random.default_rng(0)
    rows = []
    for i in range(12):
        ts = list(range(i * 10_000, i * 10_000 + 10_000, 1_000))
        shift = 8.0 if i == 10 else 0.0
        rows.append(window_row(i, ts, list(rng.normal(0, 1, 10) + shift)))
    out = score_series(
        build_detector("chronos-bolt-tiny", settings), SeriesData("s", rows, []), settings=settings
    )
    scored = [r["score"] for r in out if not math.isnan(r["score"])]
    assert out[10]["score"] == max(scored)
