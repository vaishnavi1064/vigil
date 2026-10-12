"""Detector input levels: raw, aggregate and sequence, built causally from delivered streams.

Also pins that the job's fired-window records are exactly what its own detector scored, by
running the job's process function under the harness.
"""

from __future__ import annotations

import json
import math
import random

import numpy as np
import pytest

from flink_job_harness import KeyedHarness, load_job
from vigil.pifa.inputs import (
    FiredWindow,
    InputLevel,
    SequenceContexts,
    aggregates,
    forwarded_points,
    parse_window,
    sequence_inputs,
)
from vigil.pifa.observe import Observation

JOB = load_job()


def window(start, ts, values, kind="fire", arrival=0, channel="a", end=None):
    return FiredWindow(
        channel=channel,
        start_ms=start,
        end_ms=end if end is not None else start + 30_000,
        kind=kind,
        revision=0,
        ts=tuple(ts),
        values=tuple(values),
        score=None,
        operator_ms=0,
        watermark_ms=0,
        attempt=0,
        delivered_ms=arrival,
        arrival_index=arrival,
    )


def obs(seq, disp, arrival):
    return Observation(
        "a", seq, seq * 1_000, float(seq), 0, 0, disp, False, 0, 0, arrival, 0, arrival, arrival
    )


def test_the_levels_are_named():
    assert {level.value for level in InputLevel} == {"raw", "aggregate", "sequence"}


def test_a_window_record_round_trips_and_a_ragged_one_is_refused():
    raw = json.dumps(
        {
            "channel": "a",
            "start": 0,
            "end": 30_000,
            "kind": "refire",
            "revision": 0,
            "ts": [1_000, 2_000],
            "v": [1.0, 2.5],
            "score": 3.2,
            "op_ms": 7,
            "wm": 25_000,
            "attempt": 1,
        }
    )
    w = parse_window(raw, delivered_ms=9, arrival_index=4)
    assert (w.kind, w.ts, w.values, w.score, w.attempt) == (
        "refire",
        (1_000, 2_000),
        (1.0, 2.5),
        3.2,
        1,
    )
    ragged = json.loads(raw) | {"v": [1.0]}
    assert parse_window(json.dumps(ragged), delivered_ms=0, arrival_index=0) is None


def test_raw_level_is_what_the_pipeline_forwarded_including_redeliveries():
    stream = [obs(1, "in", 0), obs(2, "dropped", 1), obs(3, "side", 2), obs(1, "in", 3)]
    stream.append(obs(4, "partial", 4))
    got = forwarded_points(reversed(stream))
    assert [(o.seq, o.arrival_index) for o in got] == [(1, 0), (1, 3), (4, 4)]


def test_aggregates_see_a_duplicate_as_a_repeat_and_a_heavier_mean():
    w = window(0, [1_000, 2_000, 2_000, 3_000], [1.0, 9.0, 9.0, 1.0])
    a = aggregates(w)
    assert (a.count, a.distinct_points) == (4, 3)
    assert a.mean == pytest.approx(5.0)
    assert a.rate_per_s == pytest.approx(4 / 30)
    empty = aggregates(window(0, [], []))
    assert empty.count == 0 and math.isnan(empty.mean)


def test_a_context_is_the_bucketed_history_strictly_before_the_window():
    builder = SequenceContexts(bucket_ms=1_000, context_buckets=4)
    builder.observe(window(0, [0, 1_000, 2_000, 3_000, 4_000], [0.0, 1.0, 2.0, 3.0, 4.0]))
    ctx = builder.context(window(4_000, [], []))
    assert ctx.tolist() == [0.0, 1.0, 2.0, 3.0]  # 4,000 is inside the window, not before it


def test_missing_buckets_are_nan_or_carried_forward():
    nan_builder = SequenceContexts(1_000, 4, missing="nan")
    ffill_builder = SequenceContexts(1_000, 4, missing="ffill")
    w = window(0, [0, 3_000], [5.0, 7.0])
    nan_builder.observe(w)
    ffill_builder.observe(w)
    target = window(4_000, [], [])
    assert np.isnan(nan_builder.context(target)[1:3]).all()
    assert ffill_builder.context(target).tolist() == [5.0, 5.0, 5.0, 7.0]


def test_overlapping_windows_are_not_counted_once_per_window_but_a_real_duplicate_is():
    builder = SequenceContexts(1_000, 3)
    builder.observe(window(0, [0, 1_000, 2_000], [1.0, 1.0, 1.0]))
    # The next window overlaps and repeats 1,000 and 2,000, one of them duplicated.
    builder.observe(window(1_000, [1_000, 2_000, 2_000, 3_000], [1.0, 1.0, 4.0, 1.0]))
    ctx = builder.context(window(3_000, [], []))
    assert ctx.tolist() == [1.0, 1.0, 2.5]


def test_a_thinner_refire_does_not_erase_earlier_evidence():
    builder = SequenceContexts(1_000, 3)
    builder.observe(window(0, [0, 1_000, 2_000], [1.0, 2.0, 3.0]))
    builder.observe(window(0, [2_000], [3.0], kind="refire"))
    assert builder.context(window(3_000, [], [])).tolist() == [1.0, 2.0, 3.0]


def test_sequence_inputs_are_causal():
    early = window(0, [0, 1_000], [1.0, 2.0], arrival=0, end=2_000)
    scored = window(2_000, [2_000], [3.0], arrival=1, end=3_000)
    late = window(0, [0, 1_000], [100.0, 100.0], arrival=2, end=2_000)  # delivered after
    contexts = {
        i.window.arrival_index: i.context
        for i in sequence_inputs([late, scored, early], bucket_ms=1_000, context_buckets=2)
    }
    assert contexts[1].tolist() == [1.0, 2.0]


# -- the job's own window records ---------------------------------------------------------


def job(policy="drop", lateness_ms=30_000):
    return JOB.WindowedZScore(
        window_ms=30_000,
        slide_ms=10_000,
        decay=0.995,
        warmup=120,
        min_points=8,
        late_policy=policy,
        windows=JOB.OutputTag("windows"),
        allowed_lateness_ms=lateness_ms,
    )


def run(harness, until_ms=120_000, late=None):
    rng = random.Random(4)
    for i, ts in enumerate(range(0, until_ms + 1, 1_000)):
        harness.send("a", i + 1, ts, rng.gauss(0.0, 1.0))
        harness.advance(ts - 5_000)
        if late is not None and ts == 95_000:
            harness.send("a", 9_999, late, 40.0)


def test_every_fired_window_is_recorded_with_the_score_the_job_emitted():
    harness = KeyedHarness(job())
    run(harness)
    scored = {(s["window_start_ms"]): s["score"] for s in harness.scores}
    recorded = {w["start"]: w for w in harness.windows}
    assert set(scored) <= set(recorded)
    for start, score in scored.items():
        assert recorded[start]["score"] == pytest.approx(score)
        assert len(recorded[start]["ts"]) == len(recorded[start]["v"])
    # Windows the job did not score (warm-up, or thin at the very start) are still recorded.
    assert any(w["score"] is None for w in harness.windows)
    assert all(w["kind"] == "fire" for w in harness.windows)


def test_a_rescore_refire_is_recorded_as_a_refire():
    harness = KeyedHarness(job("rescore"))
    rng = random.Random(1)
    for i, ts in enumerate(range(0, 95_001, 1_000)):
        harness.send("a", i + 1, ts, rng.gauss(0.0, 1.0))
        harness.advance(ts - 5_000)
    harness.send("a", 9_999, 75_000, 40.0)
    harness.send("a", 10_000, 96_000, 0.0)
    harness.advance(91_000)
    refires = [w for w in harness.windows if w["kind"] == "refire"]
    assert [w["start"] for w in refires] == [50_000]


def test_a_buffer_revision_is_recorded_with_its_revision_number_and_the_late_member():
    harness = KeyedHarness(job("buffer"))
    rng = random.Random(1)
    for i, ts in enumerate(range(0, 95_001, 1_000)):
        harness.send("a", i + 1, ts, rng.gauss(0.0, 1.0))
        harness.advance(ts - 5_000)
    harness.send("a", 9_999, 75_000, 40.0)
    revisions = [w for w in harness.windows if w["kind"] == "revision"]
    assert sorted(w["end"] for w in revisions) == [80_000, 90_000]
    assert all(w["revision"] == 1 and 75_000 in w["ts"] for w in revisions)
