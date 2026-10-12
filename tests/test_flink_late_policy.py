"""The Flink job's handling of late readings, run on the job's own code.

`tests/flink_job_harness.py` loads `flink/scoring_job.py` itself and drives its process
function under emulated keyed-timer semantics, so these tests exercise the code the cluster
runs rather than a transcription of it. What is pinned here (ADR-059, ADR-061):

1. **`drop` is the default and never fires a closed window.** A late reading joins only the
   windows the watermark has not closed; with none left it is dropped (or, under
   `side_output`, marked for the side output).
2. **`rescore`, the original behaviour, can score a window twice, unflagged.** A late
   reading that lands while no timer is pending registers a timer the watermark has already
   passed, which fires on the next watermark and re-scores a closed window on fewer points.
   Found on the cluster (eight re-scored windows on a run with no crash), reproduced here.
3. **`buffer` re-scores on purpose, and says so.** A closed window inside the allowed
   lateness is scored again with the late reading included, against the reference as it
   stood when the window first fired, and emitted with a `revision` number.
"""

from __future__ import annotations

import math
import random
from collections import Counter

import pytest

from flink_job_harness import KeyedHarness, load_job
from vigil.detectors.zscore import RollingZScoreDetector
from vigil.readings import Reading
from vigil.windows import SlidingWindowAssigner

JOB = load_job()


def job_function(late_policy: str = "drop", observe: bool = True, lateness_ms: int = 30_000):
    return JOB.WindowedZScore(
        window_ms=30_000,
        slide_ms=10_000,
        decay=0.995,
        warmup=120,
        min_points=8,
        late_policy=late_policy,
        observed=JOB.OutputTag("observed") if observe else None,
        allowed_lateness_ms=lateness_ms,
    )


def in_order(harness: KeyedHarness, until_ms: int, seed: int = 1, ooo_ms: int = 5_000) -> None:
    """One reading a second on channel a, the watermark trailing by the out-of-orderness."""
    rng = random.Random(seed)
    for i, ts in enumerate(range(0, until_ms + 1, 1_000)):
        harness.send("a", i + 1, ts, rng.gauss(0.0, 1.0))
        harness.advance(ts - ooo_ms)


def unflagged_duplicates(harness: KeyedHarness) -> list[tuple[str, int]]:
    counts = Counter(
        (s["channel"], s["window_start_ms"]) for s in harness.scores if "revision" not in s
    )
    return [k for k, n in counts.items() if n > 1]


def late_after_a_fired_timer(harness: KeyedHarness, late_ts: int, late_value: float = 40.0):
    """Readings up to 95 s, so the 90 s window has just fired and nothing is pending, then
    one late reading at `late_ts`, then the stream resumes."""
    in_order(harness, 95_000)
    harness.send("a", 9_999, late_ts, late_value)
    observation = harness.side[-1]
    for i, ts in enumerate(range(96_000, 140_001, 1_000)):
        harness.send("a", 200 + i, ts, 0.0)
        harness.advance(ts - 5_000)
    return observation


# -- the default ------------------------------------------------------------------------


def test_the_default_policy_is_drop_and_emits_no_observations_unless_asked():
    fn = JOB.WindowedZScore(
        window_ms=30_000, slide_ms=10_000, decay=0.995, warmup=120, min_points=8
    )
    assert fn.late_policy == "drop"
    harness = KeyedHarness(fn)
    in_order(harness, 120_000)
    assert harness.side == []
    assert harness.scores


@pytest.mark.parametrize("policy", ["drop", "side_output", "buffer"])
def test_no_policy_but_rescore_scores_a_closed_window_twice_unflagged(policy):
    harness = KeyedHarness(job_function(policy))
    late_after_a_fired_timer(harness, late_ts=75_000)
    assert unflagged_duplicates(harness) == []


def test_a_reading_with_some_windows_still_open_is_partly_included():
    harness = KeyedHarness(job_function("drop"))
    observation = late_after_a_fired_timer(harness, late_ts=75_000)
    # Windows containing 75 s end at 80, 90 and 100 s; the first two are closed.
    assert observation["disp"] == "partial"
    window_100 = [s for s in harness.scores if s["window_end_ms"] == 100_000]
    assert len(window_100) == 1
    assert window_100[0]["points"] == 31  # 30 in-order readings plus the late one


@pytest.mark.parametrize(("policy", "expected"), [("drop", "dropped"), ("side_output", "side")])
def test_a_reading_whose_windows_are_all_closed_is_dropped_or_side_output(policy, expected):
    harness = KeyedHarness(job_function(policy))
    observation = late_after_a_fired_timer(harness, late_ts=55_000)
    assert observation["disp"] == expected
    # It joined nothing: every window still scored after it has only in-order readings.
    assert all(s["points"] <= 30 for s in harness.scores)


# -- rescore: the original behaviour ------------------------------------------------------


def test_rescore_rescores_a_closed_window_when_a_late_reading_finds_no_pending_timer():
    harness = KeyedHarness(job_function("rescore"))
    observation = late_after_a_fired_timer(harness, late_ts=75_000)
    assert observation["disp"] == "refire"
    dup = unflagged_duplicates(harness)
    assert dup == [("a", 50_000)]
    first, second = [s for s in harness.scores if (s["channel"], s["window_start_ms"]) == dup[0]]
    # The second scoring sees only what is still buffered, so it is a different number.
    assert second["points"] < first["points"]
    assert not math.isclose(first["score"], second["score"])


# -- buffer: late firing -------------------------------------------------------------------


def test_buffer_emits_a_flagged_revision_for_each_closed_window_inside_the_lateness():
    harness = KeyedHarness(job_function("buffer", lateness_ms=30_000))
    observation = late_after_a_fired_timer(harness, late_ts=75_000)
    assert observation["disp"] == "revised"
    revisions = [s for s in harness.scores if "revision" in s]
    assert sorted(s["window_end_ms"] for s in revisions) == [80_000, 90_000]
    assert all(s["revision"] == 1 for s in revisions)
    assert all(s["points"] == 31 for s in revisions)
    # The still-open window gets the reading the ordinary way, exactly once.
    window_100 = [s for s in harness.scores if s["window_end_ms"] == 100_000]
    assert len(window_100) == 1 and window_100[0]["points"] == 31


def test_a_revision_scores_what_an_on_time_arrival_would_have():
    # The first closed window's reference never saw the late reading in either world, so
    # the revision must equal the score that window gets when the reading is on time.
    late = KeyedHarness(job_function("buffer", lateness_ms=30_000))
    late_after_a_fired_timer(late, late_ts=75_000)
    revised = next(s for s in late.scores if s.get("revision") and s["window_end_ms"] == 80_000)

    on_time = KeyedHarness(job_function("drop"))
    rng = random.Random(1)
    for i, ts in enumerate(range(0, 95_001, 1_000)):
        on_time.send("a", i + 1, ts, rng.gauss(0.0, 1.0))
        if ts == 75_000:
            on_time.send("a", 9_999, 75_000, 40.0)
        on_time.advance(ts - 5_000)
    original = next(s for s in on_time.scores if s["window_end_ms"] == 80_000)
    assert revised["points"] == original["points"]
    assert revised["score"] == pytest.approx(original["score"], rel=1e-12)


def test_a_window_past_the_allowed_lateness_is_not_revised():
    harness = KeyedHarness(job_function("buffer", lateness_ms=30_000))
    observation = late_after_a_fired_timer(harness, late_ts=35_000)
    # Windows containing 35 s end at 40, 50 and 60 s; the watermark is at 90 s, so all
    # three are more than 30 s past their end.
    assert observation["disp"] == "dropped"
    assert not [s for s in harness.scores if "revision" in s]


def test_a_second_late_reading_raises_the_revision_number():
    harness = KeyedHarness(job_function("buffer", lateness_ms=30_000))
    in_order(harness, 95_000)
    harness.send("a", 9_998, 75_000, 40.0)
    harness.send("a", 9_999, 76_000, -40.0)
    revisions = [s for s in harness.scores if s.get("window_end_ms") == 80_000 and "revision" in s]
    assert [s["revision"] for s in revisions] == [1, 2]
    assert [s["points"] for s in revisions] == [31, 32]


# -- observations and parity -------------------------------------------------------------


def test_an_observation_carries_what_the_operator_knew():
    harness = KeyedHarness(job_function("drop"), attempt=3)
    in_order(harness, 20_000)
    last = harness.side[-1]
    assert last["channel"] == "a"
    assert last["ts"] == 20_000
    assert last["wm"] == 14_000  # set by the previous reading's watermark
    assert last["behind_wm"] is False
    assert last["attempt"] == 3
    assert last["disp"] == "in"


@pytest.mark.parametrize("policy", ["drop", "rescore", "buffer"])
def test_the_jobs_scores_match_the_python_detector_on_in_order_data(policy):
    # The parity test in tests/test_flink_parity.py re-implements the arithmetic. This one
    # runs the job's own process function and compares window by window, under each policy:
    # with no late data, the policy must not matter.
    harness = KeyedHarness(job_function(policy, observe=False))
    rng = random.Random(9)
    assigner = SlidingWindowAssigner(size_ms=30_000, slide_ms=10_000, allowed_lateness_ms=5_000)
    detector = RollingZScoreDetector()
    python_scores = {}
    for i, ts in enumerate(range(0, 600_001, 500)):
        value = rng.gauss(0.0, 1.0) + (6.0 if 300_000 <= ts < 330_000 else 0.0)
        harness.send("a", i + 1, ts, value)
        harness.advance(ts - 5_000)
        for window in assigner.add(Reading("a", i + 1, ts, value)):
            score = detector.score(window)
            detector.observe(window)
            if score is not None:
                python_scores[window.start_ms] = score.score
    flink_scores = {s["window_start_ms"]: s["score"] for s in harness.scores}
    assert not any("revision" in s for s in harness.scores)
    shared = set(flink_scores) & set(python_scores)
    assert len(shared) > 50
    assert max(abs(flink_scores[k] - python_scores[k]) for k in shared) < 1e-9
