"""Pipeline-state signals: correct on hand-built streams, and causal on random ones."""

from __future__ import annotations

import math
import random

import pytest

from vigil.pifa.inputs import FiredWindow
from vigil.pifa.observe import Observation
from vigil.pifa.signals import LONG_MIN, PipelineStateTracker, compute_signals

_arrival = iter(range(10**9))


def obs(seq, ts=None, *, wm=LONG_MIN, behind=False, attempt=0, channel="a", disp="in"):
    i = next(_arrival)
    return Observation(
        channel,
        seq,
        ts if ts is not None else seq * 1_000,
        0.0,
        0,
        wm,
        disp,
        behind,
        attempt,
        0,
        i,
        0,
        i,
        i,
    )


def fired(start, ts, *, attempt=0, wm=LONG_MIN, channel="a", end=None, kind="fire"):
    i = next(_arrival)
    return FiredWindow(
        channel,
        start,
        end if end is not None else start + 10_000,
        kind,
        0,
        tuple(ts),
        tuple(0.0 for _ in ts),
        None,
        0,
        wm,
        attempt,
        i,
        i,
    )


def test_a_repeated_identity_is_a_duplicate_suspect_and_a_skip_is_a_gap():
    t = PipelineStateTracker()
    assert not t.on_observation(obs(1)).duplicate_suspect
    assert t.on_observation(obs(2)).sequence_gap_before == 0
    assert t.on_observation(obs(2)).duplicate_suspect
    assert t.on_observation(obs(6)).sequence_gap_before == 3


def test_a_complete_window_has_completeness_one():
    t = PipelineStateTracker()
    for s in range(1, 13):
        t.on_observation(obs(s))
    w = t.on_window(fired(1_000, range(1_000, 11_000, 1_000)))
    assert (w.expected, w.observed, w.completeness) == (10, 10, 1.0)


def test_a_reading_that_never_arrived_is_expected_from_the_sequence_gap():
    t = PipelineStateTracker()
    for s in [1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12]:  # seq 5 never delivered
        t.on_observation(obs(s))
    members = [ts for ts in range(1_000, 11_000, 1_000) if ts != 5_000]
    w = t.on_window(fired(1_000, members))
    assert w.expected == 10 and w.observed == 9
    assert w.completeness == pytest.approx(0.9)


def test_a_reading_the_pipeline_dropped_counts_as_expected_but_not_observed():
    t = PipelineStateTracker()
    for s in range(1, 13):
        t.on_observation(obs(s, disp="dropped" if s == 4 else "in", behind=s == 4))
    members = [ts for ts in range(1_000, 11_000, 1_000) if ts != 4_000]
    w = t.on_window(fired(1_000, members))
    assert (w.expected, w.observed, w.late_in_span) == (10, 9, 1)


def test_a_duplicate_member_never_raises_completeness():
    t = PipelineStateTracker()
    for s in range(1, 13):
        t.on_observation(obs(s))
    t.on_observation(obs(3))  # re-delivered
    w = t.on_window(fired(1_000, [*range(1_000, 11_000, 1_000), 3_000]))
    assert w.completeness == 1.0
    assert w.duplicate_suspects == 2  # one repeated member, one re-delivered identity


def test_a_gap_at_the_edge_is_split_by_interpolation_not_charged_to_one_window():
    t = PipelineStateTracker()
    for s in [*range(1, 9), *range(13, 25)]:  # seqs 9..12 (ts 9..12 s) missing
        t.on_observation(obs(s))
    left = t.on_window(fired(0, range(1_000, 9_000, 1_000), end=10_000))
    right = t.on_window(fired(10_000, range(13_000, 20_000, 1_000), end=20_000))
    assert left.expected == 9  # 1..8 seen, 9 interpolated into [0, 10 s)
    assert right.expected == 10  # 10, 11, 12 interpolated, 13..19 seen


def test_watermark_lag_is_frontier_minus_newest_watermark():
    t = PipelineStateTracker()
    assert math.isnan(t.on_observation(obs(1)).watermark_lag_ms)
    t.on_observation(obs(10, wm=4_000))
    assert t.on_observation(obs(11, wm=5_000)).watermark_lag_ms == 11_000 - 5_000


def test_a_restart_is_recovery_until_the_watermark_regains_its_high():
    t = PipelineStateTracker()
    t.on_observation(obs(20, wm=15_000))
    first_after = t.on_observation(obs(16, attempt=1))  # restored source, no watermark yet
    assert first_after.recovery_in_progress and math.isnan(first_after.watermark_lag_ms)
    assert t.on_observation(obs(17, wm=12_000, attempt=1)).recovery_in_progress
    assert not t.on_observation(obs(21, wm=16_000, attempt=1)).recovery_in_progress


def test_a_straggler_from_the_old_attempt_does_not_end_recovery():
    t = PipelineStateTracker()
    t.on_observation(obs(20, wm=15_000))
    t.on_observation(obs(16, attempt=1))
    assert t.on_observation(obs(21, wm=99_000, attempt=0)).recovery_in_progress


def _random_stream(seed):
    rng = random.Random(seed)
    records = []
    wm = LONG_MIN
    for s in range(1, 400):
        if rng.random() < 0.05:
            continue  # lost
        ts = s * 1_000
        wm = max(wm, ts - 5_000) if rng.random() < 0.9 else wm
        attempt = 0 if s < 250 else 1
        records.append(obs(s, ts, wm=wm, behind=rng.random() < 0.05, attempt=attempt))
        if rng.random() < 0.05:
            records.append(obs(s, ts, wm=wm, attempt=attempt))
        if s % 10 == 0:
            records.append(
                fired(ts - 30_000, range(ts - 30_000, ts, 1_000), wm=wm, attempt=attempt, end=ts)
            )
    return records


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_every_signal_depends_only_on_what_had_arrived(seed):
    records = _random_stream(seed)
    observations = [r for r in records if isinstance(r, Observation)]
    windows = [r for r in records if isinstance(r, FiredWindow)]
    full_r, full_w = compute_signals(observations, windows)
    cut = records[len(records) // 2].arrival_index
    part_r, part_w = compute_signals(
        [o for o in observations if o.arrival_index <= cut],
        [w for w in windows if w.arrival_index <= cut],
    )
    assert part_r == [s for s in full_r if s.arrival_index <= cut]
    assert part_w == [s for s in full_w if s.arrival_index <= cut]
