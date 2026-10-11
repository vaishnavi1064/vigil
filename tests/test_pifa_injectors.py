"""Fault injectors: rates are exact, seeds reproduce, and the ground truth tells the truth.

Three properties per injector, because each is something an experiment silently depends on.
Rate accuracy: the independent variable has to be the value the config says. Seed
determinism: a condition has to be re-runnable bit for bit, and two conditions sharing a
fault have to share its targets. Ground-truth correctness: every record in the fault log has
to describe a send that actually happened in the schedule, or the evaluation scores against
fiction.
"""

from __future__ import annotations

import random
from collections import Counter

import pytest

from vigil.pifa.delays import DelayDistribution
from vigil.pifa.injectors import (
    DuplicateInjector,
    Emission,
    LateInjector,
    SourceLagInjector,
    StallInjector,
    balanced_partitions,
    clean_schedule,
    inject,
    kafka_partition,
)
from vigil.readings import Reading


def readings(channels: int = 4, points: int = 500, interval_ms: int = 1_000) -> list[Reading]:
    out = []
    for i in range(points):
        for c in range(channels):
            out.append(Reading(f"ch{c}", seq=i + 1, event_ts_ms=i * interval_ms, value=float(i)))
    return out


def schedule(**kwargs) -> list[Emission]:
    return clean_schedule(readings(**kwargs))


def sends(result) -> Counter:
    return Counter(e.identity for e in result.schedule)


# -- delay distributions -----------------------------------------------------------------


@pytest.mark.parametrize(
    "dist",
    [
        DelayDistribution("fixed", scale_ms=7_000),
        DelayDistribution("uniform", min_ms=6_000, max_ms=20_000),
        DelayDistribution("exponential", scale_ms=10_000, min_ms=6_000),
        DelayDistribution("lognormal", scale_ms=8_000, shape=1.0, min_ms=6_000),
        DelayDistribution("pareto", scale_ms=6_000, shape=1.5, min_ms=6_000, max_ms=600_000),
    ],
)
def test_every_delay_respects_its_bounds_and_its_seed(dist):
    rng1, rng2 = random.Random(11), random.Random(11)
    first = [dist.sample(rng1) for _ in range(2_000)]
    second = [dist.sample(rng2) for _ in range(2_000)]
    assert first == second
    assert min(first) >= dist.min_ms
    assert max(first) <= dist.max_ms


def test_the_pareto_tail_is_heavier_than_the_exponential_at_the_same_floor():
    # The reason the heavy-tailed option exists: most delays modest, a few very long.
    rng = random.Random(5)
    expo = DelayDistribution("exponential", scale_ms=6_000, min_ms=6_000)
    pareto = DelayDistribution("pareto", scale_ms=6_000, shape=1.2, min_ms=6_000)
    e = sorted(expo.sample(rng) for _ in range(20_000))
    p = sorted(pareto.sample(rng) for _ in range(20_000))
    assert p[int(0.999 * len(p))] > 2 * e[int(0.999 * len(e))]


def test_a_misconfigured_distribution_fails_at_construction():
    with pytest.raises(ValueError):
        DelayDistribution("gaussian", scale_ms=1)
    with pytest.raises(ValueError):
        DelayDistribution("uniform", min_ms=0)  # no finite upper bound
    with pytest.raises(ValueError):
        DelayDistribution.from_config({"kind": "fixed", "scale": 3})  # typo'd key


# -- duplicates -----------------------------------------------------------------------


@pytest.mark.parametrize("rate", [0.0, 0.01, 0.05, 0.10, 0.20])
def test_duplicate_rate_is_exact(rate):
    base = schedule()
    result = inject(base, [DuplicateInjector(rate=rate)], seed=1)
    assert len(result.faults) == round(rate * len(base))
    assert len(result.schedule) == len(base) + len(result.faults)


def test_every_duplicate_is_a_byte_identical_resend_of_a_real_reading():
    base = schedule()
    gap = DelayDistribution("fixed", scale_ms=30_000)
    result = inject(base, [DuplicateInjector(rate=0.05, gap=gap)], seed=2)
    counts = sends(result)
    originals = {e.identity: e for e in base}
    for fault in result.faults:
        identity = (fault.channel, fault.seq, fault.event_ts_ms)
        assert counts[identity] == 2
        assert fault.emit_ms == originals[identity].emit_ms + 30_000
        assert fault.copy == 1
    resent = [e for e in result.schedule if e.copy == 1]
    assert {e.identity for e in resent} == {
        (f.channel, f.seq, f.event_ts_ms) for f in result.faults
    }
    assert all(e.value == originals[e.identity].value for e in resent)


# -- late -----------------------------------------------------------------------------


@pytest.mark.parametrize("rate", [0.01, 0.05, 0.10, 0.20])
def test_late_rate_is_exact_and_nothing_is_lost_or_added(rate):
    base = schedule()
    delay = DelayDistribution("exponential", scale_ms=10_000, min_ms=6_000)
    result = inject(base, [LateInjector(rate=rate, delay=delay)], seed=3)
    assert len(result.faults) == round(rate * len(base))
    assert sends(result) == Counter(e.identity for e in base)


def test_a_late_reading_is_sent_exactly_its_recorded_delay_after_its_event_time():
    base = schedule()
    delay = DelayDistribution("pareto", scale_ms=6_000, shape=1.5, min_ms=6_000, max_ms=300_000)
    result = inject(base, [LateInjector(rate=0.1, delay=delay)], seed=4)
    sent = {e.identity: e for e in result.schedule}
    for fault in result.faults:
        e = sent[(fault.channel, fault.seq, fault.event_ts_ms)]
        assert e.emit_ms == fault.emit_ms == e.event_ts_ms + fault.shift_ms
        assert fault.shift_ms >= 6_000
    untouched = set(sent) - {(f.channel, f.seq, f.event_ts_ms) for f in result.faults}
    assert all(sent[i].emit_ms == sent[i].event_ts_ms for i in untouched)


def test_the_schedule_is_in_send_order_with_bursts_kept_in_event_order():
    base = schedule()
    result = inject(base, [LateInjector(rate=0.2, delay=DelayDistribution("fixed", 20_000))], 5)
    emits = [e.emit_ms for e in result.schedule]
    assert emits == sorted(emits)
    for a, b in zip(result.schedule, result.schedule[1:], strict=False):
        if a.emit_ms == b.emit_ms:
            assert a.event_ts_ms <= b.event_ts_ms


# -- stalls ---------------------------------------------------------------------------


def test_a_pinned_stall_holds_exactly_its_span_and_releases_it_at_once():
    base = schedule(channels=3, points=200)
    stall = StallInjector(duration_ms=30_000, episodes=[("ch1", 50_000)])
    result = inject(base, [stall], seed=6)
    held = [f for f in result.faults]
    assert {f.channel for f in held} == {"ch1"}
    assert sorted(f.event_ts_ms for f in held) == list(range(50_000, 80_000, 1_000))
    assert {f.emit_ms for f in held} == {80_000}
    assert all(f.shift_ms == 80_000 - f.event_ts_ms for f in held)
    assert len({f.episode for f in held}) == 1


@pytest.mark.parametrize("rate", [0.05, 0.10, 0.20])
def test_the_stalled_fraction_tracks_the_rate(rate):
    base = schedule(channels=8, points=3_000)
    result = inject(base, [StallInjector(duration_ms=60_000, rate=rate)], seed=7)
    held = len(result.faults) / len(base)
    # Episode granularity (60 readings per episode per channel) makes this approximate.
    assert held == pytest.approx(rate, abs=0.02)


def test_stall_episodes_never_overlap_within_a_unit():
    base = schedule(channels=2, points=3_000)
    result = inject(base, [StallInjector(duration_ms=60_000, rate=0.3)], seed=8)
    by_episode: dict[str, list[int]] = {}
    for f in result.faults:
        by_episode.setdefault(f.episode, []).append(f.event_ts_ms)
    per_channel: dict[str, list[tuple[int, int]]] = {}
    for f in result.faults:
        span = by_episode[f.episode]
        per_channel.setdefault(f.channel, []).append((min(span), max(span)))
    for spans in per_channel.values():
        spans = sorted(set(spans))
        for (_, hi), (lo, _) in zip(spans, spans[1:], strict=False):
            assert lo > hi


def test_a_partition_stall_takes_every_channel_on_that_partition():
    base = schedule(channels=12, points=100)
    partitions = 6
    target = kafka_partition("ch0", partitions)
    stall = StallInjector(
        duration_ms=20_000, scope="partition", partitions=partitions, episodes=[(f"p{target}", 0)]
    )
    result = inject(base, [stall], seed=9)
    expected = {f"ch{c}" for c in range(12) if kafka_partition(f"ch{c}", partitions) == target}
    assert {f.channel for f in result.faults} == expected


def test_balanced_placement_leaves_no_partition_empty():
    channels = [f"ch{c}" for c in range(8)]
    placement = balanced_partitions(channels, 6)
    assert set(placement.values()) == set(range(6))
    assert balanced_partitions(reversed(channels), 6) == placement  # order-independent


def test_a_partition_stall_follows_an_explicit_placement():
    base = schedule(channels=8, points=100)
    placement = balanced_partitions([f"ch{c}" for c in range(8)], 6)
    stall = StallInjector(
        duration_ms=20_000, scope="partition", partition_map=placement, episodes=[("p1", 0)]
    )
    result = inject(base, [stall], seed=1)
    assert {f.channel for f in result.faults} == {c for c, p in placement.items() if p == 1}


# -- per-source lag --------------------------------------------------------------------


def test_source_lag_moves_a_whole_device_by_one_constant():
    devices = {f"ch{c}": f"dev{c // 2}" for c in range(6)}
    base = clean_schedule(readings(channels=6, points=200), source_of=devices.get)
    lag = SourceLagInjector(lag=DelayDistribution("fixed", 45_000), sources=["dev1"])
    result = inject(base, [lag], seed=10)
    assert {f.channel for f in result.faults} == {"ch2", "ch3"}
    assert {f.shift_ms for f in result.faults} == {45_000}
    assert len(result.faults) == 2 * 200


def test_a_positive_lag_rate_lags_at_least_one_source():
    base = schedule(channels=8, points=50)
    result = inject(base, [SourceLagInjector(lag=DelayDistribution("fixed", 1), rate=0.01)], 11)
    assert len({f.channel for f in result.faults}) == 1


# -- determinism and independence ---------------------------------------------------------


def _all_faults(seed):
    base = schedule()
    return inject(
        base,
        [
            DuplicateInjector(rate=0.05, gap=DelayDistribution("uniform", min_ms=0, max_ms=5_000)),
            LateInjector(rate=0.05, delay=DelayDistribution("lognormal", 8_000, 1.0, 6_000)),
            StallInjector(duration_ms=30_000, rate=0.05),
        ],
        seed=seed,
    )


def test_the_same_seed_reproduces_the_same_schedule_and_ground_truth():
    a, b = _all_faults(42), _all_faults(42)
    assert a.schedule == b.schedule
    assert a.faults == b.faults


def test_a_different_seed_chooses_different_targets():
    assert _all_faults(42).faults != _all_faults(43).faults


def test_adding_a_fault_does_not_move_another_faults_targets():
    base = schedule()
    dup = DuplicateInjector(rate=0.05)
    alone = inject(base, [dup], seed=12)
    combined = inject(base, [dup, LateInjector(0.1, DelayDistribution("fixed", 9_000))], seed=12)
    alone_ids = {(f.channel, f.seq) for f in alone.faults}
    combined_ids = {(f.channel, f.seq) for f in combined.faults if f.fault == "duplicate"}
    assert alone_ids == combined_ids


def test_injection_never_mutates_the_input_schedule():
    base = schedule()
    snapshot = list(base)
    _ = _all_faults(1)
    inject(base, [DuplicateInjector(0.2), StallInjector(10_000, rate=0.2)], seed=1)
    assert base == snapshot


def test_rate_zero_is_the_clean_schedule():
    base = schedule()
    zero = [DuplicateInjector(0.0), LateInjector(0.0, DelayDistribution("fixed", 1))]
    result = inject(base, zero, seed=1)
    assert result.faults == []
    assert result.schedule == sorted(base, key=lambda e: (e.emit_ms, e.event_ts_ms, e.channel))


def test_no_reading_on_the_wire_carries_a_label():
    base = schedule()
    for e in inject(base, [DuplicateInjector(0.1)], seed=1).schedule[:200]:
        r = e.reading()
        assert r.injected is None and r.origin is None
