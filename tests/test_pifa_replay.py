"""The paced replay: sends land at virtual time / speedup, and falling behind is reported."""

from __future__ import annotations

import pytest

from vigil.pifa.delays import DelayDistribution
from vigil.pifa.injectors import DuplicateInjector, Emission, LateInjector, inject
from vigil.pifa.replay import ScheduleReplayer, read_ground_truth, write_ground_truth


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def emissions(times_ms: list[int]) -> list[Emission]:
    return [Emission("c", i + 1, t, 0.0, emit_ms=t) for i, t in enumerate(times_ms)]


def test_each_send_waits_for_its_virtual_time_divided_by_the_speedup():
    clock = FakeClock()
    sent_at = []
    replayer = ScheduleReplayer(
        lambda e: sent_at.append((e.emit_ms, clock.now)), speedup=10, clock=clock, sleep=clock.sleep
    )
    stats = replayer.run(emissions([0, 1_000, 1_000, 5_000]))
    offsets = [round(at - 100.0, 6) for _, at in sent_at]
    assert offsets == [0.0, 0.1, 0.1, 0.5]
    assert stats.sent == 4
    assert stats.virtual_span_ms == 5_000
    assert stats.max_behind_ms == 0.0


def test_a_producer_that_cannot_keep_up_reports_how_far_behind_it_fell():
    clock = FakeClock()

    def slow_publish(_e):
        clock.now += 0.3  # each send costs 300 ms of wall time

    replayer = ScheduleReplayer(slow_publish, speedup=10, clock=clock, sleep=clock.sleep)
    stats = replayer.run(emissions([0, 1_000, 2_000]))  # due at 0, 100, 200 ms
    assert stats.max_behind_ms == pytest.approx(400.0)


def test_resends_are_counted_separately():
    base = emissions(list(range(0, 100_000, 1_000)))
    result = inject(base, [DuplicateInjector(rate=0.1)], seed=1)
    clock = FakeClock()
    stats = ScheduleReplayer(lambda e: None, speedup=1e6, clock=clock, sleep=clock.sleep).run(
        result.schedule
    )
    assert stats.duplicates_sent == 10
    assert stats.sent == 110


def test_a_nonpositive_speedup_is_refused():
    with pytest.raises(ValueError):
        ScheduleReplayer(lambda e: None, speedup=0)


def test_ground_truth_round_trips_through_parquet(tmp_path):
    base = emissions(list(range(0, 200_000, 1_000)))
    result = inject(
        base,
        [
            DuplicateInjector(rate=0.05),
            LateInjector(rate=0.05, delay=DelayDistribution("exponential", 10_000, min_ms=6_000)),
        ],
        seed=3,
    )
    write_ground_truth(result, tmp_path)
    assert read_ground_truth(tmp_path) == result.faults
    assert (tmp_path / "injectors.json").exists()
