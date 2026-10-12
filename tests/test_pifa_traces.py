"""Crash traces: measuring a crash from a reader's view, and replaying its shape elsewhere."""

from __future__ import annotations

from collections import Counter

import pytest

from vigil.pifa.injectors import Emission, inject
from vigil.pifa.observe import Observation
from vigil.pifa.traces import CrashShape, FaultTrace, UpstreamCrashInjector, measure_crash


def _obs(seq: int, ts: int, delivered: int, index: int, attempt: int = 0) -> Observation:
    return Observation(
        channel="c",
        seq=seq,
        event_ts_ms=ts,
        value=0.0,
        operator_ms=delivered,
        watermark_ms=0,
        disposition="in",
        behind_watermark=False,
        attempt=attempt,
        subtask=0,
        delivered_ms=delivered,
        partition=0,
        offset=index,
        arrival_index=index,
    )


def crash_run(replay_from_ms: int | None) -> list[Observation]:
    """One reading per 100 ms at speed 1, 50 ms latency, killed at 10 s, back at 25 s.

    After recovery the reader gets the replayed span (if any) and then the backlog at ten
    readings per 10 ms until it has caught up, after which latency is normal again.
    """
    out = []
    seq = 0
    for ts in range(0, 10_000, 100):
        seq += 1
        out.append(_obs(seq, ts, ts + 50, len(out)))
    t = 25_000
    if replay_from_ms is not None:
        for ts in range(replay_from_ms, 10_000, 100):
            out.append(_obs(ts // 100 + 1, ts, t, len(out), attempt=1))
            t += 1
    ts = 10_000
    while ts + 50 < t:
        seq += 1
        out.append(_obs(seq, ts, t, len(out), attempt=1))
        ts += 100
        t += 10
    for ts2 in range(ts, ts + 5_000, 100):
        seq += 1
        out.append(_obs(seq, ts2, ts2 + 50, len(out), attempt=1))
    return out


def test_an_exactly_once_crash_measures_as_a_pause_and_a_burst_with_no_replay():
    shape = measure_crash(crash_run(None), kill_wall_ms=10_000, speedup=1.0)
    assert shape.replay_span_ms == 0
    assert shape.replayed_readings == 0
    assert shape.outage_ms == pytest.approx(25_000 - 9_950, abs=5)
    assert shape.steady_latency_ms == 0  # anchored on the first reading's own latency
    assert 0 < shape.catchup_ms < 30_000


def test_an_at_least_once_crash_measures_the_span_it_delivered_twice():
    shape = measure_crash(crash_run(8_000), kill_wall_ms=10_000, speedup=1.0)
    assert shape.replayed_readings == 20
    assert shape.replay_span_ms == 1_900


def test_a_recording_at_speed_twenty_is_stored_in_event_time():
    fast = measure_crash(crash_run(None), kill_wall_ms=10_000, speedup=20.0)
    assert fast.outage_ms == pytest.approx(20 * (25_000 - 9_950), abs=100)


def test_observations_that_do_not_straddle_the_kill_are_refused():
    with pytest.raises(ValueError):
        measure_crash(crash_run(None)[:50], kill_wall_ms=10_000, speedup=1.0)


def schedule(seconds: int = 400, channels: int = 2) -> list[Emission]:
    return [
        Emission(f"c{c}", s + 1, s * 1_000, 0.0, emit_ms=s * 1_000)
        for s in range(seconds)
        for c in range(channels)
    ]


def trace(replay_span_ms: int) -> FaultTrace:
    shape = CrashShape(
        outage_ms=20_000,
        replay_span_ms=replay_span_ms,
        replayed_readings=0,
        catchup_ms=10_000,
        steady_latency_ms=50,
    )
    return FaultTrace("t", "run", "at_least_once", 1.0, 1_000, 2, 10_000, [shape])


def test_a_replayed_crash_resends_the_span_then_delivers_the_backlog_in_order():
    result = inject(schedule(), [UpstreamCrashInjector(trace(5_000), anchors_ms=[100_000])], 1)
    dups = [f for f in result.faults if f.fault == "upstream_crash_duplicate"]
    delayed = [f for f in result.faults if f.fault == "upstream_crash_delay"]
    assert sorted({f.event_ts_ms for f in dups}) == list(range(95_000, 100_000, 1_000))
    assert len(dups) == 10
    assert sorted({f.event_ts_ms for f in delayed}) == list(range(100_000, 130_000, 1_000))
    window = [e for e in result.schedule if 120_000 <= e.emit_ms < 130_000]
    assert {e.emit_ms >= 120_000 for e in window} == {True}
    # Re-sends come first, then the backlog in event-time order.
    kinds = ["dup" if e.copy else "held" for e in window]
    assert kinds == ["dup"] * 10 + ["held"] * 60
    held_ts = [e.event_ts_ms for e in window if not e.copy]
    assert held_ts == sorted(held_ts)
    # Nothing lost: every original is still sent once.
    originals = Counter(e.identity for e in result.schedule if e.copy == 0)
    assert set(originals.values()) == {1}
    assert len(originals) == len(schedule())


def test_an_exactly_once_trace_replays_as_a_pause_with_no_duplicates():
    result = inject(schedule(), [UpstreamCrashInjector(trace(0), anchors_ms=[100_000])], 1)
    assert not any(f.fault == "upstream_crash_duplicate" for f in result.faults)
    assert not any(e.copy for e in result.schedule)
    assert not any(100_000 <= e.emit_ms < 120_000 for e in result.schedule)


def test_crashes_per_hour_places_spaced_crashes_reproducibly():
    long = schedule(seconds=36_000, channels=1)
    inj = UpstreamCrashInjector(trace(5_000), crashes_per_hour=2.0)
    a = inject(long, [inj], seed=7)
    b = inject(long, [inj], seed=7)
    episodes = {f.episode for f in a.faults}
    assert len(episodes) == 20
    assert a.faults == b.faults


def test_a_trace_round_trips_through_json(tmp_path):
    t = trace(5_000)
    t.save(tmp_path / "trace.json")
    assert FaultTrace.load(tmp_path / "trace.json") == t
