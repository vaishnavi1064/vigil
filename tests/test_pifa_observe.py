"""Reading the operator's observations, and setting them against what was injected."""

from __future__ import annotations

import json

from vigil.pifa.injectors import FaultRecord
from vigil.pifa.observe import (
    Observation,
    arrival_order,
    operator_order,
    parse_observation,
    read_observations,
    summarise,
    write_observations,
)


def raw(channel="c", seq=1, ts=1_000, op_ms=5, disp="in", wm=0, attempt=0, behind=False) -> bytes:
    return json.dumps(
        {
            "channel": channel,
            "seq": seq,
            "ts": ts,
            "value": 1.5,
            "op_ms": op_ms,
            "wm": wm,
            "disp": disp,
            "behind_wm": behind,
            "attempt": attempt,
            "sub": 0,
        }
    ).encode()


def obs(seq, op_ms, disp="in", ts=None, offset=0) -> Observation:
    return parse_observation(
        raw(seq=seq, ts=ts if ts is not None else seq * 1_000, op_ms=op_ms, disp=disp),
        delivered_ms=op_ms + 1,
        partition=0,
        offset=offset,
        arrival_index=op_ms,
    )


def test_an_observation_round_trips_every_field():
    o = parse_observation(raw(disp="partial", wm=-5, attempt=2, behind=True), delivered_ms=9)
    assert o.disposition == "partial"
    assert o.watermark_ms == -5
    assert o.attempt == 2
    assert o.behind_watermark is True
    assert o.delivered_ms == 9


def test_a_malformed_observation_is_none_not_an_exception():
    assert parse_observation(b"{}", delivered_ms=0) is None
    assert parse_observation(b"garbage", delivered_ms=0) is None


def test_operator_order_is_operator_time_then_offset():
    a, b, c = obs(1, 10, offset=1), obs(2, 10, offset=0), obs(3, 5, offset=2)
    assert [o.seq for o in operator_order([a, b, c])] == [3, 2, 1]


def test_arrival_order_is_the_order_the_downstream_reader_consumed():
    # A downstream detector sees readings in consumption order, which under exactly-once can
    # differ from the operator's: a whole transaction becomes readable at once on commit.
    a = parse_observation(raw(seq=1, op_ms=5), delivered_ms=50, arrival_index=2)
    b = parse_observation(raw(seq=2, op_ms=9), delivered_ms=40, arrival_index=0)
    c = parse_observation(raw(seq=3, op_ms=1), delivered_ms=40, arrival_index=1)
    assert [o.seq for o in arrival_order([a, b, c])] == [2, 3, 1]


def test_parquet_round_trip(tmp_path):
    rows = [obs(i, i * 10, offset=i) for i in range(1, 6)]
    path = tmp_path / "observed.parquet"
    write_observations(rows, path)
    assert read_observations(path) == rows


def test_the_summary_reports_each_faults_fate_and_what_never_arrived():
    observations = [
        obs(1, 10),
        obs(2, 20, disp="dropped"),  # the late reading, dropped
        obs(3, 30),
        obs(3, 90, disp="partial"),  # the duplicate's re-send, partly included
        obs(4, 40, disp="partial"),  # the stalled reading
    ]
    faults = [
        FaultRecord("late", "c", 2, 2_000, emit_ms=9_000, shift_ms=7_000),
        FaultRecord("duplicate", "c", 3, 3_000, emit_ms=9_000, shift_ms=6_000, copy=1),
        FaultRecord("stall", "c", 4, 4_000, emit_ms=9_000, shift_ms=5_000, episode="stall-0000"),
        FaultRecord("late", "c", 7, 7_000, emit_ms=20_000, shift_ms=13_000),  # never observed
    ]
    s = summarise(observations, faults)
    assert s.observations == 5
    assert s.distinct_readings == 4
    assert s.duplicate_deliveries == 1
    assert s.fault_dispositions == {
        "late": {"dropped": 1},
        "duplicate": {"partial": 1},
        "stall": {"partial": 1},
    }
    assert s.faulted_never_observed == {"late": 1}
