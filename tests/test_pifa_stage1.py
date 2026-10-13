"""Stage 1 without a cluster: fault config, references, the export, run metadata, and the
reader-side pipeline-crash replay derived from a fixture reference run."""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from vigil.pifa.export import read_table, series_of, write_stream
from vigil.pifa.injectors import DuplicateInjector, LateInjector, StallInjector
from vigil.pifa.inputs import FiredWindow, write_windows
from vigil.pifa.observe import Observation, write_observations
from vigil.pifa.run_meta import collect, config_hash
from vigil.pifa.signals import LONG_MIN, compute_signals
from vigil.pifa.stage1 import Condition, build_injectors, derive_pipeline_crash, reference_of
from vigil.pifa.traces import CrashShape, FaultTrace, apply_pipeline_crash

DATA = {"dataset": "tsb-ad-u", "split": "tuning", "limit": 3, "max_points": 3000}


def test_fault_config_builds_the_injectors_it_names():
    injectors = build_injectors(
        [
            {
                "type": "duplicate",
                "rate": 0.05,
                "gap": {"kind": "uniform", "min_ms": 0, "max_ms": 10},
            },
            {"type": "late", "rate": 0.01, "delay": {"kind": "fixed", "scale_ms": 7000}},
            {"type": "stall", "rate": 0.05, "duration_ms": 60000, "scope": "partition"},
            {"type": "pipeline_crash", "trace": "unused.json"},
        ],
        partitions=6,
        channels=[f"c{i}" for i in range(8)],
    )
    assert [type(i) for i in injectors] == [DuplicateInjector, LateInjector, StallInjector]
    assert injectors[2].partition_map is not None  # placement-aware partition stalls
    with pytest.raises(ValueError):
        build_injectors([{"type": "bitflip"}], partitions=6, channels=["c"])


def test_the_reference_is_exactly_once_fault_free_and_shared_by_conditions_on_the_same_data():
    a = Condition(
        "dup",
        DATA,
        [{"type": "duplicate", "rate": 0.05}],
        {"delivery_mode": "at_least_once", "late_policy": "drop", "kills_at_s": [60]},
    )
    b = Condition(
        "late",
        DATA,
        [{"type": "late", "rate": 0.05}],
        {"delivery_mode": "exactly_once", "late_policy": "drop"},
    )
    ra, rb = reference_of(a), reference_of(b)
    assert ra.faults == [] and ra.pipeline["delivery_mode"] == "exactly_once"
    assert "kills_at_s" not in ra.pipeline
    assert ra.run_id == rb.run_id
    other_policy = Condition("x", DATA, [], {"late_policy": "rescore"})
    assert reference_of(other_policy).run_id != ra.run_id


def test_repeats_share_a_fault_plan_unless_told_to_vary_it():
    c = Condition("c", DATA, seed=7, repeat=3)
    assert c.run_seed == 7 and c.run_id == "c-r3"
    assert Condition("c", DATA, seed=7, repeat=3, vary_plan=True).run_seed == 10


def test_the_config_hash_ignores_key_order():
    assert config_hash({"a": 1, "b": [1, 2]}) == config_hash({"b": [1, 2], "a": 1})
    assert config_hash({"a": 1}) != config_hash({"a": 2})


def test_run_meta_carries_what_reproduces_a_run():
    meta = collect({"name": "x"}, seed=5, started="2026-10-11T00:00:00+00:00")
    for key in (
        "git_sha",
        "git_dirty",
        "config_hash",
        "seed",
        "started",
        "finished",
        "versions",
        "hardware",
    ):
        assert key in meta
    assert meta["versions"]["python"]
    assert "pyarrow" in meta["versions"]


def test_series_ids_are_recovered_from_channel_names():
    assert (
        series_of("001_NAB_id_1_Facility_tr_1007_1st_2014")
        == "001_NAB_id_1_Facility_tr_1007_1st_2014"
    )
    assert (
        series_of("004_MSL_id_3_Sensor_tr_530_1st_630.f007") == "004_MSL_id_3_Sensor_tr_530_1st_630"
    )
    assert series_of("INV_001.pr_local") == "INV_001.pr_local"


# -- a fixture reference run --------------------------------------------------------------


def clean_run(n=120, channels=("a", "b")):
    """A clean delivered stream at speed 20: one reading per channel per second of event
    time, delivered 50 ms apart in wall time, and a window every 10 readings."""
    obs, wins = [], []
    index = 0
    for i in range(n):
        for ch in channels:
            obs.append(
                Observation(
                    ch,
                    i + 1,
                    i * 1_000,
                    float(i),
                    0,
                    (i - 5) * 1_000,
                    "in",
                    False,
                    0,
                    0,
                    10_000 + index * 25,
                    0,
                    index,
                    index,
                )
            )
            index += 1
        if i and i % 10 == 0:
            for ch in channels:
                ts = tuple(range((i - 10) * 1_000, i * 1_000, 1_000))
                wins.append(
                    FiredWindow(
                        ch,
                        ts[0],
                        ts[-1] + 1_000,
                        "fire",
                        0,
                        ts,
                        tuple(float(t) for t in ts),
                        None,
                        0,
                        (i - 5) * 1_000,
                        0,
                        10_000 + index * 25,
                        index,
                    )
                )
                index += 1
    return obs, wins


def alo_trace():
    return FaultTrace(
        "t",
        "r",
        "at_least_once",
        1.0,
        1_000,
        2,
        10_000,
        [
            CrashShape(
                outage_ms=20_000,
                replay_span_ms=4_000,
                # 2 channels x 5 readings: a 4 s span from first to last at a 1 s interval.
                replayed_readings=10,
                catchup_ms=2_000,
                steady_latency_ms=0,
            )
        ],
    )


def test_a_pipeline_crash_replays_the_span_pauses_and_marks_the_restart():
    obs, wins = clean_run()
    anchor = obs[100].delivered_ms
    out = apply_pipeline_crash(obs, wins, alo_trace(), speedup=20.0, anchors_wall_ms=[anchor])
    redelivered = [f for f in out.faults if f.fault == "pipeline_crash_duplicate"]
    assert redelivered, "an at-least-once crash re-delivers its replay span"
    seen = Counter(o.identity for o in out.observations)
    assert all(seen[(f.channel, f.seq, f.event_ts_ms)] == 2 for f in redelivered)
    # Nothing is delivered during the outage: 20 s of event time is 1 s of wall at speed 20.
    times = sorted(o.delivered_ms for o in out.observations)
    assert not [t for t in times if anchor <= t < anchor + 1_000]
    assert {o.attempt for o in out.observations if o.delivered_ms >= anchor} == {1}
    assert sorted(o.arrival_index for o in out.observations + out.windows) == list(
        range(len(out.observations) + len(out.windows))
    )
    # The restart is visible to the live signals and nothing else told them.
    readings, _ = compute_signals(out.observations, out.windows)
    assert any(r.recovery_in_progress for r in readings)


def test_an_exactly_once_crash_is_a_pause_with_nothing_redelivered():
    obs, wins = clean_run()
    trace = alo_trace()
    trace.crashes = [CrashShape(20_000, 0, 0, 2_000, 0)]
    out = apply_pipeline_crash(
        obs, wins, trace, speedup=20.0, anchors_wall_ms=[obs[100].delivered_ms]
    )
    assert not [f for f in out.faults if f.fault == "pipeline_crash_duplicate"]
    assert len(out.observations) == len(obs)


AT_LEAST_ONCE_TRACE = Path(__file__).resolve().parents[1] / (
    "experiments/pifa/traces/crash-at-least-once-1x.json"
)


def committed_run(
    n=400, channels=("a", "b", "c"), commit_ms=530, speedup=20, ends=None, lag_s=None
):
    """A clean exactly-once run as its reader receives it: one reading per channel per
    second of event time, processed 50 ms apart in wall time, readable only when the next
    commit lands -- every 530 ms, the pilot reference's median, which is not a multiple of
    the processing step, so a commit's newest reading falls at every phase of the window
    slide. The watermark trails by 5 s; a window ends every 10 s and fires on the advance
    that passes its end, before the readings processed under that watermark. A channel in
    `ends` stops after that step, as a short series does; one in `lag_s` carries event
    times that many seconds behind the fleet's."""
    ends, lag_s = ends or {}, lag_s or {}
    step_ms = 1_000 / speedup
    emitted = []  # (operator_ms, order, kind, record) in the operator's processing order
    for i in range(n):
        wm = (i - 5) * 1_000
        op = int(10_000 + i * step_ms)
        live = [ch for ch in channels if i <= ends.get(ch, n) and i >= lag_s.get(ch, 0)]
        if i >= 15 and (i - 5) % 10 == 0:
            for ch in live:
                end = wm
                ts = tuple(range(end - 30_000, end, 1_000))
                emitted.append(
                    (
                        op - 1,
                        len(emitted),
                        "w",
                        FiredWindow(
                            ch,
                            end - 30_000,
                            end,
                            "fire",
                            0,
                            ts,
                            tuple(map(float, ts)),
                            None,
                            op - 1,
                            wm,
                            0,
                            0,
                            0,
                        ),
                    )
                )
        for ch in live:
            k = i - lag_s.get(ch, 0)
            emitted.append(
                (
                    op,
                    len(emitted),
                    "o",
                    Observation(ch, k + 1, k * 1_000, float(k), op, wm, "in", False, 0, 0, 0, 0, 0),
                )
            )
    obs, wins = [], []
    for index, (op, _, kind, rec) in enumerate(sorted(emitted, key=lambda e: (e[0], e[1]))):
        delivered = (op // commit_ms + 1) * commit_ms
        rec = replace(rec, delivered_ms=delivered, arrival_index=index)
        (obs if kind == "o" else wins).append(rec)
    return obs, wins


def test_a_crash_re_delivers_the_recorded_dose_wherever_it_falls_between_commits():
    trace = FaultTrace.load(AT_LEAST_ONCE_TRACE)
    per_channel = trace.crashes[0].replayed_readings // trace.channels
    obs, wins = committed_run()
    # Every commit past the first few, so the watermark and the windows exist.
    commits = sorted({o.delivered_ms for o in obs})[3:-1]
    # Just after a commit, mid-way, and just before the next: the old wall-time span of
    # 150 ms found records only in the first of these.
    anchors = [c + offset for c in commits for offset in (1, 150, 250, 529)]
    assert len(anchors) > 100
    channels = {o.channel for o in obs}
    for anchor in anchors:
        out = apply_pipeline_crash(obs, wins, trace, speedup=20.0, anchors_wall_ms=[anchor])
        dose = Counter(f.channel for f in out.faults if f.fault == "pipeline_crash_duplicate")
        assert dose == dict.fromkeys(channels, per_channel), f"anchor {anchor}"
        for ch in channels:
            delivered = sorted(
                o.event_ts_ms for o in obs if o.channel == ch and o.delivered_ms < anchor
            )
            redelivered = sorted(
                f.event_ts_ms
                for f in out.faults
                if f.fault == "pipeline_crash_duplicate" and f.channel == ch
            )
            assert redelivered == delivered[-per_channel:]  # the newest, closed span


def crash_dose(obs, wins, anchor):
    out = apply_pipeline_crash(
        obs, wins, FaultTrace.load(AT_LEAST_ONCE_TRACE), speedup=20.0, anchors_wall_ms=[anchor]
    )
    return Counter(f.channel for f in out.faults if f.fault == "pipeline_crash_duplicate"), out


def test_a_channel_that_ended_before_the_crash_re_delivers_nothing():
    # "c" stops at step 100, as a short series does; the crash comes 200 s later.
    obs, wins = committed_run(ends={"c": 100})
    anchor = next(o.delivered_ms for o in obs if o.event_ts_ms == 300_000) + 1
    dose, out = crash_dose(obs, wins, anchor)
    assert dose == {"a": 4, "b": 4}
    assert not [w for w in out.windows if w.channel == "c" and w.watermark_ms == LONG_MIN]


def test_an_active_channel_lagging_the_fleet_still_re_delivers_exactly_its_span():
    for lag in (1, 2):
        obs, wins = committed_run(lag_s={"b": lag})
        commits = sorted({o.delivered_ms for o in obs})[3:-1]
        for anchor in [c + offset for c in commits for offset in (1, 250)]:
            dose, _ = crash_dose(obs, wins, anchor)
            assert dose == {"a": 4, "b": 4, "c": 4}, f"lag {lag} s, anchor {anchor}"


def test_a_crash_re_delivers_exactly_the_windows_fired_while_its_span_was_processed():
    trace = FaultTrace.load(AT_LEAST_ONCE_TRACE)
    obs, wins = committed_run()
    commits = sorted({o.delivered_ms for o in obs})[3:-1]
    anchors = [c + offset for c in commits for offset in (1, 250)]
    assert len(anchors) > 60
    boundary_cases = re_delivered = 0
    for anchor in anchors:
        out = apply_pipeline_crash(obs, wins, trace, speedup=20.0, anchors_wall_ms=[anchor])
        copies = Counter(w.key for w in out.windows)
        got = {key for key, n in copies.items() if n == 2}
        expected = set()
        for ch in {o.channel for o in obs}:
            seen = [o for o in obs if o.channel == ch and o.delivered_ms < anchor]
            frontier = max(o.event_ts_ms for o in seen)
            first = min(
                (o for o in seen if o.event_ts_ms >= frontier - trace.crashes[0].replay_span_ms),
                key=lambda o: o.event_ts_ms,
            )
            for w in wins:
                if w.channel != ch or w.delivered_ms >= anchor:
                    continue
                # The job's own clock decides: fired after the span's first reading was
                # processed. A window fired at that reading's watermark fired before it.
                if w.operator_ms > first.operator_ms:
                    expected.add(w.key)
                elif w.watermark_ms == first.watermark_ms:
                    boundary_cases += 1
        assert got == expected, f"anchor {anchor}"
        re_delivered += len(got)
    assert re_delivered and boundary_cases  # both sides of the boundary were exercised


def test_a_derived_pipeline_crash_run_exports_from_the_reference(tmp_path):
    condition = Condition(
        "crash",
        DATA,
        [{"type": "pipeline_crash", "trace": str(tmp_path / "t.json"), "crashes_per_hour": 20}],
        {"late_policy": "drop", "speedup": 20},
        seed=3,
    )
    alo_trace().save(tmp_path / "t.json")
    ref_dir = tmp_path / reference_of(condition).run_id
    ref_dir.mkdir()
    obs, wins = clean_run(n=600)
    write_observations(obs, ref_dir / "observed.parquet")
    write_windows(wins, ref_dir / "windows.parquet")
    (ref_dir / "run_meta.json").write_text(
        json.dumps({"speedup": 20.0, "t0_ms": 0, "interval_ms": 1000})
    )
    run_dir = derive_pipeline_crash(condition, out_root=tmp_path)
    stream = read_table(run_dir / "stream.parquet")
    windows = read_table(run_dir / "windows.parquet")
    assert any(r["duplicate_suspect"] for r in stream)
    assert any(r["recovery_in_progress"] for r in stream)
    assert {"completeness", "expected", "duplicate_suspects"} <= set(windows[0])
    meta = json.loads((run_dir / "run_meta.json").read_text())
    assert meta["derived_from"] == reference_of(condition).run_id
    assert pq.read_table(run_dir / "faults.parquet").num_rows > 0


def test_the_stream_export_has_one_row_per_delivered_reading_in_arrival_order(tmp_path):
    obs, wins = clean_run(n=30)
    readings, _ = compute_signals(obs, wins)
    write_stream(
        tmp_path / "s.parquet",
        obs,
        readings,
        sources={"a": "dev", "b": "dev"},
        delivery_mode="exactly_once",
        slide_ms=10_000,
    )
    rows = read_table(tmp_path / "s.parquet")
    assert len(rows) == len(obs)
    assert [r["arrival_index"] for r in rows] == sorted(r["arrival_index"] for r in rows)
    assert {r["source_id"] for r in rows} == {"dev"}
    assert rows[0]["window_slot"] == 0 and rows[-1]["delivery_mode"] == "exactly_once"
    assert all(r["watermark_ms"] != LONG_MIN for r in rows[10:])
