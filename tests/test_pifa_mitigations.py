"""The baseline mitigations, on hand-built delivered streams.

Each test pins one behaviour a reviewer would ask about: what the reader-side windows do with
a late reading under each of drop, allowed lateness and a fixed delay; which repeats each of
the three deduplicators removes -- including the legitimate ones content-hashing cannot tell
from duplicates; and which windows the reconciliation gate silences.
"""

from __future__ import annotations

import json
import math

import pyarrow as pa
import pyarrow.parquet as pq

from vigil.pifa.mitigations import _ReaderWindows, build_mitigation
from vigil.pifa.scoring.detectors import AggregateZScore
from vigil.pifa.scoring.runner import SeriesData, run_scoring
from vigil.pifa.signals import LONG_MIN


def reading(i, ts, value=0.0, *, seq=None, wm=None, channel="c", disposition="in", **extra):
    return {
        "series_id": channel,
        "source_id": channel,
        "channel": channel,
        "seq": seq if seq is not None else ts // 1_000 + 1,
        "event_time_ms": ts,
        "arrival_index": i,
        "arrival_time_ms": i,
        "operator_time_ms": i,
        "value": value,
        "window_slot": ts // 10_000,
        "disposition": disposition,
        "attempt": 0,
        "watermark_ms": wm if wm is not None else max(ts - 5_000, LONG_MIN),
        "delivery_mode": "exactly_once",
        "duplicate_suspect": False,
        "sequence_gap_before": 0,
        "behind_watermark": False,
        "watermark_lag_ms": 5_000.0,
        "recovery_in_progress": False,
        **extra,
    }


def in_order(until_ms=120_000, start_index=0):
    return [
        reading(start_index + i, ts, float(ts % 7))
        for i, ts in enumerate(range(0, until_ms + 1, 1_000))
    ]


def fired(rows, **windower_kwargs):
    w = _ReaderWindows(**windower_kwargs)
    return [x for r in rows for x in w.add(r)]


def test_reader_windows_fire_when_the_pipelines_watermark_passes_their_end():
    out = fired(in_order())
    first = out[0]
    assert (first["start_ms"], first["end_ms"], first["kind"]) == (-20_000, 10_000, "fire")
    full = next(w for w in out if w["start_ms"] == 30_000)
    assert full["ts"] == list(range(30_000, 60_000, 1_000))
    assert full["completeness"] == 1.0


def late_case():
    """The reading at 75 s is held back and delivered after the one at 95 s, when the
    pipeline's watermark is at 90 s: the 50-80 s and 60-90 s windows have closed, 70-100 s
    has not."""
    rows = [r for r in in_order(95_000) if r["event_time_ms"] != 75_000]
    rows.append(reading(len(rows), 75_000, 99.0, wm=90_000))
    rows += in_order(140_000)[96:]
    for i, r in enumerate(rows):
        r["arrival_index"] = r["arrival_time_ms"] = r["operator_time_ms"] = i
    return rows


def window(out, start, kind="fire"):
    return [w for w in out if w["start_ms"] == start and w["kind"] == kind]


def test_plain_reader_windows_drop_a_reading_whose_window_has_closed():
    out = fired(late_case())
    assert 75_000 not in window(out, 50_000)[0]["ts"]
    assert 75_000 in window(out, 70_000)[0]["ts"]  # this one was still open


def test_allowed_lateness_refires_the_closed_window_as_a_revision():
    out = fired(late_case(), lateness_ms=30_000)
    revised = window(out, 50_000, "revision")
    assert len(revised) == 1 and 75_000 in revised[0]["ts"] and revised[0]["revision"] == 1


def test_a_fixed_delay_scores_once_with_the_late_reading_in():
    out = fired(late_case(), delay_ms=15_000)
    w = window(out, 50_000)
    assert len(w) == 1 and 75_000 in w[0]["ts"]
    assert not [x for x in out if x["kind"] == "revision"]


def test_a_fixed_delay_still_drops_what_arrives_after_its_evaluation():
    out = fired(late_case(), delay_ms=5_000)  # 50-80 s evaluated at watermark 85 s; late at 90 s
    assert 75_000 not in window(out, 50_000)[0]["ts"]


def data_of(rows):
    return SeriesData(rows[0]["series_id"], [], rows)


def test_perfect_dedup_removes_every_repeat_and_records_it():
    rows = in_order(60_000)
    rows.append(reading(len(rows), 30_000, float(30_000 % 7)))  # a re-delivery
    m = build_mitigation("dedup-perfect", {})
    m.score(AggregateZScore(warmup_samples=1), data_of(rows))
    assert [d["event_time_ms"] for d in m.dropped] == [30_000]


def test_ttl_dedup_lets_a_replay_older_than_its_ttl_through():
    rows = in_order(120_000)
    rows.append(reading(len(rows), 10_000, float(10_000 % 7)))  # 110 s after it was first seen
    short, long = (
        build_mitigation("dedup-ttl", {"ttl_ms": 60_000}),
        build_mitigation("dedup-ttl", {"ttl_ms": 200_000}),
    )
    short.score(AggregateZScore(), data_of(rows))
    long.score(AggregateZScore(), data_of(rows))
    assert short.dropped == [] and len(long.dropped) == 1


def test_content_dedup_also_drops_a_stuck_sensors_legitimate_repeats():
    # A stuck sensor: identical values, distinct sequence numbers -- no duplicates at all.
    rows = [reading(i, ts, 4.2) for i, ts in enumerate(range(0, 60_001, 1_000))]
    m = build_mitigation("dedup-content", {"horizon_ms": 30_000})
    m.score(AggregateZScore(), data_of(rows))
    assert len(m.dropped) > 50  # nearly every reading of a flatline is thrown away
    perfect = build_mitigation("dedup-perfect", {})
    perfect.score(AggregateZScore(), data_of(rows))
    assert perfect.dropped == []


def test_the_gate_silences_incomplete_duplicate_and_recovering_windows_only():
    def win(i, **signals):
        base = {
            "series_id": "c",
            "channel": "c",
            "start_ms": i * 10_000,
            "end_ms": i * 10_000 + 30_000,
            "kind": "fire",
            "revision": 0,
            "ts": list(range(i * 10_000, i * 10_000 + 10_000, 1_000)),
            "values": [1.0] * 10,
            "score": None,
            "operator_ms": 0,
            "watermark_ms": 0,
            "attempt": 0,
            "delivered_ms": i,
            "arrival_index": i,
            "completeness": 1.0,
            "expected": 10,
            "observed": 10,
            "duplicate_suspects": 0,
            "late_in_span": 0,
            "watermark_lag_ms": 0.0,
            "recovery_in_progress": False,
        }
        return base | signals

    windows = [
        win(0),
        win(1, completeness=0.9),
        win(2, duplicate_suspects=1),
        win(3, recovery_in_progress=True),
    ]
    rows = build_mitigation("gate", {}).score(
        AggregateZScore(), SeriesData("c", windows, [reading(0, 0)])
    )
    assert [r["suppressed"] for r in rows] == [False, True, True, True]
    lenient = build_mitigation("gate", {"min_completeness": 0.8, "during_recovery": False})
    assert [
        r["suppressed"]
        for r in lenient.score(AggregateZScore(), SeriesData("c", windows, [reading(0, 0)]))
    ] == [False, False, True, False]


def test_every_unit_carries_the_event_time_frontier_at_its_decision():
    rows = in_order(60_000)
    out = build_mitigation("reader-windows", {}).score(AggregateZScore(), data_of(rows))
    for r in out:
        trigger = next(x for x in rows if x["arrival_index"] == r["arrival_index"])
        assert r["decision_event_ms"] == trigger["event_time_ms"]
        assert r["decision_event_ms"] >= r["end_ms"]


def test_an_unknown_parameter_is_refused():
    import pytest

    with pytest.raises(ValueError):
        build_mitigation("dedup-ttl", {"ttl": 5})
    with pytest.raises(ValueError):
        build_mitigation("dedup-everything", {})


def test_the_runner_writes_what_dedup_dropped_beside_the_scores(tmp_path):
    run = tmp_path / "r-r0"
    run.mkdir()
    rows = in_order(60_000)
    rows.append(reading(len(rows), 30_000, float(30_000 % 7)))
    pq.write_table(pa.Table.from_pylist(rows), run / "stream.parquet")
    pq.write_table(
        pa.table(
            {"series_id": pa.array([], pa.string()), "arrival_index": pa.array([], pa.int64())}
        ),
        run / "windows.parquet",
    )
    (run / "run_meta.json").write_text(json.dumps({"config_hash": "x"}))
    run_scoring(run, "zscore", out_root=tmp_path / "s", mitigation="dedup-perfect")
    dropped = pq.read_table(
        tmp_path / "s" / "r-r0" / "zscore" / "dedup-perfect" / "c.dropped.parquet"
    )
    assert dropped.column("event_time_ms").to_pylist() == [30_000]
    scores = pq.read_table(
        tmp_path / "s" / "r-r0" / "zscore" / "dedup-perfect" / "c.parquet"
    ).to_pylist()
    assert scores and all(math.isnan(r["score"]) or r["score"] >= 0 for r in scores)
