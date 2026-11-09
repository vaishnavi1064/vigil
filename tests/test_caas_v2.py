"""CAAS v2 (ADR-079): (A) cadence-based completeness for the wait and the update gate, never
the threshold, and (C) the late penalty only while incomplete.

The stream: two channels on a 1 s cadence. `d` reports throughout and carries the pipeline's
watermark forward. `c` stalls from 200 s to 230 s, and its held readings are delivered in one
burst after `d` has reached 245 s: the windows spanning the stall fire short and are completed
by that burst inside the 30 s horizon. Before the stall `c` has delivered 200 readings, more
than the 120 the cadence estimate waits for. `c` also re-sends its 300 s reading and delivers
its 350 s reading late.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

import pytest

from vigil.caas.alerts import decide, effective_threshold, uncertainty
from vigil.caas.config import CAASConfig
from vigil.caas.scoring import CAASMitigation
from vigil.pifa.scoring.detectors import AggregateZScore
from vigil.pifa.scoring.runner import SeriesData, mitigation_dir
from vigil.pifa.signals import LONG_MIN

TAU = 2.0
V1 = {"expected_from_cadence": False}  # v1, pinned: A is on by default since ADR-084
GOLDEN = Path(__file__).parent / "data" / "caas_v1_golden.json"
STALL = (200_000, 230_000)
BURST_AFTER = 245_000


def _value(channel: str, ts: int) -> float:
    base = math.sin(ts / 7_000) + 0.1 * ((ts // 1_000) % 3)
    if channel == "c" and ts in (120_000, 210_000):
        base += 8.0
    return base


def _row(channel: str, ts: int, *, wm: int, late: bool = False) -> dict:
    return {
        "series_id": "s",
        "source_id": channel,
        "channel": channel,
        "seq": ts // 1_000 + 1,
        "event_time_ms": ts,
        "arrival_index": 0,
        "arrival_time_ms": 0,
        "operator_time_ms": 0,
        "value": _value(channel, ts),
        "window_slot": ts // 10_000,
        "disposition": "late" if late else "in",
        "attempt": 0,
        "watermark_ms": wm,
        "delivery_mode": "exactly_once",
        "duplicate_suspect": False,
        "sequence_gap_before": 0,
        "behind_watermark": late,
        "watermark_lag_ms": 5_000.0,
        "recovery_in_progress": False,
    }


def stalled_stream(*, jitter: bool = False) -> list[dict]:
    """Delivery order: per second, `d` then `c`; `c` is silent during the stall and its held
    readings arrive together right after `d`'s 245 s reading."""
    rows: list[dict] = []
    held: list[int] = []
    for ts in range(0, 400_001, 1_000):
        wm = max(ts - 5_000, LONG_MIN)
        rows.append(_row("d", ts, wm=wm))
        c_ts = ts + (((ts // 1_000) % 7) * 150 if jitter else 0)
        if STALL[0] <= ts < STALL[1]:
            held.append(c_ts)
        elif ts != 350_000:
            rows.append(_row("c", c_ts, wm=wm))
        if ts == 300_000:
            rows.append(_row("c", c_ts, wm=wm))  # a re-send of the same reading
        if ts == BURST_AFTER:
            rows += [_row("c", h, wm=wm, late=h < wm) for h in held]
        if ts == 360_000:
            rows.append(_row("c", 350_000, wm=wm, late=True))
    for i, r in enumerate(rows):
        r["arrival_index"] = r["arrival_time_ms"] = r["operator_time_ms"] = i
    return rows


def score(stream=None, **config) -> list[dict]:
    return CAASMitigation(**config).score(
        AggregateZScore(warmup_samples=30), SeriesData("s", [], stream or stalled_stream())
    )


def first_firing(rows: list[dict], channel: str, start: int) -> dict:
    return next(
        r
        for r in rows
        if r["channel"] == channel and r["start_ms"] == start and r["kind"] == "fire"
    )


def _canonical(obj) -> str:
    return json.dumps(obj, sort_keys=True, allow_nan=True, default=str)


# -- defaults reproduce v1 -------------------------------------------------------------------


def test_with_a_off_caas_reproduces_the_v1_scored_rows_alerts_and_directory_exactly():
    # The golden file was written by the code before ADR-079 (commit 4ce1d20) from this same
    # stream: the scored rows, the alert events, and the scoring directory's name. A is on by
    # default since ADR-084, so v1 is pinned explicitly.
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    rows = score(**V1)
    events = [e.as_dict() for e in decide(rows, TAU, CAASConfig(**V1))]
    assert _canonical(rows) == _canonical(golden["rows"])
    assert _canonical(events) == _canonical(golden["events"])
    assert mitigation_dir("caas", CAASMitigation(**V1).scoring_params) == golden["directory"]
    assert CAASConfig(**V1).label == "caas-PAS"


def test_the_default_is_v2_with_a_alone():
    # ADR-084: A entered the freeze on its fresh test; C stayed off.
    assert CAASConfig().expected_from_cadence and not CAASConfig().late_penalty_only_incomplete
    assert CAASConfig().label == "caas-PASK"
    assert score() == score(expected_from_cadence=True)


# -- (A) cadence-based completeness ------------------------------------------------------------


def test_cadence_completeness_sees_the_window_a_stall_cut_short():
    v1 = first_firing(score(**V1), "c", 190_000)
    # The blind spot (ADR-079 context): 10 of 30 readings, reported complete.
    assert v1["observed"] == 10 and v1["completeness"] == 1.0
    a = first_firing(score(expected_from_cadence=True), "c", 190_000)
    assert a["completeness"] == 1.0  # v1's value still travels, for the threshold
    assert a["completeness_cadence"] == pytest.approx(10 / 30)


def test_cadence_completeness_falls_back_to_the_reconciled_count_until_the_cadence_is_known():
    # Fewer than K = 120 distinct readings before the window: no cadence yet.
    early = [r for r in score(expected_from_cadence=True) if r["kind"] == "fire"]
    for r in early:
        if r["end_ms"] <= 100_000:
            assert r["completeness_cadence"] == r["completeness"]
    # A spacing whose coefficient of variation is above 0.1: no cadence either.
    jittered = score(stalled_stream(jitter=True), expected_from_cadence=True)
    fired = [r for r in jittered if r["kind"] == "fire" and r["channel"] == "c"]
    assert fired and all(r["completeness_cadence"] == r["completeness"] for r in fired)


def test_cadence_completeness_never_moves_the_threshold():
    row = {
        "completeness": 1.0,
        "completeness_cadence": 0.5,
        "observed": 15,
        "expected": 15,
        "duplicate_suspects": 0,
        "late_in_span": 3,
    }
    on, off = CAASConfig(expected_from_cadence=True), CAASConfig(**V1)
    assert uncertainty(row, on) == uncertainty(row, off)
    assert effective_threshold(TAU, row, on) == effective_threshold(TAU, row, off)


def _version(i, score_, *, completeness, cadence, kind="fire", revision=0):
    return {
        "series_id": "s",
        "channel": "c",
        "start_ms": 0,
        "end_ms": 30_000,
        "kind": kind,
        "revision": revision,
        "arrival_index": i,
        "score": score_,
        "completeness": completeness,
        "completeness_cadence": cadence,
        "observed": 30,
        "expected": 30,
        "duplicate_suspects": 0,
        "late_in_span": 0,
        "decision_event_ms": 40_000 + i,
    }


def test_with_cadence_completeness_a_short_window_waits_for_its_completion():
    rows = [
        _version(0, 5.0, completeness=1.0, cadence=0.8),
        _version(1, 5.0, completeness=1.0, cadence=1.0, kind="revision", revision=1),
    ]
    v1 = [e.event for e in decide(rows, TAU, CAASConfig(**V1))]
    v2 = [e.event for e in decide(rows, TAU, CAASConfig(expected_from_cadence=True))]
    assert v1 == ["alert"]
    assert v2 == ["provisional", "confirm"]


def test_a_row_scored_without_cadence_completeness_is_refused_when_a_is_on():
    row = _version(0, 5.0, completeness=1.0, cadence=0.8)
    del row["completeness_cadence"]
    with pytest.raises(ValueError, match="cadence"):
        decide([row], TAU, CAASConfig(expected_from_cadence=True))


class _SpyZScore(AggregateZScore):
    def __init__(self):
        super().__init__(warmup_samples=30)
        self.updates: list[tuple[str, int, int]] = []

    def update(self, w):
        self.updates.append((w.channel, w.start_ms, len(w.values)))
        super().update(w)


def test_the_update_gate_reads_cadence_completeness_when_a_is_on():
    def updates(**config):
        spy = _SpyZScore()
        CAASMitigation(**config).score(spy, SeriesData("s", [], stalled_stream()))
        return [n for ch, start, n in spy.updates if (ch, start) == ("c", 190_000)]

    assert updates(**V1) == [10]  # v1 folds the stall-shortened window in at its first firing
    assert updates(expected_from_cadence=True) == [30]  # v2 waits for the completed window


# -- (C) the late penalty only while incomplete ------------------------------------------------


def test_the_late_penalty_applies_only_while_incomplete_when_c_is_on():
    complete = _version(0, 5.0, completeness=1.0, cadence=1.0) | {"late_in_span": 30}
    short = _version(0, 5.0, completeness=0.8, cadence=0.8) | {"late_in_span": 30}
    c_on = CAASConfig(late_penalty_only_incomplete=True)
    assert uncertainty(complete, CAASConfig()) == pytest.approx(0.5)
    assert uncertainty(complete, c_on) == 0.0
    assert uncertainty(short, c_on) == pytest.approx(0.2 + 0.5)


# -- configuration: scoring directories, labels, the point path, the analysis grid -----------


def test_a_is_a_scoring_setting_only_while_protection_is_on():
    def directory(**params):
        return mitigation_dir("caas", CAASMitigation(**params).scoring_params)

    assert directory(**V1) != directory()
    assert directory(protect=False, **V1) == directory(protect=False)
    assert directory(late_penalty_only_incomplete=True) == directory()
    # The protection-off run carries both completeness values, so it serves A on and off.
    rows = score(protect=False)
    assert all("completeness_cadence" in r for r in rows if r["kind"] != "expire")


def test_the_v2_switches_have_their_own_label_letters():
    assert CAASConfig(expected_from_cadence=True).label == "caas-PASK"
    assert CAASConfig(late_penalty_only_incomplete=True, **V1).label == "caas-PASL"
    assert CAASConfig(expected_from_cadence=True, late_penalty_only_incomplete=True).label == (
        "caas-PASKL"
    )
    off = CAASConfig(provisional=False, adaptive=False, protect=False, **V1)
    assert off.label == "caas-none"


def test_point_level_caas_is_untouched_by_the_v2_switches():
    v2 = CAASConfig(expected_from_cadence=True, late_penalty_only_incomplete=True)
    assert v2.point_scoring_params() == CAASConfig().point_scoring_params()
    assert v2.point_label == CAASConfig().point_label == "caas-pt-PS"


def test_the_v2_grid_expands_each_scoring_run_into_its_two_decision_settings(tmp_path):
    from vigil.pifa.analysis import decision_settings

    def labels(**params):
        d = tmp_path / mitigation_dir("caas", CAASMitigation(**params).scoring_params)
        d.mkdir(exist_ok=True)
        meta = {
            "mitigation": "caas",
            "level": "aggregate",
            "scoring_params": CAASMitigation(**params).scoring_params,
        }
        (d / "mitigation.json").write_text(json.dumps(meta), encoding="utf-8")
        return sorted(label for label, _ in decision_settings(d, "caas-v2", None))

    assert labels(**V1) == ["caas-PAS", "caas-PASL"]
    assert labels() == ["caas-PASK", "caas-PASKL"]
