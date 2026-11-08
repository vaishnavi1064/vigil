"""Point-level CAAS (ADR-081) and the `point-reorder` baseline, on hand-built delivered streams.

One test per component a reviewer would ask about: an alert raised on an out-of-order arrival
is confirmed or retracted once its slot settles in event order (P1); missing readings lower
the trailing completeness and raise the threshold (P2); a copy never folds (P3); the baseline
scores exactly as event-order scoring would; with every component off the point path is
`none`; and nothing on the point path opens labels or fault ground truth.

Only the public interfaces are imported, so against code without point-level CAAS these fail
on behaviour rather than on an import.
"""

from __future__ import annotations

import builtins
import io
import json
import math

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from vigil.caas.config import CAASConfig
from vigil.pifa.alerting import baseline_units, caas_units
from vigil.pifa.mitigations import build_mitigation
from vigil.pifa.scoring.detectors import AggregateZScore, PointZScore
from vigil.pifa.scoring.runner import SeriesData, observation_of, run_scoring

TAU = 3.0


def reading(i, ts, value, *, wm=None, disposition="in", copy=False):
    return {
        "series_id": "s",
        "source_id": "s",
        "channel": "s",
        "seq": ts // 1_000 + 1,
        "event_time_ms": ts,
        "arrival_index": i,
        "arrival_time_ms": i,
        "operator_time_ms": i,
        "value": value,
        "window_slot": ts // 10_000,
        "disposition": disposition,
        "attempt": 0,
        "watermark_ms": wm if wm is not None else ts - 5_000,
        "delivery_mode": "at_least_once",
        "duplicate_suspect": copy,
        "sequence_gap_before": 0,
        "behind_watermark": False,
        "watermark_lag_ms": 5_000.0,
        "recovery_in_progress": False,
    }


def base(t_s):
    return float(t_s % 2)  # 0, 1, 0, 1, ...: mean 0.5, spread 0.5


def stream(until_s, *, values=None, late=None, dropped=(), copies=()):
    """One reading per second in event order, except: `late` maps an event second to the
    second after which it is delivered (with the watermark it would carry then); `dropped`
    seconds are delivered with disposition `dropped`; `copies` are delivered twice in a row."""
    values = values or {}
    late = late or {}
    rows = []
    held = {after: t for t, after in late.items()}
    for t in range(until_s + 1):
        if t not in late:
            v = values.get(t, base(t))
            disposition = "dropped" if t in dropped else "in"
            rows.append(reading(0, t * 1_000, v, disposition=disposition))
            if t in copies:
                rows.append(reading(0, t * 1_000, v, copy=True))
        if t in held:
            t_late = held[t]
            rows.append(
                reading(0, t_late * 1_000, values.get(t_late, base(t_late)), wm=t * 1_000 - 5_000)
            )
    for i, r in enumerate(rows):
        r["arrival_index"] = r["arrival_time_ms"] = r["operator_time_ms"] = i
    return rows


def scored(rows, mitigation="caas", **params):
    rows_out = build_mitigation(mitigation, params).score(PointZScore(), SeriesData("s", [], rows))
    return rows_out


def events_by_second(rows, **config):
    units = caas_units(rows, TAU, CAASConfig(**config))
    return {u.start_ms // 1_000: u for u in units}


# -- P1: provisional at arrival, settled in event order ---------------------------------


def out_of_order():
    # 200 s: a 4.0 reading after a quiet past, in order -- clear at arrival and at settle.
    # 252 s: another 4.0, delivered before the 20.0 at 250 s that precedes it in event time.
    # In event order the 20.0 is folded first and widens the reference, so 252 s no longer
    # clears once it settles; as delivered, it cleared.
    return stream(330, values={200: 4.0, 250: 20.0, 252: 4.0}, late={250: 255})


def test_an_out_of_order_alert_is_provisional_and_retracted_once_it_settles_in_event_order():
    rows = scored(out_of_order())
    arrive = {r["start_ms"] // 1_000: r for r in rows if r["kind"] == "arrive"}
    settle = {r["start_ms"] // 1_000: r for r in rows if r["kind"] == "settle"}
    assert arrive[252]["score"] >= TAU > settle[252]["score"]
    units = events_by_second(rows, point_trailing=False)
    assert units[252].raised_event_ms is not None and units[252].retracted
    assert not units[252].confirmed


def test_an_alert_that_still_clears_in_event_order_is_confirmed_at_settle():
    rows = scored(out_of_order())
    units = events_by_second(rows, point_trailing=False)
    assert units[200].confirmed and not units[200].retracted
    settle_200 = next(r for r in rows if r["kind"] == "settle" and r["start_ms"] == 200_000)
    # Confirmed when the watermark passed 200 s + the horizon, not when it arrived.
    assert units[200].confirmed_event_ms == settle_200["decision_event_ms"] > 200_000 + 30_000
    assert units[200].raised_event_ms < units[200].confirmed_event_ms


def test_without_p1_each_reading_is_decided_at_arrival_and_the_retracted_one_alerts():
    units = events_by_second(scored(out_of_order()), point_trailing=False, point_provisional=False)
    assert units[252].confirmed and units[252].confirmed_event_ms == units[252].raised_event_ms


# -- P2: trailing cadence completeness raises the threshold after missing readings ------


def test_trailing_completeness_drops_after_a_stall_and_raises_the_threshold():
    rows = scored(stream(600, dropped=range(300, 340)))  # 40 readings never forwarded
    settle = {r["start_ms"] // 1_000: r for r in rows if r["kind"] == "settle"}
    assert settle[250]["point_completeness"] == 1.0
    assert settle[350]["point_completeness"] == pytest.approx(160 / 200)
    assert settle[560]["point_completeness"] == 1.0  # the gap has left the trailing span
    # The same score is judged against tau before the gap and tau * 1.2 after it.
    from vigil.caas.points import point_threshold

    on = CAASConfig(point_trailing=True)
    assert point_threshold(TAU, settle[250], on) == TAU
    assert point_threshold(TAU, settle[350], on) == pytest.approx(TAU * 1.2)
    assert point_threshold(TAU, settle[350], CAASConfig(point_trailing=False)) == TAU


def test_a_score_between_tau_and_the_raised_threshold_alerts_only_without_p2():
    rows = scored(stream(600, dropped=range(300, 340)))
    target = next(r for r in rows if r["kind"] == "settle" and r["start_ms"] == 350_000)
    target["score"] = TAU * 1.1
    for r in rows:
        if r["start_ms"] == 350_000 and r["kind"] == "arrive":
            r["score"] = 0.0
    assert 350 in events_by_second(rows, point_trailing=False)
    assert 350 not in events_by_second(rows, point_trailing=True)


def test_the_cadence_is_learned_from_delivered_event_times_only():
    from vigil.caas.points import TrailingCompleteness

    t = TrailingCompleteness(span=10, warmup=5)
    for ts in (0, 2_000, 4_000, 6_000):
        t.observe("c", ts)
    assert t.measure("c", 8_000) == (0, 0, 1.0)  # not learned yet: complete by definition
    t.observe("c", 8_000)
    assert t.measure("c", 10_000) == (5, 5, 1.0)  # cadence 2 s, five slots since the first


# -- P3: copies never fold --------------------------------------------------------------


def test_a_copy_never_folds_under_protection_and_folds_without_it():
    plain = scored(stream(260, values={150: 9.0}))
    copied = scored(stream(260, values={150: 9.0}, copies={150}))
    copied_off = scored(stream(260, values={150: 9.0}, copies={150}), point_protect=False)

    def later(rows):
        return [
            (r["start_ms"], r["score"])
            for r in rows
            if r["kind"] == "settle" and r["start_ms"] > 150_000 and r["score"] is not None
        ]

    assert later(copied) == later(plain)
    assert later(copied_off) != later(plain)


# -- the baseline, and the ablation identity --------------------------------------------


def test_point_reorder_scores_exactly_as_event_order_scoring_does():
    rows = stream(330, values={250: 20.0, 252: 4.0, 300: 7.0}, late={250: 255, 300: 306})
    out = scored(rows, "point-reorder")
    detector, expected = PointZScore(), {}
    for r in sorted(rows, key=lambda r: (r["event_time_ms"], r["arrival_index"])):
        o = observation_of(r)
        expected[r["event_time_ms"]] = detector.score(o)
        detector.update(o)
    assert out and all(r["kind"] == "settle" for r in out)
    for r in out:
        a, b = r["score"], expected[r["start_ms"]]
        assert (math.isnan(a) and b is None) or a == pytest.approx(b, abs=1e-12)
    # and they are point-level CAAS's settle versions with P3 off
    settle = [r for r in scored(rows, point_protect=False) if r["kind"] == "settle"]
    assert [(r["start_ms"], r["score"]) for r in settle] == [
        (r["start_ms"], r["score"]) for r in out
    ]


def test_point_reorder_refuses_a_window_level_detector():
    data = SeriesData("s", [], stream(60))
    with pytest.raises(ValueError, match="point detector"):
        build_mitigation("point-reorder", {}).score(AggregateZScore(), data)


def test_with_every_component_off_the_point_path_is_none():
    rows = stream(330, values={200: 4.0, 250: 20.0, 252: 4.0}, late={250: 255})
    off = {"point_provisional": False, "point_trailing": False, "point_protect": False}
    caas = scored(rows, **off)
    none = scored(rows, "none")
    arrive = [r for r in caas if r["kind"] == "arrive"]
    assert [(r["start_ms"], r["score"]) for r in arrive] == [
        (r["start_ms"], r["score"]) for r in none
    ]
    as_none = {(u.start_ms, u.raised_event_ms) for u in baseline_units(none, TAU)}
    as_caas = {(u.start_ms, u.raised_event_ms) for u in caas_units(caas, TAU, CAASConfig(**off))}
    assert as_caas == as_none and as_none


def test_window_level_caas_keeps_its_scoring_directory_and_points_get_their_own():
    from vigil.pifa.inputs import InputLevel

    caas = build_mitigation("caas", {})
    assert caas.scoring_params_for(InputLevel.AGGREGATE) == CAASConfig().scoring_params()
    assert caas.scoring_params_for(InputLevel.RAW) == CAASConfig().point_scoring_params()
    assert CAASConfig().point_label == "caas-pt-PS"
    assert CAASConfig(point_trailing=True).point_label == "caas-pt-PTS"


# -- leakage: the point path reads the delivered stream and nothing else ----------------


def test_the_point_path_never_opens_labels_or_fault_ground_truth(tmp_path, monkeypatch):
    run = tmp_path / "runs" / "r0"
    run.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(stream(330, late={250: 255})), run / "stream.parquet")
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "series_id": "s",
                    "source_id": "s",
                    "channel": "s",
                    "start_ms": 0,
                    "end_ms": 30_000,
                    "kind": "fire",
                    "revision": 0,
                    "ts": [0],
                    "values": [0.0],
                    "score": 0.0,
                    "operator_ms": 0,
                    "watermark_ms": 0,
                    "attempt": 0,
                    "delivered_ms": 0,
                    "arrival_index": 0,
                }
            ]
        ),
        run / "windows.parquet",
    )
    for forbidden in ("labels.parquet", "faults.parquet"):
        pq.write_table(pa.table({"series_id": ["s"]}), run / forbidden)
    (run / "run_meta.json").write_text(json.dumps({"config_hash": "x"}), encoding="utf-8")

    opened: list[str] = []
    real_open, real_read = builtins.open, pq.read_table

    def spy_open(file, *args, **kwargs):
        opened.append(str(file))
        return real_open(file, *args, **kwargs)

    def spy_read(source, *args, **kwargs):
        opened.append(str(source))
        return real_read(source, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", spy_open)
    monkeypatch.setattr(io, "open", spy_open)
    monkeypatch.setattr(pq, "read_table", spy_read)
    for mitigation in ("caas", "point-reorder"):
        run_scoring(run, "zscore-point", out_root=tmp_path / "scores", mitigation=mitigation)
    assert not [p for p in opened if p.endswith(("labels.parquet", "faults.parquet"))]
    caas_dirs = list((tmp_path / "scores" / "r0" / "zscore-point").glob("caas-*"))
    kinds = {r["kind"] for r in real_read(caas_dirs[0] / "s.parquet").to_pylist()}
    assert kinds == {"arrive", "settle"}
    meta = json.loads((caas_dirs[0] / "mitigation.json").read_text(encoding="utf-8"))
    assert meta["level"] == "raw" and meta["scoring_params"] == CAASConfig().point_scoring_params()


def test_the_point_default_is_p1_and_p3_with_p2_off():
    # ADR-082: P2 cost a true anomaly after stalls in its dev evaluation; it stays a switch.
    config = CAASConfig()
    assert config.point_provisional and config.point_protect and not config.point_trailing
    # P2 is a decision setting, so turning it back on reuses the same scoring run.
    assert CAASConfig(point_trailing=True).point_scoring_params() == config.point_scoring_params()
