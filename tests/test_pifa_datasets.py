"""Clean streams from the benchmarks and recordings: selection, labels kept aside, the wire.

Fixture series mimic TSB-AD's naming and layout so the selection logic is tested without
the 2 GB corpus; one test reads the real corpus when it has been fetched, to pin the format
the loaders were written against.
"""

from __future__ import annotations

import csv
from pathlib import Path

import numpy as np
import pytest

from vigil.pifa.datasets import (
    DEFAULT_ROOTS,
    FILE_LISTS,
    DataSelection,
    SeriesMeta,
    label_table,
    load_series,
    select_series,
    source_map,
    to_readings,
)
from vigil.pifa.recordings import RecordedReading, read_recording, replayable, write_recording
from vigil.pifa.streams import clean_stream, write_stream_tables


def write_series(root: Path, name: str, values: np.ndarray, labels: list[int], header=None):
    root.mkdir(parents=True, exist_ok=True)
    values = values.reshape(len(labels), -1)
    header = header or (
        ["Data"] if values.shape[1] == 1 else [f"c{i}" for i in range(values.shape[1])]
    )
    with (root / f"{name}.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow([*header, "Label"])
        for row, label in zip(values.tolist(), labels, strict=True):
            w.writerow([*row, label])


def write_list(lists: Path, name: str, series: list[str]) -> None:
    lists.mkdir(parents=True, exist_ok=True)
    with (lists / name).open("w", newline="", encoding="utf-8") as fh:
        fh.write("file_name\n" + "\n".join(f"{s}.csv" for s in series))


@pytest.fixture
def corpus(tmp_path):
    root = tmp_path / "TSB-AD-U"
    lists = tmp_path / "lists"
    rng = np.random.default_rng(0)
    a = "001_NAB_id_1_Facility_tr_100_1st_150"
    b = "002_YAHOO_id_1_WebService_tr_100_1st_120"
    c = "003_NAB_id_2_Traffic_tr_100_1st_900"  # first anomaly far into the series
    # The name lies about the first anomaly, as 032_WSD_id_4 does in the real corpus.
    d = "004_WSD_id_4_WebService_tr_500_1st_9999"
    write_series(root, a, rng.normal(size=300), [1 if 150 <= i < 160 else 0 for i in range(300)])
    write_series(root, b, rng.normal(size=300), [1 if 120 <= i < 125 else 0 for i in range(300)])
    write_series(root, c, rng.normal(size=1000), [1 if i >= 900 else 0 for i in range(1000)])
    write_series(root, d, rng.normal(size=400), [1 if 50 <= i < 52 else 0 for i in range(400)])
    write_list(lists, "TSB-AD-U-Tuning.csv", [a])
    write_list(lists, "TSB-AD-U-Eva-Full.csv", [b, c, d])
    write_list(lists, "TSB-AD-U-Eva.csv", [b, c])
    return root, lists


def select(corpus, **kwargs):
    root, lists = corpus
    return select_series(DataSelection(dataset="tsb-ad-u", root=root, **kwargs), file_lists=lists)


def test_the_name_is_parsed_but_anomalies_come_from_the_labels(corpus):
    root, _ = corpus
    meta = SeriesMeta.from_path("tsb-ad-u", root / "004_WSD_id_4_WebService_tr_500_1st_9999.csv")
    assert (meta.family, meta.domain, meta.train_points) == ("WSD", "WebService", 500)
    series = load_series(meta)
    ranges = series.anomaly_ranges()
    assert [(r.start, r.end) for r in ranges] == [(50, 51)]  # not 9999


def test_selection_follows_the_benchmarks_own_splits(corpus):
    assert [s.meta.series_id[:3] for s in select(corpus, split="tuning").series] == ["001"]
    assert [s.meta.series_id[:3] for s in select(corpus, split="eval").series] == ["002", "003"]
    assert len(select(corpus, split="eval-full").series) == 3
    assert len(select(corpus, split="all").series) == 4


def test_families_and_limit_narrow_the_selection(corpus):
    got = select(corpus, split="all", families=["nab"])
    assert {s.meta.family for s in got.series} == {"NAB"}
    assert len(select(corpus, split="all", limit=2).series) == 2


def test_truncation_that_cuts_off_every_label_excludes_the_series_and_says_so(corpus):
    got = select(corpus, split="eval", max_points=500)
    assert [s.meta.series_id[:3] for s in got.series] == ["002"]
    assert got.excluded_no_anomaly_in_span == ["003_NAB_id_2_Traffic_tr_100_1st_900"]
    kept = got.series[0]
    assert kept.points == 300 and kept.truncated_from is None


def test_random_order_is_reproducible_from_its_seed(corpus):
    a = select(corpus, split="all", order="random", seed=3)
    b = select(corpus, split="all", order="random", seed=3)
    assert [s.meta.series_id for s in a.series] == [s.meta.series_id for s in b.series]


def test_an_unknown_setting_or_split_is_refused():
    with pytest.raises(ValueError):
        DataSelection.from_config({"dataset": "tsb-ad-u", "splt": "eval"})
    with pytest.raises(ValueError):
        DataSelection.from_config({"dataset": "tsb-ad-u", "split": "test"})
    with pytest.raises(ValueError):
        DataSelection.from_config({"dataset": "ucr"})


def test_series_share_one_event_time_grid_and_carry_no_labels(corpus):
    series = select(corpus, split="eval-full").series
    readings = to_readings(series, interval_ms=1_000, t0_ms=1_000_000)
    assert len(readings) == sum(s.points for s in series)
    by_channel: dict[str, list] = {}
    for r in readings:
        by_channel.setdefault(r.channel, []).append(r)
        assert r.injected is None and r.origin is None
    for channel_readings in by_channel.values():
        assert [r.seq for r in channel_readings] == list(range(1, len(channel_readings) + 1))
        assert all(r.event_ts_ms == 1_000_000 + (r.seq - 1) * 1_000 for r in channel_readings)
    assert [r.event_ts_ms for r in readings] == sorted(r.event_ts_ms for r in readings)


def test_labels_are_ranges_in_index_and_event_time(corpus):
    series = select(corpus, split="tuning").series
    assert label_table(series, interval_ms=500, t0_ms=10_000) == [
        {
            "series_id": "001_NAB_id_1_Facility_tr_100_1st_150",
            "start_index": 150,
            "end_index": 159,
            "start_ms": 10_000 + 150 * 500,
            "end_ms": 10_000 + 159 * 500,
        }
    ]


def test_a_multivariate_series_is_one_device_with_a_channel_per_feature(tmp_path):
    rng = np.random.default_rng(1)
    values = rng.normal(size=(200, 5))
    values[:, 2] *= 50.0  # the most variable column
    values[:, 4] = 3.0  # a constant column
    write_series(tmp_path, "001_MSL_id_1_Sensor_tr_50_1st_60", values, [0] * 60 + [1] + [0] * 139)
    meta = SeriesMeta.from_path("tsb-ad-m", tmp_path / "001_MSL_id_1_Sensor_tr_50_1st_60.csv")
    series = load_series(meta, max_features=2)
    assert series.values.shape == (200, 2)
    assert "c2" in series.feature_names and "c4" not in series.feature_names
    assert series.channels == [f"{meta.series_id}.f000", f"{meta.series_id}.f001"]
    assert set(source_map([series]).values()) == {meta.series_id}


@pytest.mark.skipif(
    not (DEFAULT_ROOTS["tsb-ad-u"].exists() and FILE_LISTS.exists()),
    reason="TSB-AD-U not fetched (python scripts/fetch_tsb_ad.py --track U)",
)
def test_the_real_corpus_has_the_format_the_loaders_assume():
    got = select_series(
        DataSelection(dataset="tsb-ad-u", split="tuning", limit=3, max_points=5_000)
    )
    assert len(got.series) == 3
    for s in got.series:
        assert s.feature_names == ["Data"]
        assert set(np.unique(s.labels)) <= {0, 1}
        assert np.isfinite(s.values).all()


# -- recordings --------------------------------------------------------------------------


def recorded(channel: str, seq: int, ts: int, value: float = 1.0) -> RecordedReading:
    return RecordedReading(channel, channel.split(".")[0], seq, ts, value, "inverters", ts + 5)


def test_a_recording_keeps_its_real_cadence_and_is_resequenced_densely(tmp_path):
    rows = [
        recorded("INV_1.pr", 7, 1_000),
        recorded("INV_1.pr", 1, 3_700),  # the bridge restarted: its sequence went back to 1
        recorded("INV_2.pr", 4, 2_000),
        recorded("INV_1.eff", 9, 1_000),
    ]
    write_recording(rows, tmp_path / "r.parquet")
    rec = replayable(read_recording(tmp_path / "r.parquet"), t0_ms=50_000)
    pr = [r for r in rec.readings if r.channel == "INV_1.pr"]
    assert [(r.seq, r.event_ts_ms) for r in pr] == [(1, 50_000), (2, 52_700)]
    assert rec.devices == 2 and rec.sources["INV_1.eff"] == "INV_1"


def test_a_recording_can_be_put_on_a_regular_grid_and_cut_to_n_devices():
    rows = [recorded(f"INV_{d}.pr", i, i * 1_370) for d in range(4) for i in range(1, 6)]
    rec = replayable(rows, t0_ms=0, timing="index", interval_ms=1_000, max_devices=2)
    assert rec.devices == 2
    assert {r.event_ts_ms for r in rec.readings} == {0, 1_000, 2_000, 3_000, 4_000}


# -- the dispatch ------------------------------------------------------------------------


def test_clean_stream_dispatches_and_writes_its_evaluation_tables(corpus, tmp_path):
    root, lists = corpus
    stream = clean_stream(
        {"dataset": "tsb-ad-u", "root": str(root), "split": "eval", "interval_ms": 1_000},
        t0_ms=0,
        file_lists=lists,
    )
    assert stream.labelled and len(stream.series) == 2
    write_stream_tables(stream, tmp_path / "run")
    import pyarrow.parquet as pq

    assert pq.read_table(tmp_path / "run" / "labels.parquet").num_rows == 2
    ar1 = clean_stream({"dataset": "ar1", "channels": 2, "points": 10}, t0_ms=0)
    assert not ar1.labelled and len(ar1.readings) == 20
    with pytest.raises(ValueError):
        clean_stream({"dataset": "nab"}, t0_ms=0)
