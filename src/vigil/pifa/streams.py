"""One entry point from a `data:` config to a clean stream, whatever the source.

A clean stream is what every run starts from: readings on Vigil's wire schema with dense
per-channel sequences, a channel-to-device map for the injectors that act on devices, and
two evaluation-only tables beside it -- labelled anomaly ranges and per-series metadata.
Sources:

  tsb-ad-u, tsb-ad-m  -- the benchmarks, selected by `vigil.pifa.datasets.DataSelection`;
  solar-recording     -- a captured live feed (`vigil.pifa.recordings`), unlabelled;
  ar1                 -- the unlabelled synthetic fleet used to check the fault plumbing.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from vigil.pifa.datasets import (
    FILE_LISTS,
    DataSelection,
    ar1_fleet,
    label_table,
    select_series,
    series_table,
    source_map,
    to_readings,
)
from vigil.pifa.recordings import read_recording, replayable
from vigil.readings import Reading


@dataclass
class CleanStream:
    readings: list[Reading]
    sources: dict[str, str]
    interval_ms: int
    t0_ms: int
    labels: list[dict] = field(default_factory=list)
    series: list[dict] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    @property
    def labelled(self) -> bool:
        return bool(self.labels)


def clean_stream(config: dict, *, t0_ms: int, file_lists: Path = FILE_LISTS) -> CleanStream:
    dataset = config.get("dataset")
    if dataset in ("tsb-ad-u", "tsb-ad-m"):
        selection = DataSelection.from_config(config)
        chosen = select_series(selection, file_lists=file_lists)
        notes = []
        if chosen.excluded_no_anomaly_in_span:
            notes.append(
                f"{len(chosen.excluded_no_anomaly_in_span)} series excluded: truncation to "
                f"{selection.max_points} points left no labelled point"
            )
        if not chosen.series:
            raise ValueError(f"the selection matched no series ({chosen.considered} considered)")
        return CleanStream(
            readings=to_readings(chosen.series, interval_ms=selection.interval_ms, t0_ms=t0_ms),
            sources=source_map(chosen.series),
            interval_ms=selection.interval_ms,
            t0_ms=t0_ms,
            labels=label_table(chosen.series, interval_ms=selection.interval_ms, t0_ms=t0_ms),
            series=series_table(chosen.series),
            notes=notes,
        )
    if dataset == "solar-recording":
        known = {"dataset", "path", "timing", "interval_ms", "max_devices", "min_readings"}
        unknown = set(config) - known
        if unknown:
            raise ValueError(f"unknown solar-recording settings {sorted(unknown)}")
        interval = int(config.get("interval_ms", 1_000))
        rec = replayable(
            read_recording(Path(config["path"])),
            t0_ms=t0_ms,
            timing=config.get("timing", "recorded"),
            interval_ms=interval,
            max_devices=int(config.get("max_devices", 0)),
            min_readings_per_channel=int(config.get("min_readings", 0)),
        )
        return CleanStream(
            readings=rec.readings,
            sources=rec.sources,
            interval_ms=interval,
            t0_ms=t0_ms,
            series=[
                {"series_id": c, "dataset": "solar-recording", "source_id": s}
                for c, s in sorted(rec.sources.items())
            ],
            notes=["unlabelled: only clean-reference-relative metrics apply"],
        )
    if dataset == "ar1":
        interval = int(config.get("interval_ms", 1_000))
        readings = ar1_fleet(
            channels=int(config.get("channels", 8)),
            points=int(config.get("points", 1_800)),
            interval_ms=interval,
            t0_ms=t0_ms,
            seed=int(config.get("seed", 0)),
        )
        return CleanStream(
            readings=readings,
            sources={r.channel: r.channel for r in readings},
            interval_ms=interval,
            t0_ms=t0_ms,
            notes=["unlabelled synthetic fleet: fault plumbing only"],
        )
    raise ValueError(f"unknown dataset {dataset!r}")


def write_stream_tables(stream: CleanStream, directory: Path) -> None:
    """`labels.parquet` and `series.parquet` beside a run. Evaluation only."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    directory.mkdir(parents=True, exist_ok=True)
    label_schema = pa.schema(
        [
            ("series_id", pa.string()),
            ("start_index", pa.int64()),
            ("end_index", pa.int64()),
            ("start_ms", pa.int64()),
            ("end_ms", pa.int64()),
        ]
    )
    pq.write_table(
        pa.Table.from_pylist(stream.labels, schema=label_schema), directory / "labels.parquet"
    )
    if stream.series:
        pq.write_table(pa.Table.from_pylist(stream.series), directory / "series.parquet")
