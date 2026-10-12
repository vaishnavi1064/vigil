"""The Stage-1 export: what a run hands to the offline scorer.

Per run directory (`experiments/pifa/runs/<run_id>/`):

  stream.parquet   one row per delivered reading, in arrival order: series and source ids,
                   event time, arrival time, value, window slot, the pipeline's disposition,
                   the delivery mode and every reading-level pipeline-state signal;
  windows.parquet  one row per window the pipeline fired, with its members, kind, in-job
                   score and every window-level pipeline-state signal;
  faults.parquet   injector ground truth (evaluation only);
  labels.parquet   anomaly ranges (evaluation only);
  series.parquet   per-series metadata;
  run_meta.json    git SHA, config hash, seed, timestamps, library versions, hardware.

The scorer reads only the first two to build detector inputs. The two evaluation-only files
sit beside them and nothing on the detector side opens them (ADR-056's no-leakage rule).
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

from vigil.pifa.inputs import FiredWindow
from vigil.pifa.observe import Observation
from vigil.pifa.signals import ReadingSignals, WindowSignals


def series_of(channel: str) -> str:
    """A multivariate channel is `<series>.fNNN`; a univariate one is the series itself."""
    head, _, tail = channel.rpartition(".")
    if head and tail.startswith("f") and tail[1:].isdigit():
        return head
    return channel


def write_stream(
    path: Path,
    observations: Sequence[Observation],
    signals: Sequence[ReadingSignals],
    *,
    sources: dict[str, str],
    delivery_mode: str,
    slide_ms: int,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    by_arrival = {s.arrival_index: s for s in signals}
    rows = []
    for o in sorted(observations, key=lambda o: o.arrival_index):
        s = by_arrival[o.arrival_index]
        rows.append(
            {
                "series_id": series_of(o.channel),
                "source_id": sources.get(o.channel, o.channel),
                "channel": o.channel,
                "seq": o.seq,
                "event_time_ms": o.event_ts_ms,
                "arrival_index": o.arrival_index,
                "arrival_time_ms": o.delivered_ms,
                "operator_time_ms": o.operator_ms,
                "value": o.value,
                "window_slot": o.event_ts_ms // slide_ms,
                "disposition": o.disposition,
                "attempt": o.attempt,
                "watermark_ms": o.watermark_ms,
                "delivery_mode": delivery_mode,
                "duplicate_suspect": s.duplicate_suspect,
                "sequence_gap_before": s.sequence_gap_before,
                "behind_watermark": s.behind_watermark,
                "watermark_lag_ms": s.watermark_lag_ms,
                "recovery_in_progress": s.recovery_in_progress,
            }
        )
    pq.write_table(pa.Table.from_pylist(rows, schema=_stream_schema()), path)


def _stream_schema():
    import pyarrow as pa

    return pa.schema(
        [
            ("series_id", pa.string()),
            ("source_id", pa.string()),
            ("channel", pa.string()),
            ("seq", pa.int64()),
            ("event_time_ms", pa.int64()),
            ("arrival_index", pa.int64()),
            ("arrival_time_ms", pa.int64()),
            ("operator_time_ms", pa.int64()),
            ("value", pa.float64()),
            ("window_slot", pa.int64()),
            ("disposition", pa.string()),
            ("attempt", pa.int32()),
            ("watermark_ms", pa.int64()),
            ("delivery_mode", pa.string()),
            ("duplicate_suspect", pa.bool_()),
            ("sequence_gap_before", pa.int64()),
            ("behind_watermark", pa.bool_()),
            ("watermark_lag_ms", pa.float64()),
            ("recovery_in_progress", pa.bool_()),
        ]
    )


def write_windows_with_signals(
    path: Path,
    windows: Sequence[FiredWindow],
    signals: Sequence[WindowSignals],
    *,
    sources: dict[str, str],
    delivery_mode: str,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    by_arrival = {s.arrival_index: s for s in signals}
    rows = []
    for w in sorted(windows, key=lambda w: w.arrival_index):
        s = by_arrival[w.arrival_index]
        rows.append(
            {
                "series_id": series_of(w.channel),
                "source_id": sources.get(w.channel, w.channel),
                "channel": w.channel,
                "start_ms": w.start_ms,
                "end_ms": w.end_ms,
                "kind": w.kind,
                "revision": w.revision,
                "ts": list(w.ts),
                "values": list(w.values),
                "score": w.score,
                "operator_ms": w.operator_ms,
                "watermark_ms": w.watermark_ms,
                "attempt": w.attempt,
                "delivered_ms": w.delivered_ms,
                "arrival_index": w.arrival_index,
                "delivery_mode": delivery_mode,
                "expected": s.expected,
                "observed": s.observed,
                "completeness": s.completeness,
                "duplicate_suspects": s.duplicate_suspects,
                "late_in_span": s.late_in_span,
                "watermark_lag_ms": s.watermark_lag_ms,
                "recovery_in_progress": s.recovery_in_progress,
            }
        )
    schema = pa.schema(
        [
            ("series_id", pa.string()),
            ("source_id", pa.string()),
            ("channel", pa.string()),
            ("start_ms", pa.int64()),
            ("end_ms", pa.int64()),
            ("kind", pa.string()),
            ("revision", pa.int32()),
            ("ts", pa.list_(pa.int64())),
            ("values", pa.list_(pa.float64())),
            ("score", pa.float64()),
            ("operator_ms", pa.int64()),
            ("watermark_ms", pa.int64()),
            ("attempt", pa.int32()),
            ("delivered_ms", pa.int64()),
            ("arrival_index", pa.int64()),
            ("delivery_mode", pa.string()),
            ("expected", pa.int64()),
            ("observed", pa.int64()),
            ("completeness", pa.float64()),
            ("duplicate_suspects", pa.int64()),
            ("late_in_span", pa.int64()),
            ("watermark_lag_ms", pa.float64()),
            ("recovery_in_progress", pa.bool_()),
        ]
    )
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)


def read_table(path: Path) -> list[dict]:
    import pyarrow.parquet as pq

    return pq.read_table(path).to_pylist()
