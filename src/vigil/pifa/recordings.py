"""Recorded live streams: the solar fleet captured to Parquet, then replayed like a benchmark.

The live feed has no history API (ADR-011), so a multi-sensor experiment on it needs a
recording made first. A recording keeps what the feed actually delivered -- each reading's
channel, its device, its sequence and its own event timestamp -- so a replay can preserve the
feed's real cadence and irregularity (`timing="recorded"`) or put every channel on a regular
grid like the benchmarks (`timing="index"`).

It carries no labels: the feed is unlabelled by construction. What a recording supports is
the half of the evaluation that needs none -- a pipeline-induced alert is one present in a
faulted run and absent from the clean reference run of the same recording.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from vigil.readings import Reading

_COLUMNS = ("channel", "source", "seq", "event_ts_ms", "value", "topic", "received_wall_ms")


@dataclass(frozen=True)
class RecordedReading:
    channel: str
    source: str
    seq: int
    event_ts_ms: int
    value: float
    topic: str
    received_wall_ms: int


def source_of(channel: str) -> str:
    """The device a solar channel belongs to: `INV_001.pr_local` -> `INV_001`."""
    return channel.split(".", 1)[0]


def write_recording(rows: list[RecordedReading], path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({c: [getattr(r, c) for r in rows] for c in _COLUMNS}), path)


def read_recording(path: Path) -> list[RecordedReading]:
    import pyarrow.parquet as pq

    return [RecordedReading(**row) for row in pq.read_table(path).to_pylist()]


@dataclass
class ReplayableRecording:
    readings: list[Reading]
    sources: dict[str, str]  # channel -> device
    channels: int
    devices: int
    span_ms: int


def replayable(
    rows: list[RecordedReading],
    *,
    t0_ms: int,
    timing: str = "recorded",
    interval_ms: int = 1_000,
    max_devices: int = 0,
    min_readings_per_channel: int = 0,
) -> ReplayableRecording:
    """Re-anchor a recording at `t0_ms`, re-sequenced densely per channel.

    Sequences are re-assigned because the live bridge's own sequence restarts with the
    process (ADR-046) and a recording may span restarts; dense per-channel sequences are what
    the reconciliation signals and the duplicate detection rely on.
    """
    if timing not in ("recorded", "index"):
        raise ValueError("timing must be 'recorded' or 'index'")
    rows = sorted(rows, key=lambda r: (r.event_ts_ms, r.channel, r.seq))
    counts: dict[str, int] = {}
    for r in rows:
        counts[r.channel] = counts.get(r.channel, 0) + 1
    keep = {c for c, n in counts.items() if n >= min_readings_per_channel}
    if max_devices:
        devices = sorted({source_of(c) for c in keep})[:max_devices]
        keep = {c for c in keep if source_of(c) in set(devices)}
    rows = [r for r in rows if r.channel in keep]
    origin = rows[0].event_ts_ms if rows else 0
    seq: dict[str, int] = {}
    out = []
    for r in rows:
        seq[r.channel] = seq.get(r.channel, 0) + 1
        ts = (
            t0_ms + (r.event_ts_ms - origin)
            if timing == "recorded"
            else t0_ms + (seq[r.channel] - 1) * interval_ms
        )
        out.append(Reading(r.channel, seq=seq[r.channel], event_ts_ms=ts, value=r.value))
    out.sort(key=lambda r: (r.event_ts_ms, r.channel))
    sources = {c: source_of(c) for c in keep}
    span = (out[-1].event_ts_ms - out[0].event_ts_ms) if out else 0
    return ReplayableRecording(
        readings=out,
        sources=sources,
        channels=len(keep),
        devices=len(set(sources.values())),
        span_ms=span,
    )
