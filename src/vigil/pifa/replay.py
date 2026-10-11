"""Send an emission schedule into Kafka at a fixed speed, and write its ground truth.

The schedule's times are virtual: milliseconds of the data's own timeline. Replaying them
in real time would take as long as the data spans -- a 20,000-point series at one point a
second is five and a half hours -- so the replay runs `speedup` times faster than the
schedule. That is a real distortion and it is recorded, not hidden: anything the pipeline
does on a *processing-time* clock (partition idleness, checkpoint interval, a TaskManager's
recovery) is `speedup` times longer in the data's timeline than it would be live. A 15 s
recovery at speedup 20 swallows five minutes of event time. That is why the realistic fault
traces (`vigil.pifa.traces`) are recorded at speedup 1 and replayed in event-time units,
and why every run's `run_meta.json` carries the speedup it ran at.

If the producer cannot keep pace with the schedule it falls behind rather than skipping, and
the worst lag behind schedule is reported: a replay that fell seconds behind delivered
different timing from the one it was asked for, and a result taken from it has to say so.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

from vigil.pifa.injectors import Emission, FaultRecord, InjectionResult


@dataclass
class ReplayStats:
    sent: int = 0
    duplicates_sent: int = 0
    virtual_span_ms: int = 0
    wall_s: float = 0.0
    speedup: float = 1.0
    # How far the producer fell behind the schedule at its worst, in wall milliseconds.
    max_behind_ms: float = 0.0
    delivered: int = 0
    failed: int = 0
    # Wall time of the first send and the virtual time it carried. Together they say when
    # the producer sent any reading, which is what a downstream latency is measured from.
    started_wall_ms: int = 0
    virtual_origin_ms: int = 0


class ScheduleReplayer:
    """Publishes a send-ordered schedule, pacing each send to its virtual time / speedup."""

    def __init__(
        self,
        publish: Callable[[Emission], None],
        *,
        speedup: float,
        poll: Callable[[], None] | None = None,
        on_progress: Callable[[int], None] | None = None,
        clock: Callable[[], float] = time.perf_counter,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if speedup <= 0:
            raise ValueError("speedup must be positive")
        self._publish = publish
        self._poll = poll or (lambda: None)
        # Called with the virtual offset of every send, before it goes out. This is how a
        # crash is placed at a point in the data's timeline rather than at a wall-clock time.
        self._on_progress = on_progress or (lambda _offset: None)
        self.speedup = speedup
        self._clock = clock
        self._sleep = sleep

    def run(self, schedule: Sequence[Emission]) -> ReplayStats:
        stats = ReplayStats(speedup=self.speedup)
        if not schedule:
            return stats
        origin_ms = schedule[0].emit_ms
        started = self._clock()
        stats.started_wall_ms = int(time.time() * 1000)
        stats.virtual_origin_ms = origin_ms
        for n, emission in enumerate(schedule):
            due = started + (emission.emit_ms - origin_ms) / 1000.0 / self.speedup
            now = self._clock()
            if due > now:
                self._sleep(due - now)
            else:
                stats.max_behind_ms = max(stats.max_behind_ms, (now - due) * 1000.0)
            self._on_progress(emission.emit_ms - origin_ms)
            self._publish(emission)
            stats.sent += 1
            if emission.copy:
                stats.duplicates_sent += 1
            if n % 1_000 == 0:
                self._poll()
        stats.virtual_span_ms = schedule[-1].emit_ms - origin_ms
        stats.wall_s = self._clock() - started
        return stats


def write_ground_truth(result: InjectionResult, directory: Path) -> Path:
    """`faults.parquet`: one row per touched send. Evaluation only -- see `injectors`."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema(
        [
            ("fault", pa.string()),
            ("channel", pa.string()),
            ("seq", pa.int64()),
            ("event_ts_ms", pa.int64()),
            ("emit_ms", pa.int64()),
            ("shift_ms", pa.int64()),
            ("copy", pa.int32()),
            ("episode", pa.string()),
        ]
    )
    directory.mkdir(parents=True, exist_ok=True)
    rows = [asdict(f) for f in result.faults]
    table = pa.table({name: [r[name] for r in rows] for name in schema.names}, schema=schema)
    path = directory / "faults.parquet"
    pq.write_table(table, path)
    (directory / "injectors.json").write_text(
        json.dumps({"seed": result.seed, "injectors": result.injectors}, indent=2),
        encoding="utf-8",
    )
    return path


def read_ground_truth(directory: Path) -> list[FaultRecord]:
    import pyarrow.parquet as pq

    table = pq.read_table(directory / "faults.parquet")
    return [FaultRecord(**row) for row in table.to_pylist()]
