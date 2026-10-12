"""Realistic fault traces: what a real crash looked like downstream, replayable onto any data.

Parametric injectors answer "what does a 5% duplicate rate do"; a reviewer will rightly ask
whether real faults look anything like that. So crashes are also *recorded*: a real
TaskManager kill, under each delivery mode, at replay speed 1 so that every processing-time
effect has its real length, observed by a live downstream reader. From that run the shape of
the crash is measured in the reader's terms:

  * **outage** -- how long nothing new became readable;
  * **replay span** -- how much of the stream before the crash was delivered a second time
    after recovery (zero under exactly-once, which is the point of exactly-once);
  * **catch-up** -- how long the recovered job took to work through the backlog and deliver
    readings at their normal latency again.

A trace stores those in event-time milliseconds (wall milliseconds times the recording's
speed, which is 1 for a realistic trace).

**Two ways to replay one, and they are different fault types (ADR-060).** The *upstream
stage crash* (`UpstreamCrashInjector`) applies the shape at the producer: the readings due
during the outage and catch-up are re-timed into the catch-up window, preceded by re-sends
of the replay span, and the result is sent through the pipeline. That is an upstream stage
crashing with this shape -- and the
pipeline's response to it is part of the measurement, because while the producer is silent
the pipeline's partitions go idle, and when they resume together the watermark can jump
ahead of some of them. Measured: replaying the at-least-once trace twice onto a 30-minute
stream dropped 141 of 1,240 re-timed readings as late, where the real crash it was recorded
from made no reading late at all. Replaying *this pipeline's* crash means applying the shape
to the reader's arrival sequence of a clean run, after the pipeline; that belongs to the
export layer, not here.
"""

from __future__ import annotations

import json
import random
import statistics
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path

from vigil.pifa.injectors import Emission, FaultInjector, FaultRecord
from vigil.pifa.observe import Observation, arrival_order


@dataclass(frozen=True)
class CrashShape:
    """One crash as a downstream reader experienced it. Event-time milliseconds."""

    outage_ms: int
    replay_span_ms: int
    replayed_readings: int
    catchup_ms: int
    # The reader's normal latency before the crash, in wall milliseconds: what "caught up"
    # was judged against.
    steady_latency_ms: int


@dataclass
class FaultTrace:
    name: str
    source_run: str
    delivery_mode: str
    speedup: float
    interval_ms: int
    channels: int
    checkpoint_interval_ms: int
    crashes: list[CrashShape]
    notes: list[str] = field(default_factory=list)

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(asdict(self), indent=2), encoding="utf-8")

    @classmethod
    def load(cls, path: Path) -> FaultTrace:
        d = json.loads(path.read_text(encoding="utf-8"))
        d["crashes"] = [CrashShape(**c) for c in d["crashes"]]
        return cls(**d)


def _latency(o: Observation, speedup: float, wall_origin_ms: int, virtual_origin_ms: int) -> float:
    """Wall milliseconds between when the producer sent a reading and when it was readable."""
    sent_wall = wall_origin_ms + (o.event_ts_ms - virtual_origin_ms) / speedup
    return o.delivered_ms - sent_wall


def measure_crash(
    observations: Sequence[Observation],
    *,
    kill_wall_ms: int,
    speedup: float,
    tolerance_ms: float = 2_000.0,
    wall_origin_ms: int | None = None,
    virtual_origin_ms: int | None = None,
) -> CrashShape:
    """Measure one crash from a live reader's observations of a run that contained it.

    The wall/virtual origin is fitted from readings delivered before the kill: their median
    latency is the steady state, and catch-up ends at the first reading after the outage
    whose latency is back within `tolerance_ms` of it.
    """
    ordered = arrival_order(observations)
    before = [o for o in ordered if o.delivered_ms <= kill_wall_ms]
    after = [o for o in ordered if o.delivered_ms > kill_wall_ms]
    if not before or not after:
        raise ValueError("the observations do not straddle the kill")

    # With the replay's own origin, latency is absolute: delivery time minus send time.
    # Without it, anchor on the first reading, and every latency is relative to its.
    if wall_origin_ms is not None and virtual_origin_ms is not None:
        wall_origin, virtual_origin = wall_origin_ms, virtual_origin_ms
    else:
        wall_origin, virtual_origin = ordered[0].delivered_ms, ordered[0].event_ts_ms
    steady = statistics.median(_latency(o, speedup, wall_origin, virtual_origin) for o in before)

    last_before = max(o.delivered_ms for o in before)
    first_after = min(o.delivered_ms for o in after)
    outage_wall = first_after - last_before

    seen_before = {o.identity for o in before}
    replayed = sorted({o.identity for o in after if o.identity in seen_before}, key=lambda i: i[2])
    replay_span = (replayed[-1][2] - replayed[0][2]) if replayed else 0

    caught_up_wall = None
    for o in after:
        if o.identity in seen_before:
            continue
        if _latency(o, speedup, wall_origin, virtual_origin) <= steady + tolerance_ms:
            caught_up_wall = o.delivered_ms
            break
    if caught_up_wall is None:
        caught_up_wall = max(o.delivered_ms for o in after)
    catchup_wall = max(0, caught_up_wall - first_after)

    return CrashShape(
        outage_ms=int(round(outage_wall * speedup)),
        replay_span_ms=int(replay_span),
        replayed_readings=len(replayed),
        catchup_ms=int(round(catchup_wall * speedup)),
        steady_latency_ms=int(round(steady)),
    )


@dataclass
class UpstreamCrashInjector(FaultInjector):
    """Replay recorded crash shapes onto a schedule, as an upstream crash.

    At each crash point A, with shape (outage O, replay span R, catch-up C): re-sends of the
    readings due in [A - R, A), followed by the readings due in [A, A + O + C), are delivered
    in that order spread evenly over [A + O, A + O + C). Under exactly-once R is zero and the
    crash is a pause and a burst; under at-least-once the burst starts with duplicates.

    Crash points are `anchors_ms` (offsets from the schedule start) when given, otherwise
    drawn at `crashes_per_hour` of event time, never closer together than one crash's
    footprint. Shapes are used round-robin.
    """

    trace: FaultTrace
    crashes_per_hour: float = 0.0
    anchors_ms: Sequence[int] | None = None
    name: str = "upstream_crash"

    def _anchors(self, schedule: list[Emission], rng: random.Random) -> list[int]:
        if self.anchors_ms is not None:
            return sorted(self.anchors_ms)
        if not schedule or self.crashes_per_hour <= 0 or not self.trace.crashes:
            return []
        span = schedule[-1].emit_ms - schedule[0].emit_ms
        footprint = max(c.replay_span_ms + c.outage_ms + c.catchup_ms for c in self.trace.crashes)
        wanted = int(round(self.crashes_per_hour * span / 3_600_000))
        anchors: list[int] = []
        attempts = 0
        while len(anchors) < wanted and attempts < 1_000:
            attempts += 1
            a = rng.randrange(footprint, max(footprint + 1, span - footprint))
            if all(abs(a - b) >= 2 * footprint for b in anchors):
                anchors.append(a)
        return sorted(anchors)

    def apply(self, schedule, rng):
        if not schedule:
            return list(schedule), []
        origin = min(e.emit_ms for e in schedule)
        out = list(schedule)
        faults: list[FaultRecord] = []
        for n, offset in enumerate(self._anchors(schedule, rng)):
            shape = self.trace.crashes[n % len(self.trace.crashes)]
            a = origin + offset
            episode = f"{self.name}-{n:04d}"
            start = a + shape.outage_ms
            stop = start + max(shape.catchup_ms, 1)
            resend = [
                i
                for i, e in enumerate(out)
                if e.copy == 0 and a - shape.replay_span_ms <= e.emit_ms < a
            ]
            held = [i for i, e in enumerate(out) if a <= e.emit_ms < stop]
            queue: list[tuple[str, int]] = [("resend", i) for i in resend] + [
                ("held", i)
                for i in sorted(held, key=lambda i: (out[i].emit_ms, out[i].event_ts_ms))
            ]
            additions: list[Emission] = []
            for rank, (kind, i) in enumerate(queue):
                when = start + (rank * (stop - start)) // max(len(queue), 1)
                e = out[i]
                if kind == "resend":
                    copy = replace(e, emit_ms=when, copy=e.copy + 1)
                    additions.append(copy)
                    faults.append(
                        FaultRecord(
                            "upstream_crash_duplicate",
                            e.channel,
                            e.seq,
                            e.event_ts_ms,
                            emit_ms=when,
                            shift_ms=when - e.emit_ms,
                            copy=copy.copy,
                            episode=episode,
                        )
                    )
                else:
                    out[i] = replace(e, emit_ms=when)
                    faults.append(
                        FaultRecord(
                            "upstream_crash_delay",
                            e.channel,
                            e.seq,
                            e.event_ts_ms,
                            emit_ms=when,
                            shift_ms=when - e.emit_ms,
                            copy=e.copy,
                            episode=episode,
                        )
                    )
            out.extend(additions)
        return out, faults

    def describe(self):
        out = {
            "fault": self.name,
            "trace": self.trace.name,
            "delivery_mode": self.trace.delivery_mode,
            "crashes_per_hour": self.crashes_per_hour,
        }
        if self.anchors_ms is not None:
            out["anchors_ms"] = list(self.anchors_ms)
        return out
