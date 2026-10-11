"""Producer-side fault injection: turn a clean stream into the stream a faulty pipeline sends.

The chaos suite (`vigil.chaos`) proves the platform *recovers* from broken processes. These
injectors answer a different question -- what reaches a detector when the pipeline
misbehaves at a controlled rate -- so they work on the stream itself rather than on
containers. Each one rewrites an **emission schedule**: the readings to send, and the
virtual time at which the producer sends each one. A clean schedule sends every reading at
its own event time. A late event is sent later than that; a duplicate is sent twice; a
stalled source holds its readings and releases them in a burst; a lagging source sends
everything late by a constant. The schedule is then replayed into Kafka at a fixed speed
(`vigil.pifa.replay`) and flows through the real pipeline, so what happens to a late or
duplicated reading -- included, dropped, scored twice -- is decided by the pipeline and
recorded from its output, not assumed here.

**Ground truth is a by-product, and it is for evaluation only.** Every injector returns the
list of readings it touched and how. Nothing that scores a window may read it (the no-leakage
rule): a detector or a mitigation sees only what the pipeline delivered and what the pipeline
itself could know about it.

**Rates are exact, not expected.** At rate r over N eligible readings an injector touches
exactly round(r * N) of them, chosen uniformly without replacement. A Bernoulli draw per
reading would add sampling noise to the independent variable of every experiment, and a 1%
condition that happened to come out at 1.3% would be a confound nobody asked for.

**Each injector draws from its own seeded stream** (`inject` derives it from the run seed,
the injector's position and its name), so adding a second fault to a configuration does not
change which readings the first one chose. Conditions that share a fault therefore share its
exact targets, and their comparison isolates the fault that differs.
"""

from __future__ import annotations

import math
import random
import zlib
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field, replace

from vigil.pifa.delays import DelayDistribution
from vigil.readings import Reading


@dataclass(frozen=True, slots=True)
class Emission:
    """One send: a reading and the virtual time the producer sends it.

    `copy` is 0 for the original send and n for the nth re-send of the same reading. A
    re-send is byte-identical -- same channel, sequence, event time and value -- because
    that is what a retry or a replay produces, and it is what makes it detectable by
    identity at all.

    `source` is the device the channel belongs to. For a univariate series it is the
    channel itself; for a multi-sensor fleet it groups the channels that fail together, so
    a lagging or stalled *device* moves all of its metrics at once.
    """

    channel: str
    seq: int
    event_ts_ms: int
    value: float
    emit_ms: int
    copy: int = 0
    source: str = ""

    @property
    def identity(self) -> tuple[str, int, int]:
        return (self.channel, self.seq, self.event_ts_ms)

    def reading(self) -> Reading:
        # Labels never travel in the stream: anomaly labels and fault ground truth are
        # evaluation-side only, so the reading on the wire carries neither.
        return Reading(
            channel=self.channel, seq=self.seq, event_ts_ms=self.event_ts_ms, value=self.value
        )


@dataclass(frozen=True, slots=True)
class FaultRecord:
    """Ground truth for one touched reading. Evaluation only."""

    fault: str
    channel: str
    seq: int
    event_ts_ms: int
    # When the affected send goes out, and how far that is from when it would have gone out
    # had this injector not run. For a duplicate it is the re-send's time and its gap.
    emit_ms: int
    shift_ms: int
    copy: int = 0
    # Stall and lag faults act on episodes of many readings; the id ties them together.
    episode: str | None = None


def clean_schedule(readings: Iterable[Reading], source_of: Callable[[str], str] | None = None):
    """The schedule an unfaulted pipeline sends: every reading at its own event time."""
    return [
        Emission(
            channel=r.channel,
            seq=r.seq,
            event_ts_ms=r.event_ts_ms,
            value=r.value,
            emit_ms=r.event_ts_ms,
            source=source_of(r.channel) if source_of else r.channel,
        )
        for r in readings
    ]


def schedule_order(emission: Emission) -> tuple:
    """Send order. Ties at one instant keep event-time order, so a released burst arrives
    in the order its readings were produced rather than shuffled."""
    return (emission.emit_ms, emission.event_ts_ms, emission.channel, emission.seq, emission.copy)


def _exact_sample(rng: random.Random, population: int, rate: float) -> list[int]:
    if not 0.0 <= rate <= 1.0:
        raise ValueError(f"rate must be in [0, 1], got {rate}")
    k = int(round(rate * population))
    return sorted(rng.sample(range(population), k)) if k else []


class FaultInjector(ABC):
    """Rewrites a schedule. Must not mutate its input."""

    name: str

    @abstractmethod
    def apply(
        self, schedule: list[Emission], rng: random.Random
    ) -> tuple[list[Emission], list[FaultRecord]]: ...

    @abstractmethod
    def describe(self) -> dict: ...


@dataclass
class DuplicateInjector(FaultInjector):
    """Re-send a fraction of readings, each once, `gap` after the original.

    The controlled form of what an at-least-once pipeline does after a crash: the same
    record, delivered again. A small gap is a producer retry; a gap of a checkpoint interval
    or more is a replay. Natural crash-induced duplication is produced by the pipeline itself
    under at-least-once and recorded from its output (`vigil.pifa.traces`), not here.
    """

    rate: float
    gap: DelayDistribution = field(default_factory=lambda: DelayDistribution("fixed", 0.0))
    name: str = "duplicate"

    def apply(self, schedule, rng):
        originals = [i for i, e in enumerate(schedule) if e.copy == 0]
        chosen = _exact_sample(rng, len(originals), self.rate)
        out = list(schedule)
        faults = []
        for slot in chosen:
            original = schedule[originals[slot]]
            gap = self.gap.sample(rng)
            again = replace(original, emit_ms=original.emit_ms + gap, copy=original.copy + 1)
            out.append(again)
            faults.append(
                FaultRecord(
                    fault=self.name,
                    channel=again.channel,
                    seq=again.seq,
                    event_ts_ms=again.event_ts_ms,
                    emit_ms=again.emit_ms,
                    shift_ms=gap,
                    copy=again.copy,
                )
            )
        return out, faults

    def describe(self):
        return {"fault": self.name, "rate": self.rate, "gap": self.gap.describe()}


@dataclass
class LateInjector(FaultInjector):
    """Delay a fraction of readings by a drawn amount.

    Whether a delayed reading is *late* -- behind the watermark when it arrives -- depends on
    the pipeline's out-of-orderness bound and on what else is in its partition, so it is not
    asserted here. Set `delay.min_ms` above the bound to make every delayed reading late; the
    pipeline's own record of what it did with each one is the ground truth that counts.
    """

    rate: float
    delay: DelayDistribution
    name: str = "late"

    def apply(self, schedule, rng):
        originals = [i for i, e in enumerate(schedule) if e.copy == 0]
        chosen = _exact_sample(rng, len(originals), self.rate)
        out = list(schedule)
        faults = []
        for slot in chosen:
            index = originals[slot]
            before = schedule[index]
            delay = self.delay.sample(rng)
            out[index] = replace(before, emit_ms=before.emit_ms + delay)
            faults.append(
                FaultRecord(
                    fault=self.name,
                    channel=before.channel,
                    seq=before.seq,
                    event_ts_ms=before.event_ts_ms,
                    emit_ms=before.emit_ms + delay,
                    shift_ms=delay,
                )
            )
        return out, faults

    def describe(self):
        return {"fault": self.name, "rate": self.rate, "delay": self.delay.describe()}


def balanced_partitions(channels: Iterable[str], partitions: int) -> dict[str, int]:
    """Round-robin placement of channels over partitions, in sorted channel order.

    Hashing a handful of channels onto six partitions leaves some partitions empty, and an
    empty partition is not a property of the pipeline under study: it holds the watermark
    for a full idleness timeout at the start of every run and after every restart, which at
    replay speed is minutes of event time. The live fleet has hundreds of channels and no
    empty partition, so the replay places channels explicitly to match that.
    """
    return {c: i % partitions for i, c in enumerate(sorted(set(channels)))}


def kafka_partition(channel: str, partitions: int) -> int:
    """The partition librdkafka's default partitioner puts a keyed record on.

    `consistent_random`: CRC32 of the key modulo the partition count. Stalling "a
    partition" from the producer side means stalling every channel this maps there, and the
    replay checks the mapping against the partitions the broker actually reports.
    """
    return zlib.crc32(channel.encode()) % partitions


@dataclass
class StallInjector(FaultInjector):
    """Hold every reading of a stalled unit for `duration_ms`, then release them together.

    A unit is a source (a device) or a Kafka partition. While a unit is stalled its windows
    can close without it, which is how an incomplete window reaches a detector: the pipeline
    decided the span was finished because everything else had moved past it. When the hold
    lifts the readings arrive in one burst, behind the watermark.

    `rate` is the fraction of each unit's span that is stalled: episodes of `duration_ms` are
    placed uniformly, without overlapping within a unit, until round(rate * span / duration)
    of them exist across all units. Explicit `episodes` -- (unit, start_ms) pairs -- replace
    the random placement, which is how a recorded trace or a hand-built test pins them.
    """

    duration_ms: int
    rate: float = 0.0
    scope: str = "source"
    partitions: int = 0
    # Where each channel is placed when the replay assigns partitions explicitly. Without it
    # a partition stall assumes the producer's default keyed placement.
    partition_map: dict[str, int] | None = None
    episodes: Sequence[tuple[str, int]] | None = None
    name: str = "stall"

    def __post_init__(self) -> None:
        if self.scope not in ("source", "partition"):
            raise ValueError(f"stall scope must be 'source' or 'partition', got {self.scope!r}")
        if self.scope == "partition" and self.partitions <= 0 and self.partition_map is None:
            raise ValueError("a partition stall needs the partition count or map")
        if self.duration_ms <= 0:
            raise ValueError("a stall needs a positive duration")

    def unit_of(self, emission: Emission) -> str:
        if self.scope == "partition":
            if self.partition_map is not None:
                return f"p{self.partition_map[emission.channel]}"
            return f"p{kafka_partition(emission.channel, self.partitions)}"
        return emission.source or emission.channel

    def _place(self, schedule, rng) -> list[tuple[str, int]]:
        spans: dict[str, tuple[int, int]] = {}
        for e in schedule:
            unit = self.unit_of(e)
            lo, hi = spans.get(unit, (e.emit_ms, e.emit_ms))
            spans[unit] = (min(lo, e.emit_ms), max(hi, e.emit_ms))
        units = sorted(spans)
        total_span = sum(hi - lo for lo, hi in spans.values())
        wanted = int(round(self.rate * total_span / self.duration_ms))
        placed: dict[str, list[int]] = {u: [] for u in units}
        episodes: list[tuple[str, int]] = []
        attempts = 0
        while len(episodes) < wanted and attempts < 100 * max(wanted, 1):
            attempts += 1
            unit = rng.choice(units)
            lo, hi = spans[unit]
            if hi - lo < self.duration_ms:
                continue
            start = rng.randrange(lo, hi - self.duration_ms + 1)
            if any(abs(start - other) < self.duration_ms for other in placed[unit]):
                continue
            placed[unit].append(start)
            episodes.append((unit, start))
        return sorted(episodes, key=lambda ep: (ep[1], ep[0]))

    def apply(self, schedule, rng):
        episodes = list(self.episodes) if self.episodes is not None else self._place(schedule, rng)
        by_unit: dict[str, list[tuple[int, str]]] = {}
        for n, (unit, start) in enumerate(episodes):
            by_unit.setdefault(unit, []).append((start, f"{self.name}-{n:04d}"))
        out = list(schedule)
        faults = []
        for index, e in enumerate(schedule):
            for start, episode in by_unit.get(self.unit_of(e), ()):
                if start <= e.emit_ms < start + self.duration_ms:
                    release = start + self.duration_ms
                    out[index] = replace(e, emit_ms=release)
                    faults.append(
                        FaultRecord(
                            fault=self.name,
                            channel=e.channel,
                            seq=e.seq,
                            event_ts_ms=e.event_ts_ms,
                            emit_ms=release,
                            shift_ms=release - e.emit_ms,
                            copy=e.copy,
                            episode=episode,
                        )
                    )
                    break
        return out, faults

    def describe(self):
        out = {
            "fault": self.name,
            "duration_ms": self.duration_ms,
            "rate": self.rate,
            "scope": self.scope,
        }
        if self.scope == "partition":
            out["partitions"] = self.partitions
        if self.episodes is not None:
            out["episodes"] = [list(ep) for ep in self.episodes]
        return out


@dataclass
class SourceLagInjector(FaultInjector):
    """Send every reading of a chosen set of sources late by a per-source constant.

    The multi-sensor fault: one device's telemetry runs behind its neighbours', so any
    window or decision that compares devices at the same instant is comparing one device's
    present with another's past. Lag is drawn once per lagged source and held for
    [start_ms, end_ms), the whole run by default.

    `rate` is the fraction of sources lagged, rounded to a whole number but never below one
    when it is positive -- a fleet of eight devices has no 1% of a device -- unless explicit
    `sources` are given.
    """

    lag: DelayDistribution
    rate: float = 0.0
    sources: Sequence[str] | None = None
    start_ms: int | None = None
    end_ms: int | None = None
    name: str = "source_lag"

    def apply(self, schedule, rng):
        all_sources = sorted({e.source or e.channel for e in schedule})
        if self.sources is not None:
            lagged = sorted(set(self.sources) & set(all_sources))
        else:
            k = int(round(self.rate * len(all_sources)))
            if self.rate > 0:
                k = max(k, 1)
            lagged = sorted(rng.sample(all_sources, min(k, len(all_sources))))
        lags = {s: self.lag.sample(rng) for s in lagged}
        lo = -math.inf if self.start_ms is None else self.start_ms
        hi = math.inf if self.end_ms is None else self.end_ms
        out = list(schedule)
        faults = []
        for index, e in enumerate(schedule):
            source = e.source or e.channel
            if source in lags and lo <= e.emit_ms < hi:
                shift = lags[source]
                out[index] = replace(e, emit_ms=e.emit_ms + shift)
                faults.append(
                    FaultRecord(
                        fault=self.name,
                        channel=e.channel,
                        seq=e.seq,
                        event_ts_ms=e.event_ts_ms,
                        emit_ms=e.emit_ms + shift,
                        shift_ms=shift,
                        copy=e.copy,
                        episode=f"{self.name}-{source}",
                    )
                )
        return out, faults

    def describe(self):
        out = {"fault": self.name, "rate": self.rate, "lag": self.lag.describe()}
        if self.sources is not None:
            out["sources"] = list(self.sources)
        if self.start_ms is not None:
            out["start_ms"] = self.start_ms
        if self.end_ms is not None:
            out["end_ms"] = self.end_ms
        return out


@dataclass
class InjectionResult:
    schedule: list[Emission]
    faults: list[FaultRecord]
    injectors: list[dict]
    seed: int


def injector_rng(seed: int, position: int, name: str) -> random.Random:
    """A stream per injector, so adding one fault never moves another fault's targets."""
    return random.Random(f"vigil-pifa:{seed}:{position}:{name}")


def inject(schedule: list[Emission], injectors: Sequence[FaultInjector], seed: int):
    """Apply injectors in order and return the send-ordered schedule plus ground truth."""
    current = list(schedule)
    faults: list[FaultRecord] = []
    for position, injector in enumerate(injectors):
        current, touched = injector.apply(current, injector_rng(seed, position, injector.name))
        faults.extend(touched)
    current.sort(key=schedule_order)
    return InjectionResult(
        schedule=current,
        faults=faults,
        injectors=[i.describe() for i in injectors],
        seed=seed,
    )
