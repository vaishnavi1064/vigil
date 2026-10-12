"""Capturing what the detector actually saw, record by record, from the Flink job's output.

With `--observed-topic` the scoring job emits one observation per reading at the keyed
operator -- the point where the detector runs -- carrying what the operator knew when the
reading reached it: its processing time, its watermark, what its windows did with the reading
(included, partly included, dropped, side-output, or re-fired a window already scored), and
which restart attempt it was. That stream is the experiment's view of "the input to the
detector", and it is read here.

Everything an observation carries is live-available inside the operator. That matters
because the pipeline-state signals the detectors and the completeness-aware scorer consume
are derived from exactly these fields; fault ground truth never enters this module.

Two timestamps, because a reader downstream of an exactly-once sink does not see a record
when the operator processed it: it sees it when the transaction holding it commits, up to a
checkpoint interval later. `operator_ms` is when the in-pipeline detector saw the reading;
`delivered_ms` is when this reader did.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass

from vigil.delivery import DeliveryMode, consumer_isolation
from vigil.pifa.injectors import FaultRecord

DISPOSITIONS = ("in", "partial", "dropped", "side", "refire", "revised")


@dataclass(frozen=True, slots=True)
class Observation:
    channel: str
    seq: int
    event_ts_ms: int
    value: float
    operator_ms: int
    watermark_ms: int
    disposition: str
    behind_watermark: bool
    attempt: int
    subtask: int
    delivered_ms: int
    partition: int
    offset: int
    # Position in the order a live downstream reader consumed the stream. This, not the
    # operator's clock, is the order a detector downstream of the pipeline sees readings in.
    arrival_index: int = -1

    @property
    def identity(self) -> tuple[str, int, int]:
        return (self.channel, self.seq, self.event_ts_ms)


def parse_observation(
    raw: bytes | str,
    *,
    delivered_ms: int,
    partition: int = -1,
    offset: int = -1,
    arrival_index: int = -1,
) -> Observation | None:
    try:
        d = json.loads(raw)
        return Observation(
            channel=str(d["channel"]),
            seq=int(d["seq"]),
            event_ts_ms=int(d["ts"]),
            value=float(d["value"]),
            operator_ms=int(d["op_ms"]),
            watermark_ms=int(d["wm"]),
            disposition=str(d["disp"]),
            behind_watermark=bool(d["behind_wm"]),
            attempt=int(d["attempt"]),
            subtask=int(d["sub"]),
            delivered_ms=delivered_ms,
            partition=partition,
            offset=offset,
            arrival_index=arrival_index,
        )
    except (ValueError, KeyError, TypeError):
        return None


@dataclass
class Capture:
    """What one live reader received: readings, fired windows, and records it could not parse."""

    observations: list[Observation]
    windows: list
    malformed: int


def capture(
    bootstrap: str,
    topic: str,
    mode: DeliveryMode | str,
    *,
    idle_s: float = 15.0,
    group: str | None = None,
    should_stop: Callable[[], bool] = lambda: True,
    windows_topic: str | None = None,
) -> Capture:
    """Read the observed topic from the beginning, as a live downstream reader would.

    Runs until `should_stop()` is true *and* the topic has been quiet for `idle_s`. Started
    before the replay and stopped after the drain, it stamps each record with the wall time
    it became readable -- for exactly-once that is when its transaction committed, which can
    be a checkpoint interval after the operator processed it. Started after the run, the
    stamps are only capture times, and the order is still the consumption order.

    With `windows_topic`, the fired-window records are read by the same consumer, so one
    arrival index orders readings and windows together -- which is what lets a sequence
    context be built from only what had arrived before the window it is for.
    """
    from confluent_kafka import Consumer, KafkaError

    from vigil.pifa.inputs import parse_window

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group or f"pifa-observe-{int(time.time() * 1000)}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": consumer_isolation(mode),
            "max.poll.interval.ms": 600_000,
        }
    )
    consumer.subscribe([topic] + ([windows_topic] if windows_topic else []))
    out: list[Observation] = []
    windows: list = []
    malformed = 0
    arrivals = 0
    idle_since = time.monotonic()
    try:
        while not (should_stop() and time.monotonic() - idle_since >= idle_s):
            # Small batches and a short timeout, so a record's stamp is within ~100 ms of
            # when it became readable rather than within a one-second poll.
            messages = consumer.consume(num_messages=500, timeout=0.1)
            if not messages:
                continue
            idle_since = time.monotonic()
            now = int(time.time() * 1000)
            for message in messages:
                if message.error():
                    if message.error().code() != KafkaError._PARTITION_EOF:
                        malformed += 1
                    continue
                if windows_topic and message.topic() == windows_topic:
                    record = parse_window(message.value(), delivered_ms=now, arrival_index=arrivals)
                    target = windows
                else:
                    record = parse_observation(
                        message.value(),
                        delivered_ms=now,
                        partition=message.partition(),
                        offset=message.offset(),
                        arrival_index=arrivals,
                    )
                    target = out
                arrivals += 1
                if record is None:
                    malformed += 1
                else:
                    target.append(record)
    finally:
        consumer.close()
    return Capture(observations=out, windows=windows, malformed=malformed)


def arrival_order(observations: Iterable[Observation]) -> list[Observation]:
    """The order a downstream reader received readings in."""
    return sorted(observations, key=lambda o: o.arrival_index)


def operator_order(observations: Iterable[Observation]) -> list[Observation]:
    """The order the in-pipeline operator processed readings in."""
    return sorted(observations, key=lambda o: (o.operator_ms, o.subtask, o.partition, o.offset))


def write_observations(observations: Iterable[Observation], path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = [asdict(o) for o in observations]
    names = list(Observation.__dataclass_fields__)
    pq.write_table(pa.table({n: [r[n] for r in rows] for n in names}), path)


def read_observations(path) -> list[Observation]:
    import pyarrow.parquet as pq

    return [
        Observation(**row)
        for row in pq.read_table(path, columns=list(Observation.__dataclass_fields__)).to_pylist()
    ]


@dataclass
class DeliverySummary:
    """What reached the detector, set against what was sent. Evaluation only."""

    observations: int
    distinct_readings: int
    duplicate_deliveries: int
    readings_seen_more_than_once: int
    dispositions: dict[str, int]
    # For each injected fault kind: how the pipeline disposed of the readings it touched.
    fault_dispositions: dict[str, dict[str, int]]
    # Readings the injector touched that never reached the operator at all.
    faulted_never_observed: dict[str, int]


def summarise(observations: list[Observation], faults: list[FaultRecord]) -> DeliverySummary:
    seen = Counter(o.identity for o in observations)
    # A reading's fate is its first observation's. Later copies are re-deliveries, and for an
    # injected duplicate it is those copies' fate that the fault is about.
    deliveries: dict[tuple[str, int, int], list[Observation]] = {}
    for o in arrival_order(observations):
        deliveries.setdefault(o.identity, []).append(o)
    by_fault: dict[str, Counter] = {}
    missing: Counter = Counter()
    for f in faults:
        copies = deliveries.get((f.channel, f.seq, f.event_ts_ms), [])
        relevant = copies[1:] if f.fault == "duplicate" else copies[:1]
        if not relevant:
            missing[f.fault] += 1
        for o in relevant:
            by_fault.setdefault(f.fault, Counter())[o.disposition] += 1
    return DeliverySummary(
        observations=len(observations),
        distinct_readings=len(seen),
        duplicate_deliveries=sum(n - 1 for n in seen.values() if n > 1),
        readings_seen_more_than_once=sum(1 for n in seen.values() if n > 1),
        dispositions=dict(Counter(o.disposition for o in observations)),
        fault_dispositions={k: dict(v) for k, v in by_fault.items()},
        faulted_never_observed=dict(missing),
    )
