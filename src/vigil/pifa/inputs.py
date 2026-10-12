"""The three levels a detector can see the stream at, built from what the pipeline delivered.

A fault reaches a detector differently depending on what the detector scores (ADR-063):

  * **raw** -- one value per reading, in the order the pipeline forwarded them. A duplicate
    is a second point; a dropped late reading is no point at all; a stall is a gap followed
    by a burst.
  * **aggregate** -- one record per window the pipeline fired: count, sum, mean, rate and
    spread over its members. A duplicate inflates the count and pulls the mean toward its
    value; a missing reading thins the window; a re-fire or revision is a second record for
    the same span.
  * **sequence** -- the context a sequence model is fed: the channel's recent history,
    bucketed to a fixed cadence, before the window being scored. A stall is missing buckets;
    a duplicate weights its bucket; a late reading is absent from every context built before
    it arrived.

All three are built **causally** from the delivered streams -- the per-reading observations
and the fired-window records (`flink/scoring_job.py --observed-topic --windows-topic`) -- in
the order a downstream reader received them, so nothing a detector is given depends on
anything delivered after it. The window records are the pipeline's own: exactly the windows
its detector scored, under whatever the delivery mode and late policy did to them, rather than
a reconstruction that would have to guess how an at-least-once restore rolled state back.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from enum import StrEnum

import numpy as np

from vigil.pifa.observe import Observation


class InputLevel(StrEnum):
    RAW = "raw"
    AGGREGATE = "aggregate"
    SEQUENCE = "sequence"


@dataclass(frozen=True, slots=True)
class FiredWindow:
    """One window the operator fired, as delivered downstream."""

    channel: str
    start_ms: int
    end_ms: int
    kind: str  # fire | refire | revision
    revision: int
    ts: tuple[int, ...]
    values: tuple[float, ...]
    score: float | None  # the in-job z-score, None when thin or cold
    operator_ms: int
    watermark_ms: int
    attempt: int
    delivered_ms: int
    arrival_index: int

    @property
    def key(self) -> tuple[str, int]:
        return (self.channel, self.start_ms)


def parse_window(raw: bytes | str, *, delivered_ms: int, arrival_index: int) -> FiredWindow | None:
    try:
        d = json.loads(raw)
        if len(d["ts"]) != len(d["v"]):
            return None
        return FiredWindow(
            channel=str(d["channel"]),
            start_ms=int(d["start"]),
            end_ms=int(d["end"]),
            kind=str(d["kind"]),
            revision=int(d.get("revision", 0)),
            ts=tuple(int(t) for t in d["ts"]),
            values=tuple(float(v) for v in d["v"]),
            score=None if d.get("score") is None else float(d["score"]),
            operator_ms=int(d["op_ms"]),
            watermark_ms=int(d["wm"]),
            attempt=int(d["attempt"]),
            delivered_ms=delivered_ms,
            arrival_index=arrival_index,
        )
    except (ValueError, KeyError, TypeError):
        return None


def write_windows(windows: Iterable[FiredWindow], path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = [{name: getattr(w, name) for name in FiredWindow.__dataclass_fields__} for w in windows]
    for row in rows:
        row["ts"] = list(row["ts"])
        row["values"] = list(row["values"])
    schema = pa.schema(
        [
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
        ]
    )
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)


def read_windows(path) -> list[FiredWindow]:
    import pyarrow.parquet as pq

    # The exported file carries pipeline-state signals beside the record's own fields;
    # only the fields a FiredWindow has are read back.
    fields = list(FiredWindow.__dataclass_fields__)
    out = []
    for row in pq.read_table(path, columns=fields).to_pylist():
        row["ts"] = tuple(row["ts"])
        row["values"] = tuple(row["values"])
        out.append(FiredWindow(**row))
    return out


# -- raw ---------------------------------------------------------------------------------


FORWARDED = frozenset({"in", "partial", "refire", "revised"})


def forwarded_points(observations: Iterable[Observation]) -> list[Observation]:
    """The raw-level stream: readings the pipeline put into at least one window, in arrival
    order, re-deliveries included. A reading it dropped or side-output never reaches a
    detector downstream of it."""
    return sorted(
        (o for o in observations if o.disposition in FORWARDED), key=lambda o: o.arrival_index
    )


# -- aggregate ----------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class WindowAggregates:
    count: int
    distinct_points: int  # members with distinct event times; count minus this is repeats
    total: float
    mean: float
    std: float
    minimum: float
    maximum: float
    rate_per_s: float


def aggregates(window: FiredWindow) -> WindowAggregates:
    n = len(window.values)
    duration_s = max((window.end_ms - window.start_ms) / 1000.0, 1e-9)
    if n == 0:
        return WindowAggregates(0, 0, 0.0, math.nan, math.nan, math.nan, math.nan, 0.0)
    v = np.asarray(window.values, dtype=np.float64)
    return WindowAggregates(
        count=n,
        distinct_points=len(set(window.ts)),
        total=float(v.sum()),
        mean=float(v.mean()),
        std=float(v.std(ddof=1)) if n > 1 else 0.0,
        minimum=float(v.min()),
        maximum=float(v.max()),
        rate_per_s=n / duration_s,
    )


# -- sequence -----------------------------------------------------------------------------


class SequenceContexts:
    """Causal sequence contexts, built from the windows delivered so far.

    Every reading appears in several overlapping windows, so the history keeps, for each
    event time, the members the most recent window carrying it had -- which preserves a
    genuine duplicate inside a window without counting each reading once per window that
    contains it. A context for a window is the bucketed history strictly before its start.
    """

    def __init__(self, bucket_ms: int, context_buckets: int, missing: str = "nan") -> None:
        if missing not in ("nan", "ffill"):
            raise ValueError("missing must be 'nan' or 'ffill'")
        self.bucket_ms = bucket_ms
        self.context_buckets = context_buckets
        self.missing = missing
        self._history: dict[str, dict[int, list[float]]] = {}

    def observe(self, window: FiredWindow) -> None:
        """Fold a delivered window into the history. Call after taking its context."""
        history = self._history.setdefault(window.channel, {})
        replaced: dict[int, list[float]] = {}
        for ts, v in zip(window.ts, window.values, strict=True):
            replaced.setdefault(ts, []).append(v)
        # Only event times this window carries are replaced. A window can legitimately carry
        # fewer readings than an earlier one over the same span -- a `rescore` re-fire scores
        # only what is still buffered -- and that must not erase the earlier evidence.
        history.update(replaced)

    def context(self, window: FiredWindow) -> np.ndarray:
        """`context_buckets` bucket means ending just before the window, oldest first.

        A bucket with no reading is NaN, or the previous bucket's value under `ffill`. The
        array is always full length; leading buckets before any history are NaN under both
        policies, because nothing can be carried forward from before the stream began.
        """
        history = self._history.get(window.channel, {})
        first_bucket = window.start_ms // self.bucket_ms - self.context_buckets
        sums = np.zeros(self.context_buckets)
        counts = np.zeros(self.context_buckets)
        for ts, vals in history.items():
            b = ts // self.bucket_ms - first_bucket
            if 0 <= b < self.context_buckets and ts < window.start_ms:
                sums[b] += sum(vals)
                counts[b] += len(vals)
        out = np.full(self.context_buckets, np.nan)
        present = counts > 0
        out[present] = sums[present] / counts[present]
        if self.missing == "ffill":
            last = np.nan
            for i in range(self.context_buckets):
                if np.isnan(out[i]):
                    out[i] = last
                else:
                    last = out[i]
        return out

    def target(self, window: FiredWindow) -> np.ndarray:
        """The window's own bucket means: what a forecaster is scored against."""
        n = max((window.end_ms - window.start_ms) // self.bucket_ms, 1)
        sums = np.zeros(n)
        counts = np.zeros(n)
        for ts, v in zip(window.ts, window.values, strict=True):
            b = (ts - window.start_ms) // self.bucket_ms
            if 0 <= b < n:
                sums[b] += v
                counts[b] += 1
        out = np.full(n, np.nan)
        out[counts > 0] = sums[counts > 0] / counts[counts > 0]
        return out


@dataclass(frozen=True)
class SequenceInput:
    window: FiredWindow
    context: np.ndarray
    target: np.ndarray


def sequence_inputs(
    windows: Iterable[FiredWindow], *, bucket_ms: int, context_buckets: int, missing: str = "nan"
) -> Iterator[SequenceInput]:
    """Context and target for every delivered window, in arrival order, causally."""
    builder = SequenceContexts(bucket_ms, context_buckets, missing)
    for window in sorted(windows, key=lambda w: w.arrival_index):
        yield SequenceInput(window, builder.context(window), builder.target(window))
        builder.observe(window)
