"""Pipeline-state signals: what a reader downstream of the pipeline can know about completeness.

These are the inputs the completeness-aware scorer (`vigil.caas`) and the binary
reconciliation gate are allowed to use, so they obey the no-leakage rule strictly: every
signal is a function of the records delivered so far and nothing else. Fault ground truth
and labels never enter this module, and `tests/test_pifa_signals.py` checks causality
directly -- cutting the stream after any record leaves every earlier signal unchanged.

Per reading, at its arrival:

  * `duplicate_suspect` -- this (channel, seq, event time) identity was delivered before;
  * `sequence_gap_before` -- how many sequence numbers were skipped between the highest seen
    so far on the channel and this one (the reconciliation ledger's `missing`, live);
  * `behind_watermark` -- the operator said so when it processed the reading;
  * `watermark_lag_ms` -- how far the fleet's event-time frontier, as delivered, runs ahead of
    the newest watermark the pipeline has reported;
  * `recovery_in_progress` -- a restart attempt newer than any seen before has appeared, and
    the pipeline's watermark has not yet regained the point it had reached before it.

Per fired window, at its arrival:

  * `expected` -- readings the span should hold, from reconciliation: every sequence number
    seen with an event time in the span, plus the skipped sequence numbers whose event times,
    interpolated between their seen neighbours, fall in it;
  * `observed` -- distinct event times among the window's members;
  * `completeness` -- observed / expected;
  * `duplicate_suspects` -- members repeating an event time already in the window, plus
    re-delivered identities seen in the span;
  * `late_in_span` -- readings in the span the operator flagged as behind the watermark;
  * the reading-level `watermark_lag_ms` and `recovery_in_progress` at the window's arrival;
  * `completeness_cadence`, only when the tracker is given a cadence setting (CAAS v2's A,
    ADR-079): observed / max(expected, the span's length over the channel's cadence). The
    cadence is the median spacing of the last K distinct readings delivered on the channel,
    trusted only once K have arrived and while the spacing's coefficient of variation is at
    most the given bound; until then this is `completeness` itself. A stalled source sends
    nothing, so reconciliation sees nothing missing in a window the stall cut short; its
    cadence still says how many readings the span should hold.

The interpolation assumes event time rises with the sequence on a channel, which holds for
every replayed source here (each is produced in event-time order and sequenced at the edge).
"""

from __future__ import annotations

import bisect
import math
import statistics
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field

from vigil.pifa.inputs import FiredWindow
from vigil.pifa.observe import Observation

LONG_MIN = -(2**63)


@dataclass(frozen=True, slots=True)
class ReadingSignals:
    arrival_index: int
    channel: str
    seq: int
    event_ts_ms: int
    duplicate_suspect: bool
    sequence_gap_before: int
    behind_watermark: bool
    watermark_lag_ms: float  # NaN until the pipeline has reported a watermark
    recovery_in_progress: bool


@dataclass(frozen=True, slots=True)
class WindowSignals:
    arrival_index: int
    channel: str
    start_ms: int
    end_ms: int
    kind: str
    expected: int
    observed: int
    completeness: float
    duplicate_suspects: int
    late_in_span: int
    watermark_lag_ms: float
    recovery_in_progress: bool
    completeness_cadence: float | None = None


@dataclass
class _Channel:
    seqs: list[int] = field(default_factory=list)  # sorted, distinct
    tss: list[int] = field(default_factory=list)  # event time per seq, same order
    max_seq: int | None = None
    identities: set[tuple[int, int]] = field(default_factory=set)
    late_ts: list[int] = field(default_factory=list)  # sorted
    redelivered_ts: list[int] = field(default_factory=list)  # sorted
    recent_ts: deque[int] | None = None  # the last K distinct event times delivered


class PipelineStateTracker:
    """Consumes the delivered streams in arrival order and emits signals as it goes."""

    def __init__(self, *, cadence: tuple[int, float] | None = None) -> None:
        # (K, max coefficient of variation) for `completeness_cadence`; None leaves it out.
        self._cadence = cadence
        self._channels: dict[str, _Channel] = {}
        self._frontier: int | None = None
        self._watermark: int | None = None
        self._attempt: int | None = None
        self._recovering_until: int | None = None  # the watermark that ends recovery

    # -- shared state ---------------------------------------------------------------------

    def _note_progress(self, attempt: int, watermark: int) -> None:
        if self._attempt is None:
            self._attempt = attempt
        elif attempt > self._attempt:
            # A newer attempt: the pipeline restarted. It is recovering until its watermark
            # is back where it was. A restored source restarts its watermark from nothing,
            # so the lag is measured against the new attempt's own watermark from here on.
            self._attempt = attempt
            if self._watermark is not None:
                self._recovering_until = max(self._watermark, self._recovering_until or LONG_MIN)
            self._watermark = None
        if watermark != LONG_MIN and attempt == self._attempt:
            if self._recovering_until is not None and watermark >= self._recovering_until:
                self._recovering_until = None
            if self._watermark is None or watermark > self._watermark:
                self._watermark = watermark

    def _lag(self) -> float:
        if self._watermark is None or self._frontier is None:
            return math.nan
        return float(self._frontier - self._watermark)

    @property
    def recovering(self) -> bool:
        return self._recovering_until is not None

    # -- readings -------------------------------------------------------------------------

    def on_observation(self, o: Observation) -> ReadingSignals:
        ch = self._channels.setdefault(o.channel, _Channel())
        identity = (o.seq, o.event_ts_ms)
        duplicate = identity in ch.identities
        gap = 0
        if not duplicate:
            ch.identities.add(identity)
            if ch.max_seq is not None and o.seq > ch.max_seq + 1:
                gap = o.seq - ch.max_seq - 1
            ch.max_seq = o.seq if ch.max_seq is None else max(ch.max_seq, o.seq)
            i = bisect.bisect_left(ch.seqs, o.seq)
            if i == len(ch.seqs) or ch.seqs[i] != o.seq:
                ch.seqs.insert(i, o.seq)
                ch.tss.insert(i, o.event_ts_ms)
            if self._cadence is not None:
                if ch.recent_ts is None:
                    ch.recent_ts = deque(maxlen=self._cadence[0])
                ch.recent_ts.append(o.event_ts_ms)
        else:
            bisect.insort(ch.redelivered_ts, o.event_ts_ms)
        if o.behind_watermark and not duplicate:
            bisect.insort(ch.late_ts, o.event_ts_ms)
        self._frontier = (
            o.event_ts_ms if self._frontier is None else max(self._frontier, o.event_ts_ms)
        )
        self._note_progress(o.attempt, o.watermark_ms)
        return ReadingSignals(
            arrival_index=o.arrival_index,
            channel=o.channel,
            seq=o.seq,
            event_ts_ms=o.event_ts_ms,
            duplicate_suspect=duplicate,
            sequence_gap_before=gap,
            behind_watermark=o.behind_watermark,
            watermark_lag_ms=self._lag(),
            recovery_in_progress=self.recovering,
        )

    # -- windows --------------------------------------------------------------------------

    def expected_in_span(self, channel: str, start: int, end: int) -> int:
        ch = self._channels.get(channel)
        if ch is None or not ch.seqs:
            return 0
        lo = bisect.bisect_left(ch.tss, start)
        hi = bisect.bisect_left(ch.tss, end)
        seen = hi - lo
        missing = 0
        # Skipped sequence numbers between neighbours that bracket the span, placed by
        # interpolating their event times between the neighbours' own.
        for k in range(max(lo - 1, 0), min(hi, len(ch.seqs) - 1)):
            s1, s2 = ch.seqs[k], ch.seqs[k + 1]
            if s2 - s1 <= 1:
                continue
            t1, t2 = ch.tss[k], ch.tss[k + 1]
            step = (t2 - t1) / (s2 - s1)
            for s in range(s1 + 1, s2):
                if start <= t1 + (s - s1) * step < end:
                    missing += 1
        return seen + missing

    def cadence_ms(self, channel: str) -> float | None:
        """The channel's reading interval from its last K distinct readings, or None while it
        has fewer than K or their spacing varies more than the bound allows."""
        ch = self._channels.get(channel)
        if self._cadence is None or ch is None or ch.recent_ts is None:
            return None
        k, max_cv = self._cadence
        if len(ch.recent_ts) < k:
            return None
        ts = sorted(ch.recent_ts)
        spacing = [b - a for a, b in zip(ts, ts[1:], strict=False)]
        mean = statistics.fmean(spacing)
        if mean <= 0 or statistics.pstdev(spacing) / mean > max_cv:
            return None
        return float(statistics.median(spacing))

    def on_window(self, w: FiredWindow) -> WindowSignals:
        self._note_progress(w.attempt, w.watermark_ms)
        observed = len(set(w.ts))
        expected = max(self.expected_in_span(w.channel, w.start_ms, w.end_ms), observed)
        ch = self._channels.get(w.channel, _Channel())
        late = bisect.bisect_left(ch.late_ts, w.end_ms) - bisect.bisect_left(ch.late_ts, w.start_ms)
        redelivered = bisect.bisect_left(ch.redelivered_ts, w.end_ms) - bisect.bisect_left(
            ch.redelivered_ts, w.start_ms
        )
        completeness = (observed / expected) if expected else math.nan
        by_cadence = None
        if self._cadence is not None:
            by_cadence = completeness
            cadence = self.cadence_ms(w.channel)
            if cadence:
                slots = max(expected, round((w.end_ms - w.start_ms) / cadence))
                by_cadence = (observed / slots) if slots else math.nan
        return WindowSignals(
            arrival_index=w.arrival_index,
            channel=w.channel,
            start_ms=w.start_ms,
            end_ms=w.end_ms,
            kind=w.kind,
            expected=expected,
            observed=observed,
            completeness=completeness,
            duplicate_suspects=(len(w.ts) - observed) + redelivered,
            late_in_span=late,
            watermark_lag_ms=self._lag(),
            recovery_in_progress=self.recovering,
            completeness_cadence=by_cadence,
        )


def compute_signals(
    observations: Iterable[Observation], windows: Iterable[FiredWindow]
) -> tuple[list[ReadingSignals], list[WindowSignals]]:
    """Run the tracker over both streams merged in arrival order."""
    merged = sorted(
        [(o.arrival_index, 0, o) for o in observations]
        + [(w.arrival_index, 1, w) for w in windows],
        key=lambda item: (item[0], item[1]),
    )
    tracker = PipelineStateTracker()
    readings: list[ReadingSignals] = []
    fired: list[WindowSignals] = []
    for _, kind, record in merged:
        if kind == 0:
            readings.append(tracker.on_observation(record))
        else:
            fired.append(tracker.on_window(record))
    return readings, fired
