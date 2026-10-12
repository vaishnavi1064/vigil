"""The Flink scoring job: exactly-once windowed detection over the readings stream.

This is where the interior correctness claim actually lives (ADR-005). The Python detector
built in Phase 1 has at-least-once consume plus an idempotent sink, which is
effectively-once at the sink and is documented as exactly that. This job is stronger: the
Kafka source records its offsets **in Flink's checkpoint**, the sink writes inside a Kafka
transaction committed on checkpoint completion, and the two are the same two-phase commit.
A failure between them replays from the checkpoint and the uncommitted transaction is
aborted, so a consumer reading committed-only sees each window score exactly once.

What each piece is for, since these are the parts that get asked about:

  * **Event time and watermarks.** Time comes from the reading's own timestamp, never from
    arrival. Watermarks are per source partition with bounded out-of-orderness, and idle
    partitions are timed out so one quiet partition cannot stall the whole job. This is the
    same problem the reconciliation harness hit in Phase 2 and solved the same way, which is
    the point of building that first.
  * **RocksDB state backend.** Per-channel detector state is keyed state, and there is one
    entry per channel indefinitely. Heap state would make the job's memory a function of
    fleet size; RocksDB spills to disk and keeps it a function of the working set.
  * **Incremental checkpoints.** Most of the state is unchanged between checkpoints, so
    shipping only the delta is what makes a short checkpoint interval affordable.
  * **Transactional id prefix.** Kafka fences zombie producers by epoch. A stable prefix is
    what lets a restarted job reclaim and abort the transactions its previous incarnation
    left open, instead of leaving them to block consumers until they time out.

Submit with:
    docker compose --profile flink exec flink-jobmanager \\
        flink run -py /opt/vigil/scoring_job.py

`--delivery-mode at_least_once` weakens all three links at once -- at-least-once
checkpoints, a non-transactional sink, an uncommitted read -- and exists only for the
pipeline-fault experiments, which need a crash that can duplicate output. Exactly-once is
the default and the only mode any correctness claim in this repository is about.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os

from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import OutputTag, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.checkpoint_config import CheckpointingMode, ExternalizedCheckpointCleanup
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("vigil.flink")


class ReadingTimestampAssigner(TimestampAssigner):
    """Event time is the reading's own timestamp.

    Falling back to arrival time on a malformed record would silently place it wherever the
    consumer happened to be, which is how a corrupt record turns into a corrupt window. A
    record with no usable timestamp is dropped downstream instead.
    """

    def extract_timestamp(self, value, record_timestamp: int) -> int:
        try:
            return int(json.loads(value)["ts"])
        except (ValueError, KeyError, TypeError):
            return record_timestamp


class WindowedZScore(KeyedProcessFunction):
    """Per-channel sliding-window z-score, with the reference distribution in keyed state.

    Mirrors `vigil.detectors.zscore` deliberately: same Welford update, same exponential
    decay, same score as the larger of a mean displacement and a dispersion departure. The
    point of the migration is to show the semantics survived it, and that can only be shown
    if the two are the same computation. `docs/CORRECTNESS.md` records the comparison.

    State is a single value per channel rather than a buffer of readings: the estimator is
    incremental, so the job's state stays O(channels) instead of O(channels x window).

    **Late readings** (ADR-059, ADR-061). `late_policy` decides what happens to a reading
    whose windows have already been scored:

      * `drop` (the default) follows Flink's window-operator semantics: a reading joins only
        the windows the watermark has not closed, is dropped when it has none left, and can
        never make a closed window fire.
      * `side_output` is `drop`, with fully late readings marked for a side output.
      * `buffer` is late firing: a closed window still inside `allowed_lateness_ms` is
        scored again with the late reading included and emitted as a flagged *revision*,
        against the reference as it stood when the window first fired.
      * `rescore` is the job's original behaviour, kept for the experiments: every reading
        joins the buffer, and a late one that arrives while no timer is pending registers a
        timer the watermark has passed, so a closed window is scored a second time,
        unflagged, on whatever is still buffered.

    **Observations.** With an `observed` output tag, every reading also produces a record of
    what the operator knew when it arrived: processing time, watermark, what the windows did
    with it, and which restart attempt this is. With a `windows` tag, every window the
    operator fires -- including a re-fire under `rescore` and a revision under `buffer` --
    is emitted with its members and its score, which is exactly what the in-job detector saw
    (ADR-063). Both are the pipeline-fault experiments' view of the detector's input
    (`vigil.pifa.observe`, `vigil.pifa.inputs`); without the tags nothing extra is emitted.
    """

    def __init__(
        self,
        window_ms: int,
        slide_ms: int,
        decay: float,
        warmup: int,
        min_points: int,
        late_policy: str = "drop",
        observed=None,
        allowed_lateness_ms: int = 0,
        windows=None,
    ):
        self.window_ms = window_ms
        self.slide_ms = slide_ms
        self.decay = decay
        self.warmup = warmup
        self.min_points = min_points
        self.late_policy = late_policy
        self.observed = observed
        self.windows = windows
        self.allowed_lateness_ms = allowed_lateness_ms if late_policy == "buffer" else 0

    def open(self, runtime_context: RuntimeContext):
        # One entry per channel, held for the life of the job. This is exactly the state
        # that makes RocksDB the right backend rather than the heap.
        self.reference = runtime_context.get_state(
            ValueStateDescriptor("zscore_reference", Types.PICKLED_BYTE_ARRAY())
        )
        self.buffer = runtime_context.get_state(
            ValueStateDescriptor("window_buffer", Types.PICKLED_BYTE_ARRAY())
        )
        self.next_timer = runtime_context.get_state(
            ValueStateDescriptor("next_window_timer", Types.LONG())
        )
        # The end of the latest window this channel has scored. Read only to classify a late
        # reading and to keep the window-operator policies from firing a closed window.
        self.last_fired = runtime_context.get_state(
            ValueStateDescriptor("last_fired_window_end", Types.LONG())
        )
        # Late firing only: for each closed window still inside the allowed lateness, the
        # reference as it was before the window was folded in, and how often it was revised.
        self.snapshots = runtime_context.get_state(
            ValueStateDescriptor("window_snapshots", Types.PICKLED_BYTE_ARRAY())
        )
        self.attempt = runtime_context.get_attempt_number()
        self.subtask = runtime_context.get_index_of_this_subtask()

    def _reach(self, event_ts: int, closed_through) -> str:
        """Whether the windows containing `event_ts` are all open, some, or none.

        A reading belongs to the windows ending in (event_ts, event_ts + window], on the
        slide grid. Those ending at or before `closed_through` are already scored.
        """
        if closed_through is None:
            return "in"
        first_end = ((event_ts // self.slide_ms) + 1) * self.slide_ms
        last_end = ((event_ts + self.window_ms) // self.slide_ms) * self.slide_ms
        if last_end <= closed_through:
            return "dropped"
        if first_end <= closed_through:
            return "partial"
        return "in"

    def _score(self, values, state):
        """The window's score against a reference, or None while the reference is cold."""
        n = len(values)
        window_mean = sum(values) / n
        score = None
        if state["count"] >= self.warmup and state["weight"] > 1.0:
            variance = max(state["m2"] / (state["weight"] - 1.0), 0.0)
            sigma = math.sqrt(variance)
            if sigma > 1e-9:
                mean_z = abs(window_mean - state["mean"]) / sigma * math.sqrt(n)
                window_var = sum((v - window_mean) ** 2 for v in values) / max(n - 1, 1)
                dispersion_z = abs(math.sqrt(max(window_var, 0.0)) / sigma - 1.0) * math.sqrt(n / 2)
                score = max(mean_z, dispersion_z)
        return score, window_mean

    def _window_record(self, ctx, channel, start, end, members, score, kind, revision=0):
        """One fired window as the operator saw it: members, score, and why it fired."""
        return (
            self.windows,
            json.dumps(
                {
                    "channel": channel,
                    "start": start,
                    "end": end,
                    "kind": kind,
                    "revision": revision,
                    "ts": [ts for ts, _ in members],
                    "v": [v for _, v in members],
                    "score": score,
                    "op_ms": ctx.timer_service().current_processing_time(),
                    "wm": ctx.timer_service().current_watermark(),
                    "attempt": self.attempt,
                },
                separators=(",", ":"),
            ),
        )

    def _absorb(self, values, state):
        for v in values:
            state["count"] += 1
            state["weight"] = state["weight"] * self.decay + 1.0
            delta = v - state["mean"]
            state["mean"] += delta / state["weight"]
            state["m2"] = state["m2"] * self.decay + delta * (v - state["mean"])
        return state

    def _join_open_windows(self, ctx, event_ts, reading, boundary, closed_through) -> None:
        buffer = self.buffer.value() or []
        buffer.append((event_ts, reading))
        self.buffer.update(buffer)
        # The earliest window this reading can still join -- never a closed one, so nothing
        # here can make a scored window fire again.
        first_open = max(boundary, (closed_through // self.slide_ms + 1) * self.slide_ms)
        pending = self.next_timer.value()
        if pending is None or first_open != pending:
            ctx.timer_service().register_event_time_timer(first_open)
        if pending is None or first_open > pending:
            self.next_timer.update(first_open)

    def _revise(self, ctx, channel, event_ts, reading, closed_through, watermark, buffered):
        """Late firing: re-score each closed window the late reading belongs to that is still
        inside the allowed lateness. Returns the records to emit."""
        snapshots = self.snapshots.value() or {}
        first_end = ((event_ts // self.slide_ms) + 1) * self.slide_ms
        last_end = ((event_ts + self.window_ms) // self.slide_ms) * self.slide_ms
        revisable = [
            end
            for end in range(first_end, min(last_end, closed_through) + 1, self.slide_ms)
            if end in snapshots and end + self.allowed_lateness_ms > watermark
        ]
        if not revisable:
            return []
        buffer = self.buffer.value() or []
        if not buffered:
            buffer.append((event_ts, reading))
            self.buffer.update(buffer)
        current = self.reference.value() or {"count": 0, "weight": 0.0, "mean": 0.0, "m2": 0.0}
        out = []
        for end in revisable:
            start = end - self.window_ms
            members = [(ts, v) for ts, v in buffer if start <= ts < end]
            values = [v for _, v in members]
            # Folded once per window it belongs to, as it would have been had it been on time.
            current = self._absorb([reading], current)
            if len(values) < self.min_points:
                continue
            score, window_mean = self._score(values, dict(snapshots[end]["ref"]))
            if score is None:
                continue
            snapshots[end]["revisions"] += 1
            if self.windows is not None:
                out.append(
                    self._window_record(
                        ctx,
                        channel,
                        start,
                        end,
                        members,
                        score,
                        "revision",
                        revision=snapshots[end]["revisions"],
                    )
                )
            out.append(
                json.dumps(
                    {
                        "detector": "flink-zscore",
                        "channel": channel,
                        "window_start_ms": start,
                        "window_end_ms": end,
                        "score": score,
                        "points": len(values),
                        "window_mean": window_mean,
                        "reference_mean": snapshots[end]["ref"]["mean"],
                        "revision": snapshots[end]["revisions"],
                    },
                    separators=(",", ":"),
                )
            )
        self.reference.update(current)
        self.snapshots.update(snapshots)
        return out

    def process_element(self, value, ctx: KeyedProcessFunction.Context):
        try:
            record = json.loads(value)
            event_ts = int(record["ts"])
            reading = float(record["value"])
        except (ValueError, KeyError, TypeError):
            return

        boundary = ((event_ts // self.slide_ms) + 1) * self.slide_ms
        watermark = ctx.timer_service().current_watermark()
        last_fired = self.last_fired.value()
        revisions = []

        if self.late_policy == "rescore":
            disposition = self._reach(event_ts, last_fired)
            buffer = self.buffer.value() or []
            buffer.append((event_ts, reading))
            self.buffer.update(buffer)

            # One timer per window boundary. Registering on the event-time timer service
            # rather than a wall clock is what makes the job's output identical on a replay
            # of historic data and on a live stream.
            pending = self.next_timer.value()
            if pending is None or boundary > pending:
                ctx.timer_service().register_event_time_timer(boundary)
                self.next_timer.update(boundary)
                if last_fired is not None and boundary <= last_fired:
                    # A timer the watermark has already passed: it fires on the next one and
                    # scores this boundary's window again.
                    disposition = "refire"
        else:
            closed_through = watermark if last_fired is None else max(watermark, last_fired)
            disposition = self._reach(event_ts, closed_through)
            if disposition != "dropped":
                self._join_open_windows(ctx, event_ts, reading, boundary, closed_through)
            if self.late_policy == "buffer" and disposition != "in":
                revisions = self._revise(
                    ctx,
                    ctx.get_current_key(),
                    event_ts,
                    reading,
                    closed_through,
                    watermark,
                    buffered=disposition != "dropped",
                )
                if any(not isinstance(r, tuple) for r in revisions):
                    disposition = "revised"
            if disposition == "dropped" and self.late_policy == "side_output":
                disposition = "side"

        yield from revisions
        if self.observed is None:
            return
        yield (
            self.observed,
            json.dumps(
                {
                    "channel": ctx.get_current_key(),
                    "seq": int(record.get("seq", -1)),
                    "ts": event_ts,
                    "value": reading,
                    "op_ms": ctx.timer_service().current_processing_time(),
                    "wm": watermark,
                    "disp": disposition,
                    "behind_wm": event_ts <= watermark,
                    "attempt": self.attempt,
                    "sub": self.subtask,
                },
                separators=(",", ":"),
            ),
        )

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        channel = ctx.get_current_key()
        last_fired = self.last_fired.value()
        refired = last_fired is not None and timestamp <= last_fired
        if last_fired is None or timestamp > last_fired:
            self.last_fired.update(timestamp)
        buffer = self.buffer.value() or []
        window_start = timestamp - self.window_ms
        window = [(ts, v) for ts, v in buffer if window_start <= ts < timestamp]

        # Drop what no future window can reach. Without this the buffer grows without bound
        # and the job's memory becomes a function of uptime. Late firing keeps the allowed
        # lateness on top, because a revision re-reads a window that has already closed.
        horizon = self.window_ms + self.allowed_lateness_ms
        retained = [(ts, v) for ts, v in buffer if ts >= timestamp - horizon]
        self.buffer.update(retained)
        self.next_timer.clear()

        state = self.reference.value() or {"count": 0, "weight": 0.0, "mean": 0.0, "m2": 0.0}
        if self.late_policy == "buffer":
            watermark = ctx.timer_service().current_watermark()
            snapshots = {
                end: snap
                for end, snap in (self.snapshots.value() or {}).items()
                if end + self.allowed_lateness_ms > watermark
            }
            snapshots[timestamp] = {"ref": dict(state), "revisions": 0}
            self.snapshots.update(snapshots)

        values = [v for _, v in window]
        n = len(values)
        score = window_mean = None
        if n >= self.min_points:
            score, window_mean = self._score(values, state)
            # Score before folding the window into the reference, or the window contributes
            # to the distribution judging it and partly hides itself.
            state = self._absorb(values, state)
            self.reference.update(state)

        if self.windows is not None:
            # Thin windows too: a window that existed and was too thin to score is evidence
            # about completeness, and leaving it out would make it look as if it never fired.
            yield self._window_record(
                ctx,
                channel,
                window_start,
                timestamp,
                window,
                score,
                "refire" if refired else "fire",
            )
        if score is None:
            return

        yield json.dumps(
            {
                "detector": "flink-zscore",
                "channel": channel,
                "window_start_ms": window_start,
                "window_end_ms": timestamp,
                "score": score,
                "points": n,
                "window_mean": window_mean,
                "reference_mean": state["mean"],
            },
            separators=(",", ":"),
        )


def exactly_once(args) -> bool:
    """Whether this run makes the exactly-once claim.

    At-least-once exists only so the pipeline-fault experiments can measure what duplicates
    do to a detector (`vigil.delivery`); it is never the default. Each place the two modes
    differ is an explicit branch on this, so the exactly-once path reads exactly as it did
    before the toggle existed.
    """
    return args.delivery_mode == "exactly_once"


def build_env(args) -> StreamExecutionEnvironment:
    config = Configuration()
    config.set_string("state.backend.type", "rocksdb")
    config.set_string("state.backend.incremental", "true")
    config.set_string("execution.checkpointing.dir", args.checkpoint_dir)
    config.set_string("execution.checkpointing.savepoint-dir", args.savepoint_dir)
    # Unset by default, so a normal submission runs on Flink's own defaults. The
    # pipeline-fault experiments replay data faster than real time and scale these down with
    # the replay speed, so that measured in event time the job is configured like the live
    # one (see vigil.pifa.pipeline_run).
    if args.bundle_time_ms is not None:
        config.set_string("python.fn-execution.bundle.time", str(args.bundle_time_ms))
    if args.bundle_size is not None:
        config.set_string("python.fn-execution.bundle.size", str(args.bundle_size))

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(args.parallelism)
    if args.watermark_interval_ms is not None:
        env.get_config().set_auto_watermark_interval(args.watermark_interval_ms)

    if exactly_once(args):
        env.enable_checkpointing(args.checkpoint_interval_ms, CheckpointingMode.EXACTLY_ONCE)
    else:
        # Barriers are not aligned in this mode: an operator snapshots as soon as the first
        # barrier arrives, so records that overtook it on another input are already in the
        # snapshot and are replayed again on restore. That is the duplication being studied.
        env.enable_checkpointing(args.checkpoint_interval_ms, CheckpointingMode.AT_LEAST_ONCE)
    checkpointing = env.get_checkpoint_config()
    # A checkpoint that overruns its budget is a symptom worth surfacing, not something to
    # let pile up: without a timeout a slow checkpoint blocks the next one indefinitely.
    checkpointing.set_checkpoint_timeout(args.checkpoint_timeout_ms)
    checkpointing.set_min_pause_between_checkpoints(args.checkpoint_interval_ms // 2)
    checkpointing.set_max_concurrent_checkpoints(1)
    checkpointing.set_tolerable_checkpoint_failure_number(3)
    if exactly_once(args):
        # Unaligned checkpoints trade a little state size for not waiting on backpressured
        # barriers, which is what keeps checkpoints completing under exactly the load spikes
        # the chaos and scale harnesses generate. They exist only for exactly-once mode:
        # at-least-once never waits on alignment in the first place.
        checkpointing.enable_unaligned_checkpoints()
    checkpointing.enable_externalized_checkpoints(
        ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
    )
    return env


def main() -> None:
    args = parse_args()
    log.info("delivery mode: %s", args.delivery_mode)
    env = build_env(args)

    source_builder = (
        KafkaSource.builder()
        .set_bootstrap_servers(args.bootstrap)
        .set_topics(args.readings_topic)
        .set_group_id(args.group)
        .set_starting_offsets(
            KafkaOffsetsInitializer.earliest()
            if args.from_beginning
            else KafkaOffsetsInitializer.latest()
        )
        .set_value_only_deserializer(SimpleStringSchema())
    )
    if exactly_once(args):
        # read_committed: the source must not see records from transactions that were never
        # committed, or the exactly-once chain is broken at its first link.
        source_builder = source_builder.set_property("isolation.level", "read_committed")
    else:
        source_builder = source_builder.set_property("isolation.level", "read_uncommitted")
    source = source_builder.build()

    watermarks = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_millis(args.out_of_orderness_ms))
        .with_timestamp_assigner(ReadingTimestampAssigner())
        # A partition with no traffic must not hold the watermark back for every other
        # partition. Same failure the reconciliation harness hit; same fix.
        .with_idleness(Duration.of_millis(args.idle_timeout_ms))
    )

    readings = env.from_source(source, watermarks, "readings")

    observed = OutputTag("observed", Types.STRING()) if args.observed_topic else None
    windows = OutputTag("windows", Types.STRING()) if args.windows_topic else None
    scores = (
        readings.key_by(lambda value: json.loads(value)["channel"], key_type=Types.STRING())
        .process(
            WindowedZScore(
                window_ms=args.window_ms,
                slide_ms=args.slide_ms,
                decay=args.decay,
                warmup=args.warmup_samples,
                min_points=args.min_points,
                late_policy=args.late_policy,
                observed=observed,
                allowed_lateness_ms=args.allowed_lateness_ms,
                windows=windows,
            ),
            output_type=Types.STRING(),
        )
        .name("windowed-zscore")
    )

    scores.sink_to(kafka_sink(args, args.scores_topic, args.transactional_id_prefix)).name(
        "window-scores"
    )
    if observed is not None:
        # Same guarantee as the scores: under exactly-once an observation is visible only if
        # the state change it describes was committed, so the two cannot disagree.
        scores.get_side_output(observed).sink_to(
            kafka_sink(args, args.observed_topic, f"{args.transactional_id_prefix}-observed")
        ).name("observed-readings")
    if windows is not None:
        scores.get_side_output(windows).sink_to(
            kafka_sink(args, args.windows_topic, f"{args.transactional_id_prefix}-windows")
        ).name("fired-windows")
    env.execute("vigil-scoring")


def kafka_sink(args, topic: str, transactional_id_prefix: str) -> KafkaSink:
    sink_builder = (
        KafkaSink.builder()
        .set_bootstrap_servers(args.bootstrap)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
    )
    if exactly_once(args):
        sink_builder = (
            sink_builder.set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE)
            # The prefix must be stable across restarts: Kafka fences zombie producers by
            # epoch, and it is this prefix that lets a restarted job reclaim and abort the
            # transactions its previous incarnation left open rather than leaving consumers
            # blocked on them.
            .set_transactional_id_prefix(transactional_id_prefix)
            .set_property("transaction.timeout.ms", str(args.transaction_timeout_ms))
        )
    else:
        # Flushed on checkpoint, never transactional: a record emitted after the last
        # completed checkpoint is already visible downstream, and a restore emits it again.
        sink_builder = sink_builder.set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
    return sink_builder.build()


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_INTERNAL", "kafka:9092"))
    p.add_argument("--readings-topic", default=os.environ.get("READINGS_TOPIC", "sensor.readings"))
    p.add_argument(
        "--scores-topic", default=os.environ.get("SCORES_TOPIC", "detections.window_scores")
    )
    p.add_argument("--group", default="vigil-flink-scoring")
    p.add_argument(
        "--delivery-mode",
        choices=("exactly_once", "at_least_once"),
        default="exactly_once",
        help="exactly_once is the platform's guarantee; at_least_once exists only for the "
        "pipeline-fault experiments, which need a crash to be able to duplicate output",
    )
    p.add_argument(
        "--late-policy",
        choices=("drop", "side_output", "buffer", "rescore"),
        default="drop",
        help="drop (default) never fires a window the watermark has closed; buffer re-scores "
        "a closed window as a flagged revision within --allowed-lateness-ms; rescore is the "
        "original behaviour, kept for the pipeline-fault experiments (see WindowedZScore)",
    )
    p.add_argument(
        "--allowed-lateness-ms",
        type=int,
        default=30_000,
        help="how long a closed window stays revisable under --late-policy buffer",
    )
    p.add_argument(
        "--observed-topic",
        default=None,
        help="emit one observation per reading to this topic, for the pipeline-fault "
        "experiments; off by default",
    )
    p.add_argument(
        "--windows-topic",
        default=None,
        help="emit every fired window with its members and score to this topic, for the "
        "pipeline-fault experiments; off by default",
    )
    p.add_argument("--from-beginning", action="store_true", default=True)
    p.add_argument("--parallelism", type=int, default=int(os.environ.get("FLINK_PARALLELISM", "2")))
    p.add_argument("--window-ms", type=int, default=30_000)
    p.add_argument("--slide-ms", type=int, default=10_000)
    p.add_argument("--out-of-orderness-ms", type=int, default=5_000)
    p.add_argument("--idle-timeout-ms", type=int, default=30_000)
    p.add_argument("--watermark-interval-ms", type=int, default=None)
    p.add_argument("--bundle-time-ms", type=int, default=None)
    p.add_argument("--bundle-size", type=int, default=None)
    p.add_argument("--min-points", type=int, default=8)
    p.add_argument("--warmup-samples", type=int, default=120)
    p.add_argument("--decay", type=float, default=0.995)
    p.add_argument("--checkpoint-interval-ms", type=int, default=10_000)
    p.add_argument("--checkpoint-timeout-ms", type=int, default=120_000)
    p.add_argument("--checkpoint-dir", default="file:///flink-checkpoints")
    p.add_argument("--savepoint-dir", default="file:///flink-savepoints")
    p.add_argument("--transactional-id-prefix", default="vigil-scoring")
    # Must exceed the checkpoint interval by a comfortable margin, or a transaction can time
    # out before the checkpoint that would have committed it completes -- which shows up as
    # silent data loss rather than as an error.
    p.add_argument("--transaction-timeout-ms", type=int, default=900_000)
    return p.parse_args()


if __name__ == "__main__":
    main()
