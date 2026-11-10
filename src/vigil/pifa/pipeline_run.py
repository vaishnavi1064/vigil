"""Stage 1: send a (possibly faulted) schedule through the real Kafka + Flink pipeline.

One run is one schedule, one delivery mode, one late-data policy and zero or more
TaskManager kills placed at points in the data's timeline. The run gets its own topics and
its own job, replays the schedule at a fixed speed, and captures two things from the job's
output: the per-reading observations (what the detector saw, `vigil.pifa.observe`) and the
window scores (so duplicated and re-fired windows are counted where a downstream reader
would see them).

Nothing is decided here about what a fault "should" do. A late reading's fate, whether a
kill produced duplicates, how long the outage lasted in event time -- all of it is read off
the pipeline's own output afterwards. That is the point of putting the pipeline in the loop:
the experiment measures the pipeline that exists, not a model of it.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections import Counter
from dataclasses import asdict, dataclass, field
from pathlib import Path

from confluent_kafka import KafkaError, KafkaException

from vigil.chaos.faults import FlinkTaskManagerKill, wait_until
from vigil.delivery import DeliveryMode, consumer_isolation
from vigil.ingest.publisher import LIVE_LINGER_MS, PublishCounters, ReadingPublisher
from vigil.pifa import flink_cluster
from vigil.pifa.delivery_check import ScoreDuplicateTally
from vigil.pifa.injectors import Emission, balanced_partitions, kafka_partition
from vigil.pifa.inputs import write_windows
from vigil.pifa.kafka_topics import delete_topics, partition_counts, recreate_topics
from vigil.pifa.observe import Observation, capture, write_observations
from vigil.pifa.replay import ReplayStats, ScheduleReplayer

log = logging.getLogger("vigil.pifa.pipeline_run")


class PipelineRunIncomplete(RuntimeError):
    """The pipeline did not process the whole schedule, so the run measures a broken
    cluster rather than the condition. Never exported as a result."""


# Losses of the broker connection that a client recovers from on its own. The pilot lost one
# mid-run with the broker healthy throughout (G-26); a probe that meets one waits and asks
# again rather than discarding a run the pipeline completed.
_TRANSIENT = frozenset({KafkaError._ALL_BROKERS_DOWN, KafkaError._TRANSPORT, KafkaError._TIMED_OUT})
_PROBE_TRIES = 3
_PROBE_SPACING_S = 20.0


def _is_transient(exc: KafkaException) -> bool:
    err = exc.args[0] if exc.args else None
    return isinstance(err, KafkaError) and err.code() in _TRANSIENT


def _with_retry(probe, what: str):
    """Run one post-run broker probe, retrying a transient loss of the broker a bounded
    number of times. Every probe here is a read that can be repeated from scratch, so a
    retry cannot double-count. Exhausting the budget fails the run."""
    for attempt in range(1, _PROBE_TRIES + 1):
        try:
            return probe()
        except KafkaException as exc:
            if not _is_transient(exc):
                raise
            if attempt == _PROBE_TRIES:
                raise PipelineRunIncomplete(
                    f"{what}: broker unreachable on {_PROBE_TRIES} tries "
                    f"{_PROBE_SPACING_S:.0f} s apart: {exc}"
                ) from exc
            log.warning("%s: %s; try %d of %d", what, exc, attempt + 1, _PROBE_TRIES)
            time.sleep(_PROBE_SPACING_S)


_FLOORS = {
    "idle_timeout_ms": 500,
    "checkpoint_interval_ms": 500,
    "watermark_interval_ms": 5,
    "bundle_time_ms": 5,
    "producer_linger_ms": 1,
}


@dataclass
class PipelineRunConfig:
    run_id: str
    delivery_mode: DeliveryMode = DeliveryMode.EXACTLY_ONCE
    late_policy: str = "drop"
    # How long a closed window stays revisable under the `buffer` late policy.
    allowed_lateness_ms: int = 30_000
    speedup: float = 20.0
    checkpoint_interval_ms: int = 10_000
    out_of_orderness_ms: int = 5_000
    idle_timeout_ms: int = 30_000
    parallelism: int = 2
    # Offsets into the schedule's virtual timeline at which the TaskManager is killed.
    kills_at_virtual_ms: list[int] = field(default_factory=list)
    # Long enough for Flink's heartbeat timeout to notice, or the job never redeploys and the
    # kill tests a container restart rather than checkpoint recovery (docs/CHAOS.md 2.1).
    kill_hold_s: float = 60.0
    recovery_budget_s: float = 180.0
    drain_idle_s: float = 15.0
    keep_topics: bool = False
    # Spread channels over every partition explicitly (see injectors.balanced_partitions).
    balanced_partitions: bool = True
    # Scale the job's processing-time constants down by the replay speed (ADR-058).
    time_scaled: bool = True
    # Start every run on a new TaskManager process (flink_cluster.fresh_taskmanager).
    fresh_taskmanager: bool = True

    def _live_processing_time(self) -> dict[str, int]:
        return {
            "idle_timeout_ms": self.idle_timeout_ms,
            "checkpoint_interval_ms": self.checkpoint_interval_ms,
            # Flink's auto-watermark interval and PyFlink's bundle time, at their defaults.
            "watermark_interval_ms": 200,
            "bundle_time_ms": 1_000,
            # The replay producer's batching wait, the one processing-time constant outside
            # the job (amended 2026-11-09; B-12 diagnosis).
            "producer_linger_ms": LIVE_LINGER_MS,
        }

    def processing_time_settings(self) -> dict[str, int]:
        """The job's processing-time constants for this run.

        At replay speed S every processing-time interval is S times longer in event time
        than it would be live, so each is divided by S to keep its event-time meaning. None
        can go arbitrarily low, so each has a floor: a checkpoint is a transaction commit,
        and an idleness timeout shorter than a few bundles would declare a healthy partition
        idle between them. Floors that bind are reported by `floored`, because past them the
        scaling stops being faithful.
        """
        speed = self.speedup if self.time_scaled else 1.0
        return {k: max(int(v / speed), _FLOORS[k]) for k, v in self._live_processing_time().items()}

    def floored(self) -> list[str]:
        if not self.time_scaled:
            return []
        effective = self.processing_time_settings()
        return [
            k
            for k, v in self._live_processing_time().items()
            if effective[k] > v / self.speedup + 1
        ]

    def job_args(
        self, readings: str, scores: str, observed: str, windows: str | None = None
    ) -> list[str]:
        timing = self.processing_time_settings()
        scaled = []
        if self.time_scaled:
            scaled = [
                "--watermark-interval-ms",
                str(timing["watermark_interval_ms"]),
                "--bundle-time-ms",
                str(timing["bundle_time_ms"]),
            ]
        return scaled + [
            "--delivery-mode",
            DeliveryMode(self.delivery_mode).value,
            "--late-policy",
            self.late_policy,
            "--allowed-lateness-ms",
            str(self.allowed_lateness_ms),
            "--readings-topic",
            readings,
            "--scores-topic",
            scores,
            "--observed-topic",
            observed,
            *(["--windows-topic", windows] if windows else []),
            "--group",
            f"pifa-{self.run_id}",
            "--transactional-id-prefix",
            f"pifa-{self.run_id}",
            "--checkpoint-interval-ms",
            str(timing["checkpoint_interval_ms"]),
            "--out-of-orderness-ms",
            str(self.out_of_orderness_ms),
            "--idle-timeout-ms",
            str(timing["idle_timeout_ms"]),
            "--parallelism",
            str(self.parallelism),
        ]


@dataclass
class KillRecord:
    at_virtual_ms: int
    injected_wall_ms: int
    healed_wall_ms: int | None = None
    recovered_wall_ms: int | None = None
    unhealthy_samples: int = 0
    samples: int = 0
    notes: list[str] = field(default_factory=list)


@dataclass
class PipelineRunResult:
    run_id: str
    delivery_mode: str
    late_policy: str
    job_id: str
    topics: dict[str, str]
    started_wall_ms: int
    replay: ReplayStats
    produced: int
    delivered: int
    kills: list[KillRecord]
    observations: int
    fired_windows: int
    malformed_observations: int
    observed_partitions: dict[int, int]
    readings_partitions: dict[int, int]
    score_records: int
    score_windows: int
    duplicate_score_windows: int
    duplicate_score_windows_with_different_scores: int
    score_revisions: int
    checkpoints_completed: int
    restores: int
    notes: list[str] = field(default_factory=list)


class _Crasher:
    """Kills the TaskManager when the replay reaches each configured virtual offset.

    Kills run on their own thread so the producer keeps sending through the outage -- the
    source keeps producing while the processor is down, which is what makes the backlog and
    the replay after recovery real.
    """

    def __init__(self, offsets: list[int], hold_s: float, budget_s: float) -> None:
        self.pending = sorted(offsets)
        self.hold_s = hold_s
        self.budget_s = budget_s
        self.records: list[KillRecord] = []
        self._thread: threading.Thread | None = None

    def on_progress(self, offset_ms: int) -> None:
        if not self.pending or offset_ms < self.pending[0]:
            return
        if self._thread is not None and self._thread.is_alive():
            return  # the previous kill is still recovering; the next waits for it
        at = self.pending.pop(0)
        self._thread = threading.Thread(target=self._kill, args=(at,), daemon=True)
        self._thread.start()

    def _kill(self, at: int) -> None:
        fault = FlinkTaskManagerKill()
        record = KillRecord(at_virtual_ms=at, injected_wall_ms=int(time.time() * 1000))
        self.records.append(record)
        try:
            fault.inject()
            deadline = time.perf_counter() + self.hold_s
            while time.perf_counter() < deadline:
                record.samples += 1
                if not fault.healthy():
                    record.unhealthy_samples += 1
                time.sleep(1.0)
            fault.heal()
            record.healed_wall_ms = int(time.time() * 1000)
            wait_until(fault.healthy, timeout_s=self.budget_s, poll_s=1.0)
            record.recovered_wall_ms = int(time.time() * 1000)
        except Exception as exc:  # noqa: BLE001 - recorded; the run reports it as untested
            record.notes.append(f"kill at {at} ms failed: {exc}")
            try:
                fault.heal()
            except Exception as heal_exc:  # noqa: BLE001
                record.notes.append(f"heal failed: {heal_exc}")

    def join(self) -> None:
        if self._thread is not None:
            self._thread.join()


def _wait_for_drain(bootstrap: str, topic: str, idle_s: float, timeout_s: float = 900.0) -> None:
    """Wait until the observed topic stops growing: the job has worked through its backlog."""
    last = -1
    stable_since = time.monotonic()
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        counts = _with_retry(
            lambda: partition_counts(bootstrap, topic, f"pifa-drain-{int(time.time())}"),
            f"drain probe on {topic}",
        )
        total = sum(counts.values())
        if total != last:
            last = total
            stable_since = time.monotonic()
        elif time.monotonic() - stable_since >= idle_s:
            return
        time.sleep(2.0)


def _wait_for_checkpoint(jid: str, after: int, timeout_s: float = 120.0) -> int:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        state = flink_cluster.checkpoints(jid)
        if state.completed > after:
            return state.completed
        time.sleep(1.0)
    return after


def run_through_pipeline(
    schedule: list[Emission],
    config: PipelineRunConfig,
    *,
    bootstrap: str,
    partitions: int,
    out_dir: Path,
) -> tuple[PipelineRunResult, list[Observation]]:
    if not flink_cluster.reachable():
        raise flink_cluster.FlinkClusterError("Flink JobManager not reachable")
    if flink_cluster.running_jobs():
        raise flink_cluster.FlinkClusterError("a job is already running on the cluster")
    if config.fresh_taskmanager:
        took = flink_cluster.fresh_taskmanager(slots=config.parallelism)
        log.info("run %s: fresh TaskManager in %.1f s", config.run_id, took)

    kinds = ("readings", "scores", "observed", "windows")
    topics = {kind: f"pifa.{config.run_id}.{kind}" for kind in kinds}
    # One partition each for what the reader captures. The job's sinks write unkeyed
    # records, which Kafka's default partitioner spreads across partitions, and a reader
    # merging partitions then sees a channel's windows out of the order they fired --
    # measured: two inversions per channel on a clean run, enough to break score parity.
    # In a single partition each sink subtask's records keep their order, and every
    # channel's records come from one subtask.
    leftovers = recreate_topics(
        bootstrap,
        {
            topics["readings"]: partitions,
            topics["scores"]: partitions,
            topics["observed"]: 1,
            topics["windows"]: 1,
        },
    )
    notes = [f"deleted topics left by an earlier attempt: {leftovers}"] if leftovers else []
    try:
        result, observations = _run_on_topics(
            schedule,
            config,
            topics,
            notes,
            bootstrap=bootstrap,
            partitions=partitions,
            out_dir=out_dir,
        )
    except Exception as exc:
        # A failed run's topics are kept, because they are the evidence of what went wrong;
        # the next attempt deletes them before it starts.
        note = _kept_topics_note(bootstrap, topics)
        log.error("run %s failed; %s", config.run_id, note)
        exc.add_note(note)
        raise
    if not config.keep_topics:
        delete_topics(bootstrap, list(topics.values()))
    return result, observations


def _kept_topics_note(bootstrap: str, topics: dict[str, str]) -> str:
    counts = []
    for name in topics.values():
        try:
            counts.append(f"{name}={sum(partition_counts(bootstrap, name, 'pifa-count').values())}")
        except Exception as exc:  # noqa: BLE001 - the note must not replace the failure it annotates
            counts.append(f"{name}=? ({exc})")
            break
    return f"topics kept, records in each: {', '.join(counts)}"


def _run_on_topics(
    schedule: list[Emission],
    config: PipelineRunConfig,
    topics: dict[str, str],
    notes: list[str],
    *,
    bootstrap: str,
    partitions: int,
    out_dir: Path,
) -> tuple[PipelineRunResult, list[Observation]]:
    started = int(time.time() * 1000)
    jid = flink_cluster.submit_job(
        config.job_args(topics["readings"], topics["scores"], topics["observed"], topics["windows"])
    )
    log.info("run %s: job %s", config.run_id, jid)
    flink_cluster.wait_running(jid)

    counters = PublishCounters()
    publisher = ReadingPublisher(
        bootstrap,
        topics["readings"],
        linger_ms=config.processing_time_settings()["producer_linger_ms"],
        counters=counters,
    )
    placement = (
        balanced_partitions((e.channel for e in schedule), partitions)
        if config.balanced_partitions
        else None
    )
    crasher = _Crasher(config.kills_at_virtual_ms, config.kill_hold_s, config.recovery_budget_s)
    replayer = ScheduleReplayer(
        lambda e: publisher.publish(
            e.reading(), partition=None if placement is None else placement[e.channel]
        ),
        speedup=config.speedup,
        poll=lambda: publisher.poll(0),
        on_progress=crasher.on_progress,
    )
    # The reader runs alongside the replay, so each observation is stamped with when it
    # became readable downstream rather than when this process got round to reading it.
    finished = threading.Event()
    captured: dict = {}

    def read_live() -> None:
        captured["result"] = capture(
            bootstrap,
            topics["observed"],
            config.delivery_mode,
            idle_s=config.drain_idle_s,
            should_stop=finished.is_set,
            windows_topic=topics["windows"],
        )

    reader = threading.Thread(target=read_live, daemon=True)
    reader.start()
    try:
        stats = replayer.run(schedule)
        publisher.flush(60)
        if crasher.pending:
            notes.append(f"kills never reached: {crasher.pending}")
        crasher.join()
        _wait_for_drain(bootstrap, topics["observed"], config.drain_idle_s)
        if DeliveryMode(config.delivery_mode) is DeliveryMode.EXACTLY_ONCE:
            # Observations become visible on the checkpoint that commits them.
            before = flink_cluster.checkpoints(jid).completed
            _wait_for_checkpoint(jid, before)
            _wait_for_checkpoint(jid, before + 1)
        finished.set()
        reader.join()
        received = captured["result"]
        observations, windows, malformed = (
            received.observations,
            received.windows,
            received.malformed,
        )
        tally = _with_retry(
            lambda: _tally_scores(bootstrap, topics["scores"], config.delivery_mode),
            f"score tally on {topics['scores']}",
        )
        state = flink_cluster.checkpoints(jid)
        final_job_state = flink_cluster.job_detail(jid).get("state")
        observed_partitions = _with_retry(
            lambda: partition_counts(bootstrap, topics["observed"], "pifa-count"),
            f"partition counts on {topics['observed']}",
        )
        readings_partitions = _with_retry(
            lambda: partition_counts(bootstrap, topics["readings"], "pifa-count"),
            f"partition counts on {topics['readings']}",
        )
    finally:
        flink_cluster.cancel_job(jid)

    for kill in crasher.records:
        if kill.unhealthy_samples == 0:
            notes.append(f"kill at {kill.at_virtual_ms} ms disrupted nothing observable")
        if kill.recovered_wall_ms is None:
            notes.append(f"kill at {kill.at_virtual_ms} ms: no recovery within budget")
        notes.extend(kill.notes)
    if stats.max_behind_ms > 1_000:
        notes.append(
            f"the producer fell {stats.max_behind_ms:.0f} ms behind schedule; send timing "
            f"differs from the schedule by up to that much"
        )
    # Within one restart attempt a channel's normal fires must reach the reader in the order
    # they fired, or every stateful detector downstream replays a different history.
    last_end: dict[tuple[str, int], int] = {}
    inversions = 0
    for w in sorted(windows, key=lambda w: w.arrival_index):
        if w.kind != "fire":
            continue
        key = (w.channel, w.attempt)
        if key in last_end and w.end_ms <= last_end[key]:
            inversions += 1
        last_end[key] = max(last_end.get(key, w.end_ms), w.end_ms)
    if inversions:
        notes.append(f"{inversions} fired windows reached the reader out of firing order")
    # Partition-scoped stalls rely on predicting where a channel's records land; check the
    # prediction against what the broker actually holds, on every run.
    predicted = Counter(
        placement[e.channel] if placement else kafka_partition(e.channel, partitions)
        for e in schedule
    )
    for name in config.floored():
        notes.append(
            f"{name} hit its floor at speed {config.speedup:g}; it is longer in event time "
            f"than the live setting"
        )
    actual = {int(p): n for p, n in readings_partitions.items() if n}
    if dict(predicted) != actual:
        notes.append(f"partition mapping mismatch: predicted {dict(predicted)}, broker {actual}")

    result = PipelineRunResult(
        run_id=config.run_id,
        delivery_mode=DeliveryMode(config.delivery_mode).value,
        late_policy=config.late_policy,
        job_id=jid,
        topics=topics,
        started_wall_ms=started,
        replay=stats,
        produced=counters.produced,
        delivered=counters.delivered,
        kills=crasher.records,
        observations=len(observations),
        fired_windows=len(windows),
        malformed_observations=malformed,
        observed_partitions=observed_partitions,
        readings_partitions=readings_partitions,
        score_records=tally.records,
        score_windows=tally.distinct_windows,
        duplicate_score_windows=tally.duplicate_windows,
        duplicate_score_windows_with_different_scores=tally.duplicate_windows_with_different_scores,
        score_revisions=tally.revisions,
        checkpoints_completed=state.completed,
        restores=state.restored,
        notes=notes,
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    write_observations(observations, out_dir / "observed.parquet")
    write_windows(windows, out_dir / "windows.parquet")
    (out_dir / "pipeline_run.json").write_text(
        json.dumps(
            asdict(result) | {"config": _config_dict(config), "final_job_state": final_job_state},
            indent=2,
        ),
        encoding="utf-8",
    )
    check_complete(
        config,
        job_id=jid,
        sends=len(schedule),
        observations=len(observations),
        final_job_state=final_job_state,
        restores=state.restored,
        detail=out_dir / "pipeline_run.json",
    )
    return result, observations


def check_complete(
    config: PipelineRunConfig,
    *,
    job_id: str,
    sends: int,
    observations: int,
    final_job_state: str | None,
    restores: int,
    detail: Path,
) -> None:
    """Raise `PipelineRunIncomplete` unless the run processed exactly its own schedule.

    Every send yields at least one observation, whatever its disposition (a dropped reading
    is observed as dropped), so fewer observations than sends means records were lost to the
    cluster, not to the condition. Without a kill, nothing re-delivers, so more observations
    than sends means the reader saw records this run did not send -- a leftover topic (G-25)
    -- and the run must fail even if the topic cleanup that prevents that was ever skipped.
    And with no kill configured the job must still be running at the end: an unplanned
    restart is a confound, not a fault under study.
    """
    if observations < sends:
        raise PipelineRunIncomplete(
            f"run {config.run_id}: {observations} observations for {sends} sends "
            f"(job {job_id} ended {final_job_state}); see {detail}"
        )
    if config.kills_at_virtual_ms:
        return
    if observations > sends:
        raise PipelineRunIncomplete(
            f"run {config.run_id}: {observations} observations for {sends} sends with no kill "
            f"configured; records from outside this run were read; see {detail}"
        )
    if final_job_state != "RUNNING" or restores:
        raise PipelineRunIncomplete(
            f"run {config.run_id}: job {job_id} was {final_job_state} with {restores} "
            f"restores and no kill configured"
        )


def _config_dict(config: PipelineRunConfig) -> dict:
    out = asdict(config)
    out["delivery_mode"] = DeliveryMode(config.delivery_mode).value
    out["effective_processing_time"] = config.processing_time_settings()
    return out


def _tally_scores(bootstrap: str, topic: str, mode: DeliveryMode | str) -> ScoreDuplicateTally:
    from confluent_kafka import Consumer

    tally = ScoreDuplicateTally()
    # Losing every broker reaches a consumer only as a client-level error while consume()
    # returns nothing, which the idle exit below would take for the end of the topic and
    # return a partial tally. It is raised instead, and `_with_retry` re-reads from the start.
    lost: list[KafkaError] = []

    def on_client_error(err: KafkaError) -> None:
        if err.code() == KafkaError._ALL_BROKERS_DOWN:
            lost.append(err)

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"pifa-scores-{int(time.time() * 1000)}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": consumer_isolation(mode),
            "error_cb": on_client_error,
        }
    )
    consumer.subscribe([topic])
    idle = 0
    try:
        while idle < 10:
            messages = consumer.consume(num_messages=5_000, timeout=1.0)
            if lost:
                raise KafkaException(lost[0])
            if not messages:
                idle += 1
                continue
            idle = 0
            for m in messages:
                err = m.error()
                if err is None:
                    tally.add(m.value())
                elif err.code() != KafkaError._PARTITION_EOF:
                    raise KafkaException(err)
    finally:
        consumer.close()
    return tally
