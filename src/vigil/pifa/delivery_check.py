"""Does the delivery mode decide whether a crash duplicates what downstream sees?

The claim being tested is narrow and two-sided. Under exactly-once, a TaskManager killed
between checkpoints must not change what a `read_committed` reader sees: the records
emitted after the last completed checkpoint sat in an open transaction, the restart aborts
it, and the replay emits them once. Under at-least-once, the same kill must be *able* to put
duplicates in front of a reader, because the sink had already flushed those records and the
replay emits them again. Both halves are needed: the first is the existing correctness
claim re-run under the toggle, the second is what makes the at-least-once configuration
useful to the pipeline-fault experiments at all.

**The kill is timed, not hoped for.** Window scores leave the job when the watermark passes
a slide boundary -- every 10 s of event time, all channels together -- so whether output
exists between the last checkpoint and the kill depends on when the kill lands. Killing at
random would make the at-least-once half flaky in a way that looks like a finding. Instead
the kill waits until at least one and a half slides have elapsed since the latest completed
checkpoint's acknowledgement, which guarantees a boundary was crossed and its scores
emitted, and lands well before the next checkpoint can trigger. That timing is recorded in
the result, so a run where it could not be met says so instead of passing.

    python experiments/pifa/delivery_crash_check.py --mode both
"""

from __future__ import annotations

import logging
import subprocess
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from confluent_kafka import Consumer, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

from vigil.chaos.faults import FlinkTaskManagerKill, wait_until
from vigil.delivery import DeliveryMode
from vigil.detectors.window_scores import parse_window_score, window_score_consumer_config
from vigil.pifa import flink_cluster

log = logging.getLogger("vigil.pifa.delivery_check")

REPO = Path(__file__).resolve().parents[3]


@dataclass
class ScoreDuplicateTally:
    """Counts what a reader of the scores topic would have seen twice.

    A duplicate key is a (channel, window_start) delivered more than once. Whether the
    repeated deliveries carry the *same* score is recorded separately, because the two have
    different causes: an identical repeat is the sink re-emitting what a deterministic
    replay recomputed, while a different value means the restored state itself had already
    absorbed records the source then replayed -- duplication reaching the detector's input,
    not only its output.
    """

    records: int = 0
    malformed: int = 0
    _scores: dict[tuple[str, int], list[float]] = field(default_factory=dict, repr=False)

    def add(self, raw: bytes | str) -> None:
        score = parse_window_score(raw)
        if score is None:
            self.malformed += 1
            return
        self.records += 1
        self._scores.setdefault((score.channel, score.window_start_ms), []).append(score.score)

    @property
    def distinct_windows(self) -> int:
        return len(self._scores)

    @property
    def duplicate_records(self) -> int:
        return self.records - self.distinct_windows

    @property
    def duplicate_windows(self) -> int:
        return sum(1 for values in self._scores.values() if len(values) > 1)

    @property
    def duplicate_windows_with_different_scores(self) -> int:
        return sum(
            1
            for values in self._scores.values()
            if len(values) > 1 and max(values) - min(values) > 1e-9
        )


@dataclass
class CrashCheckResult:
    mode: str
    readings_topic: str
    scores_topic: str
    job_id: str
    checkpoint_interval_ms: int
    produced: int
    delivered: int
    # When the kill landed, relative to the latest completed checkpoint. The at-least-once
    # half is only a test if this is at least one slide plus the watermark delay.
    kill_after_checkpoint_ms: int | None
    checkpoint_in_progress_at_kill: bool | None
    unhealthy_samples: int
    hold_samples: int
    recovery_s: float | None
    restored_checkpoint_id: int | None
    restores: int
    score_records: int
    distinct_windows: int
    duplicate_records: int
    duplicate_windows: int
    duplicate_windows_with_different_scores: int
    malformed: int
    notes: list[str] = field(default_factory=list)

    @property
    def disrupted(self) -> bool:
        return self.unhealthy_samples > 0

    @property
    def restored_from_checkpoint(self) -> bool:
        return self.restored_checkpoint_id is not None

    def line(self) -> str:
        recovery = f"{self.recovery_s:.1f}s" if self.recovery_s is not None else "n/a"
        return (
            f"{self.mode:<14} restored cp {self.restored_checkpoint_id} | recovery {recovery} | "
            f"{self.score_records:,} score records over {self.distinct_windows:,} windows | "
            f"duplicate windows {self.duplicate_windows:,} "
            f"({self.duplicate_windows_with_different_scores:,} with a different score)"
        )


def _python() -> str:
    for candidate in (REPO / ".venv" / "Scripts" / "python.exe", REPO / ".venv" / "bin" / "python"):
        if candidate.exists():
            return str(candidate)
    return sys.executable


def _create_topics(bootstrap: str, topics: list[str], partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.create_topics(
        [NewTopic(t, num_partitions=partitions, replication_factor=1) for t in topics]
    )
    for future in futures.values():
        try:
            future.result()
        except Exception as exc:  # noqa: BLE001
            if "ALREADY_EXISTS" not in str(exc).upper():
                raise


def _delete_topics(bootstrap: str, topics: list[str]) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for future in admin.delete_topics(topics, operation_timeout=30).values():
        try:
            future.result()
        except Exception as exc:  # noqa: BLE001 - leftover topics expire with retention
            log.warning("could not delete topic: %s", exc)


def _start_loadgen(topic: str, rate: float, duration_s: float, channels: int, seed: int):
    return subprocess.Popen(
        [
            _python(),
            str(REPO / "loadgen.py"),
            "--topic",
            topic,
            "--rate",
            str(rate),
            "--duration",
            str(duration_s),
            "--channels",
            str(channels),
            "--seed",
            str(seed),
            "--report-interval",
            "30",
        ],
        cwd=REPO,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def _parse_loadgen(output: str) -> tuple[int, int]:
    produced = delivered = 0
    for line in output.splitlines():
        if line.startswith("produced ") and (" events in " in line or " readings in " in line):
            produced = int(line.split()[1].replace(",", ""))
        elif line.startswith("delivered "):
            delivered = int(line.split()[1].replace(",", ""))
    return produced, delivered


def _wait_for_kill_moment(
    jid: str, *, min_after_ms: int, max_after_ms: int, timeout_s: float
) -> tuple[int | None, bool | None]:
    """Block until the kill would land inside [min_after_ms, max_after_ms] of the latest
    completed checkpoint, with no checkpoint in flight. Returns the offset and whether a
    checkpoint was in progress when it gave up waiting."""
    deadline = time.monotonic() + timeout_s
    state = None
    while time.monotonic() < deadline:
        state = flink_cluster.checkpoints(jid)
        ack = state.latest_completed_ack_ms
        if ack is not None and state.in_progress == 0:
            offset = int(time.time() * 1000) - ack
            if min_after_ms <= offset <= max_after_ms:
                return offset, False
        time.sleep(0.25)
    if state is None or state.latest_completed_ack_ms is None:
        return None, None
    return int(time.time() * 1000) - state.latest_completed_ack_ms, state.in_progress > 0


def _collect_scores(
    bootstrap: str, topic: str, mode: DeliveryMode, idle_s: float
) -> ScoreDuplicateTally:
    tally = ScoreDuplicateTally()
    config = window_score_consumer_config(
        bootstrap, f"pifa-crash-read-{int(time.time() * 1000)}", True, mode
    )
    consumer = Consumer(config)
    consumer.subscribe([topic])
    idle = 0.0
    try:
        while idle < idle_s:
            message = consumer.poll(1.0)
            if message is None:
                idle += 1.0
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    log.warning("consume error: %s", message.error())
                continue
            idle = 0.0
            tally.add(message.value())
    finally:
        consumer.close()
    return tally


def run_crash_check(
    mode: DeliveryMode | str,
    *,
    bootstrap: str,
    partitions: int,
    rate: float = 400.0,
    channels: int = 8,
    duration_s: float = 240.0,
    settle_s: float = 50.0,
    hold_s: float = 60.0,
    budget_s: float = 180.0,
    checkpoint_interval_ms: int = 30_000,
    slide_ms: int = 10_000,
    out_of_orderness_ms: int = 5_000,
    drain_idle_s: float = 15.0,
    keep_topics: bool = False,
    seed: int = 20261011,
) -> CrashCheckResult:
    mode = DeliveryMode(mode)
    if not flink_cluster.reachable():
        raise flink_cluster.FlinkClusterError(
            "Flink JobManager not reachable; bring it up with "
            "`docker compose --profile flink up -d`"
        )
    busy = flink_cluster.running_jobs()
    if busy:
        raise flink_cluster.FlinkClusterError(
            f"{len(busy)} job(s) already running on the cluster; this check kills the "
            f"TaskManager and would take them down too. Cancel them first."
        )

    stamp = int(time.time())
    readings_topic = f"pifa.crash.{mode.value}.{stamp}.readings"
    scores_topic = f"pifa.crash.{mode.value}.{stamp}.scores"
    notes: list[str] = []
    _create_topics(bootstrap, [readings_topic, scores_topic], partitions)

    jid = flink_cluster.submit_job(
        [
            "--delivery-mode",
            mode.value,
            "--readings-topic",
            readings_topic,
            "--scores-topic",
            scores_topic,
            "--group",
            f"pifa-crash-{mode.value}-{stamp}",
            "--transactional-id-prefix",
            f"pifa-crash-{mode.value}-{stamp}",
            "--checkpoint-interval-ms",
            str(checkpoint_interval_ms),
        ]
    )
    log.info("submitted %s as %s", mode.value, jid)
    load = None
    fault = FlinkTaskManagerKill()
    kill_offset = None
    in_progress = None
    unhealthy = samples = 0
    recovery_s = None
    out = ""
    try:
        flink_cluster.wait_running(jid)
        load = _start_loadgen(readings_topic, rate, duration_s, channels, seed)
        time.sleep(settle_s)

        # At least one slide plus the watermark's out-of-orderness after the checkpoint, so a
        # boundary has fired and its scores left the job; comfortably before the next trigger.
        min_after = slide_ms + out_of_orderness_ms
        max_after = int(checkpoint_interval_ms * 0.8)
        kill_offset, in_progress = _wait_for_kill_moment(
            jid,
            min_after_ms=min_after,
            max_after_ms=max_after,
            timeout_s=3 * checkpoint_interval_ms / 1000,
        )
        if kill_offset is None or not (min_after <= kill_offset <= max_after) or in_progress:
            notes.append(
                f"kill could not be placed in [{min_after}, {max_after}] ms after a completed "
                f"checkpoint (offset {kill_offset}, in progress {in_progress}); the duplicate "
                f"count below does not test the claim"
            )

        fault.inject()
        hold_deadline = time.perf_counter() + hold_s
        while time.perf_counter() < hold_deadline:
            samples += 1
            if not fault.healthy():
                unhealthy += 1
            time.sleep(1.0)
        fault.heal()
        started = time.perf_counter()
        try:
            wait_until(fault.healthy, timeout_s=budget_s, poll_s=1.0)
            recovery_s = time.perf_counter() - started
        except TimeoutError:
            notes.append(f"job did not redeploy within {budget_s:g}s")

        out, _ = load.communicate(timeout=duration_s + 300)
        # The job is behind after its outage; give it time to work through the backlog
        # before reading what it emitted.
        time.sleep(drain_idle_s * 2)
    finally:
        try:
            fault.heal()
        except Exception as exc:  # noqa: BLE001 - never leave the cluster without a TaskManager
            notes.append(f"heal on cleanup failed: {exc}")
        if load is not None and load.poll() is None:
            load.kill()
            out, _ = load.communicate()
            notes.append("load generator had to be killed")

    state = flink_cluster.checkpoints(jid)
    tally = _collect_scores(bootstrap, scores_topic, mode, drain_idle_s)
    flink_cluster.cancel_job(jid)
    if not keep_topics:
        _delete_topics(bootstrap, [readings_topic, scores_topic])

    produced, delivered = _parse_loadgen(out)
    if unhealthy == 0:
        notes.append("the TaskManager kill disrupted nothing observable; the run proves nothing")
    if state.latest_restored_id is None:
        notes.append("the job never restored from a checkpoint; recovery was not exercised")

    return CrashCheckResult(
        mode=mode.value,
        readings_topic=readings_topic,
        scores_topic=scores_topic,
        job_id=jid,
        checkpoint_interval_ms=checkpoint_interval_ms,
        produced=produced,
        delivered=delivered,
        kill_after_checkpoint_ms=kill_offset,
        checkpoint_in_progress_at_kill=in_progress,
        unhealthy_samples=unhealthy,
        hold_samples=samples,
        recovery_s=recovery_s,
        restored_checkpoint_id=state.latest_restored_id,
        restores=state.restored,
        score_records=tally.records,
        distinct_windows=tally.distinct_windows,
        duplicate_records=tally.duplicate_records,
        duplicate_windows=tally.duplicate_windows,
        duplicate_windows_with_different_scores=tally.duplicate_windows_with_different_scores,
        malformed=tally.malformed,
        notes=notes,
    )


def result_dict(result: CrashCheckResult) -> dict:
    return asdict(result) | {
        "disrupted": result.disrupted,
        "restored_from_checkpoint": result.restored_from_checkpoint,
    }
