"""The Stage-1 orchestrator without a cluster: what it asks Flink for, when it crashes it,
and how it keeps a run's topics, probes and completeness honest when the broker misbehaves
(G-25 to G-27), with Kafka, Flink and the reader replaced by fakes -- plus one check of the
topic recreation against the real broker."""

from __future__ import annotations

import json
import threading
import uuid
from types import SimpleNamespace

import confluent_kafka
import pytest
from confluent_kafka import KafkaError, KafkaException

from vigil.delivery import DeliveryMode
from vigil.pifa import kafka_topics
from vigil.pifa import pipeline_run as pr
from vigil.pifa.flink_cluster import CheckpointState
from vigil.pifa.injectors import Emission
from vigil.pifa.kafka_topics import (
    RunTopicsError,
    create_topics,
    delete_topics,
    end_offsets,
    partition_counts,
    recreate_topics,
)
from vigil.pifa.observe import Capture, Observation
from vigil.pifa.pipeline_run import (
    PipelineRunConfig,
    PipelineRunIncomplete,
    _Crasher,
    check_complete,
)
from vigil.pifa.replay import ReplayStats


def test_the_job_is_asked_for_exactly_the_configured_run():
    config = PipelineRunConfig(
        run_id="r1",
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        late_policy="drop",
        checkpoint_interval_ms=30_000,
        time_scaled=False,
    )
    args = config.job_args("in", "out", "obs")
    pairs = dict(zip(args[::2], args[1::2], strict=True))
    assert pairs["--delivery-mode"] == "at_least_once"
    assert pairs["--late-policy"] == "drop"
    assert pairs["--readings-topic"] == "in"
    assert pairs["--scores-topic"] == "out"
    assert pairs["--observed-topic"] == "obs"
    assert pairs["--checkpoint-interval-ms"] == "30000"
    assert "--bundle-time-ms" not in pairs  # unscaled runs leave Flink's defaults alone
    # Per-run group and transactional prefix, so no run inherits another's offsets or
    # fences another's transactions.
    assert pairs["--group"] == pairs["--transactional-id-prefix"] == "pifa-r1"


def test_processing_time_constants_are_divided_by_the_replay_speed():
    config = PipelineRunConfig(run_id="r", speedup=10.0)
    timing = config.processing_time_settings()
    assert timing == {
        "idle_timeout_ms": 3_000,
        "checkpoint_interval_ms": 1_000,
        "watermark_interval_ms": 20,
        "bundle_time_ms": 100,
        "producer_linger_ms": 2,
    }
    assert config.floored() == []
    args = config.job_args("i", "o", "b")
    pairs = dict(zip(args[::2], args[1::2], strict=True))
    assert pairs["--idle-timeout-ms"] == "3000"
    assert pairs["--bundle-time-ms"] == "100"
    assert pairs["--watermark-interval-ms"] == "20"


def test_the_replay_producer_lingers_as_live_at_1x_and_scaled_faster():
    # B-12's diagnosis found the producer's 20 ms linger was the one processing-time constant
    # ADR-058 left unscaled. At 1x it must stay exactly the live producer's.
    from vigil.ingest.publisher import LIVE_LINGER_MS

    assert LIVE_LINGER_MS == 20
    linger = {
        s: PipelineRunConfig(run_id="r", speedup=s).processing_time_settings()["producer_linger_ms"]
        for s in (1.0, 5.0, 20.0)
    }
    assert linger == {1.0: 20, 5.0: 4, 20.0: 1}
    unscaled = PipelineRunConfig(run_id="r", speedup=20.0, time_scaled=False)
    assert unscaled.processing_time_settings()["producer_linger_ms"] == 20
    assert PipelineRunConfig(run_id="r", speedup=20.0).floored() == []
    # The job never sees it: it is the replay's producer setting, not a Flink flag.
    args = PipelineRunConfig(run_id="r", speedup=20.0).job_args("i", "o", "b")
    assert not [a for a in args if "linger" in a]


def test_a_floor_that_binds_is_reported_rather_than_hidden():
    config = PipelineRunConfig(run_id="r", speedup=50.0)
    timing = config.processing_time_settings()
    assert timing["checkpoint_interval_ms"] == 500  # 10 s / 50 would be 200 ms
    assert "checkpoint_interval_ms" in config.floored()
    assert "idle_timeout_ms" not in config.floored()  # 600 ms, above its floor


def test_exactly_once_is_the_default_run():
    assert PipelineRunConfig(run_id="r").delivery_mode is DeliveryMode.EXACTLY_ONCE
    assert PipelineRunConfig(run_id="r").late_policy == "drop"


class _RecordingCrasher(_Crasher):
    def __init__(self, offsets, block: threading.Event | None = None):
        super().__init__(offsets, hold_s=0, budget_s=0)
        self.fired: list[int] = []
        self.block = block

    def _kill(self, at):
        self.fired.append(at)
        if self.block is not None:
            self.block.wait(5)


def test_a_crash_fires_when_the_replay_reaches_its_point_in_the_data():
    crasher = _RecordingCrasher([30_000, 90_000])
    for offset in range(0, 120_001, 1_000):
        crasher.on_progress(offset)
        crasher.join()
    assert crasher.fired == [30_000, 90_000]
    assert crasher.pending == []


def test_a_crash_waits_for_the_previous_one_to_recover():
    gate = threading.Event()
    crasher = _RecordingCrasher([10_000, 11_000], block=gate)
    crasher.on_progress(10_000)
    crasher.on_progress(11_000)  # the first kill is still holding
    assert crasher.fired == [10_000]
    gate.set()
    crasher.join()
    crasher.on_progress(12_000)
    crasher.join()
    assert crasher.fired == [10_000, 11_000]


# -- fakes ---------------------------------------------------------------------------------


def broker_down() -> KafkaException:
    return KafkaException(KafkaError(KafkaError._ALL_BROKERS_DOWN))


class _Future:
    def __init__(self, error: KafkaException | None = None):
        self.error = error

    def result(self):
        if self.error is not None:
            raise self.error


class FakeBroker:
    """An AdminClient's view of one broker. Deleted topics stay listed for
    `lingering_lists` further metadata requests, as a real deletion takes a moment."""

    def __init__(self, existing=(), lingering_lists: int = 0, end_offset: int = 0):
        self.topics: dict[str, int] = {t: 1 for t in existing}
        self.lingering: dict[str, int] = {}
        self.lingering_lists = lingering_lists
        self.end_offset = end_offset
        self.deleted: list[str] = []
        self.created: list[str] = []

    def admin(self, _config):
        return self

    def list_topics(self, topic=None, timeout=None):
        for t in list(self.lingering):
            self.lingering[t] -= 1
            if self.lingering[t] < 0:
                del self.lingering[t]
        return SimpleNamespace(topics={**self.topics, **dict.fromkeys(self.lingering, 1)})

    def delete_topics(self, topics, operation_timeout=None):
        for t in topics:
            self.topics.pop(t)
            self.lingering[t] = self.lingering_lists
            self.deleted.append(t)
        return {t: _Future() for t in topics}

    def create_topics(self, new_topics):
        out = {}
        for nt in new_topics:
            if nt.topic in self.topics or nt.topic in self.lingering:
                out[nt.topic] = _Future(KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS)))
            else:
                self.topics[nt.topic] = nt.num_partitions
                self.created.append(nt.topic)
                out[nt.topic] = _Future()
        return out

    def end_offsets(self, _bootstrap, topic, _group):
        return dict.fromkeys(range(self.topics[topic]), self.end_offset)


@pytest.fixture
def broker(monkeypatch):
    def install(**kwargs) -> FakeBroker:
        fake = FakeBroker(**kwargs)
        monkeypatch.setattr(kafka_topics, "AdminClient", fake.admin)
        monkeypatch.setattr(kafka_topics, "end_offsets", fake.end_offsets)
        monkeypatch.setattr(kafka_topics.time, "sleep", lambda _s: None)
        return fake

    return install


RUN_TOPICS = {"pifa.r.readings": 6, "pifa.r.scores": 6, "pifa.r.observed": 1, "pifa.r.windows": 1}


# -- G-25: a run's topics are new and empty, and a failed run's are kept -----------------


def test_a_failed_attempts_topics_are_deleted_and_waited_out_before_the_run_creates_its_own(
    broker,
):
    fake = broker(existing=["pifa.r.observed", "pifa.r.windows"], lingering_lists=3)
    leftovers = recreate_topics("b", RUN_TOPICS)
    assert leftovers == ["pifa.r.observed", "pifa.r.windows"]
    assert sorted(fake.deleted) == leftovers
    # Created only once the broker had stopped listing them, never taken over as they were.
    assert sorted(fake.created) == sorted(RUN_TOPICS)
    assert fake.topics == RUN_TOPICS


def test_a_deletion_that_never_completes_raises_instead_of_reusing_the_topic(broker):
    fake = broker(existing=["pifa.r.readings"], lingering_lists=10**9)
    with pytest.raises(RunTopicsError, match="still listed"):
        recreate_topics("b", RUN_TOPICS, deletion_timeout_s=0.0)
    assert "pifa.r.readings" not in fake.created


@pytest.fixture
def live_kafka() -> str:
    from confluent_kafka.admin import AdminClient

    from vigil.settings import KafkaSettings, MissingSetting

    try:
        bootstrap = KafkaSettings.from_env().bootstrap
    except MissingSetting as exc:
        pytest.skip(f"kafka not configured: {exc}")
    try:
        if not AdminClient({"bootstrap.servers": bootstrap}).list_topics(timeout=5).topics:
            pytest.skip("kafka reachable but reports no topics")
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"kafka not reachable ({exc}); run `docker compose up -d`")
    return bootstrap


@pytest.mark.integration
def test_a_leftover_topic_holding_records_is_replaced_by_an_empty_one_on_the_broker(live_kafka):
    run = f"pifa.test-{uuid.uuid4().hex[:8]}"
    topics = {f"{run}.readings": 2, f"{run}.observed": 1}
    leftover = f"{run}.observed"
    create_topics(live_kafka, [leftover], 1)
    producer = confluent_kafka.Producer({"bootstrap.servers": live_kafka})
    for i in range(5):
        producer.produce(leftover, value=str(i).encode())
    assert producer.flush(10) == 0
    try:
        assert sum(partition_counts(live_kafka, leftover, "pifa-test").values()) == 5
        assert recreate_topics(live_kafka, topics) == [leftover]
        for topic, partitions in topics.items():
            assert end_offsets(live_kafka, topic, "pifa-test") == dict.fromkeys(
                range(partitions), 0
            )
    finally:
        delete_topics(live_kafka, list(topics))


def test_a_new_topic_that_already_holds_records_stops_the_run_before_the_job_is_submitted(
    broker, monkeypatch
):
    broker(end_offset=17)
    submitted = []
    monkeypatch.setattr(pr.flink_cluster, "reachable", lambda: True)
    monkeypatch.setattr(pr.flink_cluster, "running_jobs", lambda: [])
    monkeypatch.setattr(pr.flink_cluster, "submit_job", lambda args: submitted.append(args))
    with pytest.raises(RunTopicsError, match="not empty"):
        pr.run_through_pipeline(
            [],
            PipelineRunConfig(run_id="r", fresh_taskmanager=False),
            bootstrap="b",
            partitions=6,
            out_dir=None,
        )
    assert submitted == []


# -- the emptiness probe waits out leader election, and nothing else ----------------------


def not_settled(code: int) -> KafkaException:
    return KafkaException(KafkaError(code))


def refuse_first(fake: FakeBroker, monkeypatch, errors: list[KafkaException]) -> list[str]:
    """Make the probe raise `errors`, in order, before answering as the fake broker would.
    Returns the topic asked about on every call."""
    calls: list[str] = []
    pending = list(errors)

    def probe(bootstrap, topic, group):
        calls.append(topic)
        if pending:
            raise pending.pop(0)
        return fake.end_offsets(bootstrap, topic, group)

    monkeypatch.setattr(kafka_topics, "end_offsets", probe)
    return calls


@pytest.mark.parametrize(
    "code", [KafkaError.NOT_LEADER_FOR_PARTITION, KafkaError.UNKNOWN_TOPIC_OR_PART]
)
def test_a_probe_refused_while_partition_leaders_settle_is_retried_until_it_answers(
    broker, monkeypatch, code
):
    fake = broker()
    calls = refuse_first(fake, monkeypatch, [not_settled(code), not_settled(code)])
    assert recreate_topics("b", RUN_TOPICS) == []
    first, *rest = RUN_TOPICS
    assert calls == [first] * 3 + rest  # two refusals, then one answer per topic


def test_the_probe_logs_each_retry_and_how_many_it_took(broker, monkeypatch, caplog):
    fake = broker()
    refuse_first(
        fake,
        monkeypatch,
        [
            not_settled(KafkaError.NOT_LEADER_FOR_PARTITION),
            not_settled(KafkaError.UNKNOWN_TOPIC_OR_PART),
            not_settled(KafkaError.NOT_LEADER_FOR_PARTITION),
        ],
    )
    with caplog.at_level("INFO", logger=kafka_topics.log.name):
        assert recreate_topics("b", RUN_TOPICS) == []
    first, *_ = RUN_TOPICS
    retries = [r.getMessage() for r in caplog.records if "retry" in r.getMessage()]
    assert len(retries) == 3 and all(first in m for m in retries)
    assert "NOT_LEADER_FOR_PARTITION" in retries[0] and "UNKNOWN_TOPIC_OR_PART" in retries[1]
    settled = [r.getMessage() for r in caplog.records if "settled after" in r.getMessage()]
    assert settled == [
        f"{first}: partition leaders settled after 3 retries "
        "(NOT_LEADER_FOR_PARTITION x2, UNKNOWN_TOPIC_OR_PART x1)"
    ]


def test_waiting_for_leaders_does_not_let_a_topic_with_records_through(broker, monkeypatch):
    fake = broker(end_offset=17)
    refuse_first(fake, monkeypatch, [not_settled(KafkaError.NOT_LEADER_FOR_PARTITION)])
    with pytest.raises(RunTopicsError, match="not empty"):
        recreate_topics("b", RUN_TOPICS)


def test_any_other_probe_error_is_raised_at_once_rather_than_waited_out(broker, monkeypatch):
    fake = broker()
    calls = refuse_first(fake, monkeypatch, [broker_down()])
    with pytest.raises(KafkaException) as raised:
        recreate_topics("b", RUN_TOPICS)
    assert raised.value.args[0].code() == KafkaError._ALL_BROKERS_DOWN
    assert len(calls) == 1


class _Clock:
    """Stands in for `time` inside kafka_topics, so a deadline passes without waiting for it."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def time(self) -> float:
        return 1_700_000_000.0


def test_leaders_that_never_settle_stop_the_run_naming_the_topic_and_the_error(broker, monkeypatch):
    fake = broker()
    clock = _Clock()
    monkeypatch.setattr(kafka_topics, "time", clock)
    refusals = [not_settled(KafkaError.NOT_LEADER_FOR_PARTITION) for _ in range(1_000)]
    calls = refuse_first(fake, monkeypatch, refusals)
    with pytest.raises(RunTopicsError, match=r"pifa\.r\.readings.*NOT_LEADER_FOR_PARTITION"):
        recreate_topics("b", RUN_TOPICS)
    # Given up at the creation deadline (15 s on this clock), not after the first refusal.
    assert 1 < len(calls) < 1_000
    assert 15.0 <= clock.now < 20.0


@pytest.fixture
def orchestration(monkeypatch):
    """`run_through_pipeline` around a stubbed run body, recording topic deletions."""
    monkeypatch.setattr(pr.flink_cluster, "reachable", lambda: True)
    monkeypatch.setattr(pr.flink_cluster, "running_jobs", lambda: [])
    monkeypatch.setattr(pr, "recreate_topics", lambda bootstrap, topics: [])
    deleted: list[list[str]] = []
    monkeypatch.setattr(pr, "delete_topics", lambda bootstrap, topics: deleted.append(topics))
    return deleted


def run_stub(**config):
    return pr.run_through_pipeline(
        [],
        PipelineRunConfig(run_id="r", fresh_taskmanager=False, **config),
        bootstrap="b",
        partitions=6,
        out_dir=None,
    )


def test_a_failed_run_keeps_its_topics_and_names_them_with_their_record_counts(
    orchestration, monkeypatch
):
    def fail(*_args, **_kwargs):
        raise PipelineRunIncomplete("run r: 3 observations for 4 sends")

    monkeypatch.setattr(pr, "_run_on_topics", fail)
    monkeypatch.setattr(pr, "partition_counts", lambda b, topic, g: {0: len(topic), 1: 1})
    with pytest.raises(PipelineRunIncomplete) as raised:
        run_stub()
    assert orchestration == []
    (note,) = raised.value.__notes__
    for kind in ("readings", "scores", "observed", "windows"):
        topic = f"pifa.r.{kind}"
        assert f"{topic}={len(topic) + 1}" in note


def test_the_kept_topics_note_survives_a_broker_that_cannot_be_reached(orchestration, monkeypatch):
    def fail(*_args, **_kwargs):
        raise RuntimeError("job never started")

    def unreachable(*_args):
        raise broker_down()

    monkeypatch.setattr(pr, "_run_on_topics", fail)
    monkeypatch.setattr(pr, "partition_counts", unreachable)
    with pytest.raises(RuntimeError, match="job never started") as raised:
        run_stub()
    (note,) = raised.value.__notes__
    assert "pifa.r.readings=?" in note
    assert orchestration == []


def test_a_successful_run_deletes_its_topics(orchestration, monkeypatch):
    monkeypatch.setattr(pr, "_run_on_topics", lambda *a, **k: ("result", []))
    assert run_stub() == ("result", [])
    assert orchestration == [[f"pifa.r.{k}" for k in ("readings", "scores", "observed", "windows")]]
    orchestration.clear()
    run_stub(keep_topics=True)
    assert orchestration == []


# -- G-26: post-run probes outlast a transient loss of the broker --------------------------


@pytest.fixture
def no_wait(monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr(pr.time, "sleep", sleeps.append)
    return sleeps


def flaky(failures: int, value, exc=broker_down):
    calls = []

    def probe():
        calls.append(1)
        if len(calls) <= failures:
            raise exc()
        return value

    return probe, calls


def test_a_probe_that_meets_a_transient_broker_loss_asks_again(no_wait):
    probe, calls = flaky(2, {0: 5})
    assert pr._with_retry(probe, "drain probe") == {0: 5}
    assert len(calls) == 3
    assert no_wait == [pr._PROBE_SPACING_S] * 2


def test_a_probe_that_exhausts_its_budget_fails_the_run(no_wait):
    probe, calls = flaky(pr._PROBE_TRIES, {0: 5})
    with pytest.raises(PipelineRunIncomplete, match="drain probe: broker unreachable on 3 tries"):
        pr._with_retry(probe, "drain probe")
    assert len(calls) == pr._PROBE_TRIES


def test_a_probe_error_that_is_not_a_lost_broker_is_not_retried(no_wait):
    probe, calls = flaky(
        1, {0: 5}, lambda: KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
    )
    with pytest.raises(KafkaException):
        pr._with_retry(probe, "drain probe")
    assert len(calls) == 1 and no_wait == []


def readings(n: int) -> list[Emission]:
    return [
        Emission(f"c{i % 2}", i // 2 + 1, (i // 2) * 1_000, 0.0, (i // 2) * 1_000) for i in range(n)
    ]


def observed(schedule: list[Emission]) -> list[Observation]:
    return [
        Observation(e.channel, e.seq, e.event_ts_ms, e.value, 0, 0, "in", False, 0, 0, 0, 0, i, i)
        for i, e in enumerate(schedule)
    ]


@pytest.fixture
def fake_pipeline(monkeypatch, no_wait):
    """Flink, the producer, the replayer and the reader, faked so that one run completes;
    every broker probe lost the broker on its first try."""
    state = CheckpointState(1, 0, 0, 0, None, None, None)
    for name, fn in {
        "submit_job": lambda args: "jid",
        "wait_running": lambda jid: None,
        "checkpoints": lambda jid: state,
        "job_detail": lambda jid: {"state": "RUNNING"},
        "cancel_job": lambda jid: None,
    }.items():
        monkeypatch.setattr(pr.flink_cluster, name, fn)

    class Publisher:
        lingers: list = []

        def __init__(self, bootstrap, topic, *, linger_ms=None, counters=None):
            self.counters = counters
            Publisher.lingers.append(linger_ms)

        def publish(self, reading, partition=None):
            self.counters.produced += 1
            self.counters.delivered += 1

        def poll(self, _timeout):
            return 0

        def flush(self, _timeout):
            return 0

    class Replayer:
        def __init__(self, send, speedup, poll, on_progress):
            self.send = send

        def run(self, schedule):
            for e in schedule:
                self.send(e)
            return ReplayStats(sent=len(schedule))

    attempts: dict[str, int] = {}

    def first_try_fails(site: str, value):
        attempts[site] = attempts.get(site, 0) + 1
        if attempts[site] == 1:
            raise broker_down()
        return value

    schedule = readings(8)

    def counts(_bootstrap, topic, group):
        site = f"{topic.rsplit('.', 1)[1]}/{group.split('-')[1]}"
        return first_try_fails(site, {0: len(schedule)})

    monkeypatch.setattr(pr, "ReadingPublisher", Publisher)
    monkeypatch.setattr(pr, "ScheduleReplayer", Replayer)
    monkeypatch.setattr(
        pr,
        "capture",
        lambda *a, **k: Capture(observations=observed(schedule), windows=[], malformed=0),
    )
    monkeypatch.setattr(pr, "partition_counts", counts)
    monkeypatch.setattr(
        pr,
        "_tally_scores",
        lambda b, t, m: first_try_fails("scores/tally", pr.ScoreDuplicateTally()),
    )
    return schedule, attempts


def test_every_post_run_broker_probe_outlasts_a_transient_broker_loss(fake_pipeline, tmp_path):
    schedule, attempts = fake_pipeline
    config = PipelineRunConfig(
        run_id="r",
        delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        drain_idle_s=0.0,
        fresh_taskmanager=False,
    )
    topics = {k: f"pifa.r.{k}" for k in ("readings", "scores", "observed", "windows")}
    result, obs = pr._run_on_topics(
        schedule, config, topics, [], bootstrap="b", partitions=2, out_dir=tmp_path
    )
    assert result.observations == len(obs) == len(schedule)
    # The drain probe, the score tally and both partition counts each failed once and were
    # asked again, rather than one of them discarding a run the pipeline had completed.
    assert attempts["observed/drain"] >= 2
    assert attempts["scores/tally"] == 2
    assert attempts["observed/count"] == 2
    assert attempts["readings/count"] == 2


def test_the_replay_publisher_is_built_with_the_runs_scaled_linger(fake_pipeline, tmp_path):
    schedule, _ = fake_pipeline
    topics = {k: f"pifa.r.{k}" for k in ("readings", "scores", "observed", "windows")}
    for speed in (1.0, 20.0):
        config = PipelineRunConfig(
            run_id="r",
            speedup=speed,
            drain_idle_s=0.0,
            fresh_taskmanager=False,
            delivery_mode=DeliveryMode.AT_LEAST_ONCE,
        )
        pr._run_on_topics(
            schedule, config, topics, [], bootstrap="b", partitions=2, out_dir=tmp_path / str(speed)
        )
    assert pr.ReadingPublisher.lingers == [20, 1]


# -- the score tally: end of partition is normal, a real error is not ----------------------


class FakeMessage:
    def __init__(self, value=None, error=None):
        self._value, self._error = value, error

    def value(self):
        return self._value

    def error(self):
        return self._error


SCORE = json.dumps(
    {
        "detector": "zscore",
        "channel": "c",
        "window_start_ms": 0,
        "window_end_ms": 30_000,
        "score": 1.5,
    }
).encode()


def tally_with(monkeypatch, batches, client_errors=()):
    class Consumer:
        def __init__(self, config):
            self.on_error = config["error_cb"]
            self.batches = list(batches)

        def subscribe(self, _topics):
            pass

        def consume(self, num_messages, timeout):
            for code in client_errors:
                self.on_error(KafkaError(code))
            return self.batches.pop(0) if self.batches else []

        def close(self):
            pass

    monkeypatch.setattr(confluent_kafka, "Consumer", Consumer)
    return pr._tally_scores("b", "pifa.r.scores", DeliveryMode.EXACTLY_ONCE)


def test_the_score_tally_reads_past_an_end_of_partition_event(monkeypatch):
    eof = FakeMessage(error=KafkaError(KafkaError._PARTITION_EOF))
    tally = tally_with(monkeypatch, [[FakeMessage(SCORE), eof], [FakeMessage(SCORE)]])
    assert tally.records == 2
    assert tally.duplicate_windows == 1


def test_the_score_tally_raises_on_a_real_consumer_error(monkeypatch):
    broken = FakeMessage(error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
    with pytest.raises(KafkaException):
        tally_with(monkeypatch, [[FakeMessage(SCORE), broken]])


def test_the_score_tally_does_not_mistake_a_lost_broker_for_the_end_of_the_topic(monkeypatch):
    # consume() just goes quiet when every broker is gone; only the client error says why.
    with pytest.raises(KafkaException) as raised:
        tally_with(monkeypatch, [], client_errors=[KafkaError._ALL_BROKERS_DOWN])
    assert pr._is_transient(raised.value)


# -- G-27: the completeness check is two-sided without a kill ------------------------------


def check(observations: int, sends: int = 100, **config):
    check_complete(
        PipelineRunConfig(run_id="r", **config),
        job_id="jid",
        sends=sends,
        observations=observations,
        final_job_state="RUNNING",
        restores=0,
        detail="pipeline_run.json",
    )


def test_more_observations_than_sends_without_a_kill_fails_the_run():
    with pytest.raises(PipelineRunIncomplete, match="records from outside this run"):
        check(observations=200)


def test_a_kill_may_re_deliver_so_extra_observations_are_allowed_with_one():
    check(observations=108, kills_at_virtual_ms=[60_000])


def test_fewer_observations_than_sends_fails_with_or_without_a_kill():
    with pytest.raises(PipelineRunIncomplete, match="99 observations for 100 sends"):
        check(observations=99)
    with pytest.raises(PipelineRunIncomplete):
        check(observations=99, kills_at_virtual_ms=[60_000])


def test_exactly_one_observation_per_send_passes():
    check(observations=100)
