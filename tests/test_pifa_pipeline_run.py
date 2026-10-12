"""The Stage-1 orchestrator's pure parts: what it asks Flink for, and when it crashes it."""

from __future__ import annotations

import threading

from vigil.delivery import DeliveryMode
from vigil.pifa.pipeline_run import PipelineRunConfig, _Crasher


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
    }
    assert config.floored() == []
    args = config.job_args("i", "o", "b")
    pairs = dict(zip(args[::2], args[1::2], strict=True))
    assert pairs["--idle-timeout-ms"] == "3000"
    assert pairs["--bundle-time-ms"] == "100"
    assert pairs["--watermark-interval-ms"] == "20"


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
