"""A TaskManager kill under each delivery mode, against the real cluster.

Exactly-once must deliver no duplicate window score to a `read_committed` reader;
at-least-once must be able to deliver one to a `read_uncommitted` reader. Each run kills the
TaskManager between checkpoints, holds it down long enough for the heartbeat timeout to
fire, and requires a restore from a checkpoint -- the same evidence `docs/CHAOS.md` section
2.1 demands -- before its duplicate count is allowed to mean anything.

Takes several minutes and needs the flink profile up with no job running:
    docker compose up -d kafka topics && docker compose --profile flink up -d
Skipped otherwise.
"""

from __future__ import annotations

import pytest

from vigil.delivery import DeliveryMode
from vigil.pifa import flink_cluster

pytestmark = [pytest.mark.integration, pytest.mark.crash]


@pytest.fixture(scope="module")
def kafka():
    from vigil.settings import KafkaSettings, MissingSetting

    try:
        settings = KafkaSettings.from_env()
    except MissingSetting as exc:
        pytest.skip(f"kafka not configured: {exc}")
    if not flink_cluster.reachable():
        pytest.skip("Flink JobManager not reachable; the flink profile is not up")
    if flink_cluster.running_jobs():
        pytest.skip("a job is already running on the cluster; this test would kill it")
    return settings


def _run(kafka, mode):
    from vigil.pifa.delivery_check import run_crash_check

    result = run_crash_check(mode, bootstrap=kafka.bootstrap, partitions=kafka.readings_partitions)
    assert result.disrupted, result.notes
    assert result.restored_from_checkpoint, result.notes
    assert not result.notes, result.notes
    assert result.distinct_windows > 0
    return result


def test_exactly_once_delivers_no_duplicate_window_across_a_crash(kafka):
    result = _run(kafka, DeliveryMode.EXACTLY_ONCE)
    assert result.duplicate_windows == 0, result.line()


def test_at_least_once_can_deliver_duplicate_windows_across_a_crash(kafka):
    result = _run(kafka, DeliveryMode.AT_LEAST_ONCE)
    assert result.duplicate_windows > 0, result.line()
