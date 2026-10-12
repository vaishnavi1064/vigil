"""The fresh-TaskManager sequence, against a stand-in for docker and the JobManager."""

from __future__ import annotations

import subprocess

import pytest

from vigil.pifa import flink_cluster


class FakeCluster:
    """A JobManager that forgets a stopped TaskManager, and registers a started one."""

    def __init__(self, *, forgets: bool = True, slots: int = 2) -> None:
        self.calls: list[str] = []
        self.registered = [{"id": "old", "freeSlots": 0}]
        self.forgets = forgets
        self.slots = slots

    def run(self, command, **_):
        verb = command[1]
        self.calls.append(verb)
        if verb == "stop" and self.forgets:
            self.registered = []
        if verb == "start":
            assert not self.registered, "started while the old TaskManager was still listed"
            self.registered = [{"id": "new", "freeSlots": self.slots}]
        return subprocess.CompletedProcess(command, 0, "", "")

    def taskmanagers(self, *_):
        return list(self.registered)


@pytest.fixture
def fake(monkeypatch):
    def install(**kw):
        cluster = FakeCluster(**kw)
        monkeypatch.setattr(flink_cluster.subprocess, "run", cluster.run)
        monkeypatch.setattr(flink_cluster, "taskmanagers", cluster.taskmanagers)
        monkeypatch.setattr(flink_cluster.time, "sleep", lambda _s: None)
        return cluster

    return install


def test_the_old_taskmanager_is_forgotten_before_a_new_one_starts(fake):
    cluster = fake()
    flink_cluster.fresh_taskmanager(slots=2)
    assert cluster.calls == ["stop", "start"]
    assert cluster.registered[0]["id"] == "new"


def test_a_taskmanager_that_never_offers_enough_slots_fails_loudly(fake):
    fake(slots=1)
    with pytest.raises(flink_cluster.FlinkClusterError, match="2 free slots"):
        flink_cluster.fresh_taskmanager(slots=2, timeout_s=0.01)


def test_a_jobmanager_that_never_forgets_the_old_one_fails_before_starting(fake):
    cluster = fake(forgets=False)
    with pytest.raises(flink_cluster.FlinkClusterError, match="drop the stopped"):
        flink_cluster.fresh_taskmanager(slots=2, timeout_s=0.01)
    assert cluster.calls == ["stop"]
