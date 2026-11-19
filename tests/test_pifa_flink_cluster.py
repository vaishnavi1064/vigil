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


class RecordingRun:
    """Stands in for subprocess.run and keeps the argv it was handed."""

    def __init__(self, stdout: str = "", returncode: int = 0) -> None:
        self.commands: list[list[str]] = []
        self.stdout = stdout
        self.returncode = returncode

    def __call__(self, command, **_):
        self.commands.append(list(command))
        return subprocess.CompletedProcess(command, self.returncode, self.stdout, "")


@pytest.fixture
def clean_env(monkeypatch):
    """No runtime chosen and no URL set: the laptop's defaults, whatever the shell holds."""
    for name in (
        "VIGIL_CONTAINER_RUNTIME",
        "VIGIL_FLINK_JM_CONTAINER",
        "VIGIL_FLINK_TM_CONTAINER",
        "VIGIL_FLINK_JM_INSTANCE",
        "VIGIL_FLINK_TM_INSTANCE",
        "VIGIL_FLINK_TM_START",
        "FLINK_JOBMANAGER_URL",
    ):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def test_the_laptop_is_the_default_runtime(clean_env):
    runtime = flink_cluster.container_runtime()
    assert runtime.name == "docker"
    assert runtime.exec_in_jobmanager(["flink", "run"]) == [
        "docker",
        "exec",
        "vigil-flink-jm",
        "flink",
        "run",
    ]
    assert runtime.stop_taskmanager() == ["docker", "stop", "-t", "30", "vigil-flink-tm"]
    assert runtime.start_taskmanager() == ["docker", "start", "vigil-flink-tm"]


def test_apptainer_addresses_instances_and_defers_the_restart_to_the_job(clean_env):
    clean_env.setenv("VIGIL_CONTAINER_RUNTIME", "apptainer")
    clean_env.setenv("VIGIL_FLINK_JM_INSTANCE", "vigil-flink-jm-4711")
    clean_env.setenv("VIGIL_FLINK_TM_INSTANCE", "vigil-flink-tm-4711")
    clean_env.setenv("VIGIL_FLINK_TM_START", "/tmp/vigil-4711/start-tm.sh")

    runtime = flink_cluster.container_runtime()
    assert runtime.name == "apptainer"
    assert runtime.exec_in_jobmanager(["flink", "run"]) == [
        "apptainer",
        "exec",
        "instance://vigil-flink-jm-4711",
        "flink",
        "run",
    ]
    assert runtime.stop_taskmanager() == [
        "apptainer",
        "instance",
        "stop",
        "vigil-flink-tm-4711",
    ]
    # The restart cannot be rebuilt from the instance name: the SIF, binds and environment
    # live in the sbatch, so the job hands over a script instead (ADR-085).
    assert runtime.start_taskmanager() == ["/tmp/vigil-4711/start-tm.sh"]


def test_apptainer_without_its_instance_names_fails_loudly(clean_env):
    clean_env.setenv("VIGIL_CONTAINER_RUNTIME", "apptainer")
    with pytest.raises(flink_cluster.FlinkClusterError, match="VIGIL_FLINK_JM_INSTANCE"):
        flink_cluster.container_runtime()


def test_an_unknown_runtime_is_refused_rather_than_guessed(clean_env):
    clean_env.setenv("VIGIL_CONTAINER_RUNTIME", "podman")
    with pytest.raises(flink_cluster.FlinkClusterError, match="podman"):
        flink_cluster.container_runtime()


def test_the_jobmanager_url_is_read_per_call_not_bound_at_import(clean_env):
    assert flink_cluster.configured_jobmanager_url() == "http://localhost:8081"
    # One JobManager per Slurm job on a shared network namespace means 8081 is right for
    # exactly one of them, and the port is only known once the job has an id (ADR-085).
    clean_env.setenv("FLINK_JOBMANAGER_URL", "http://localhost:24712")
    assert flink_cluster.configured_jobmanager_url() == "http://localhost:24712"


def test_the_rest_helpers_follow_the_configured_url(clean_env):
    seen: list[str] = []

    def fake_get(url, timeout=5.0):
        seen.append(url)
        return {"taskmanagers": [], "jobs": []}

    clean_env.setattr(flink_cluster, "_get", fake_get)
    clean_env.setenv("FLINK_JOBMANAGER_URL", "http://localhost:24712")
    flink_cluster.taskmanagers()
    flink_cluster.jobs()
    assert seen == [
        "http://localhost:24712/taskmanagers",
        "http://localhost:24712/jobs/overview",
    ]


def test_a_submission_goes_through_the_chosen_runtime(clean_env):
    recorder = RecordingRun(stdout="Job has been submitted with JobID " + "a" * 32)
    clean_env.setattr(flink_cluster.subprocess, "run", recorder)
    clean_env.setenv("VIGIL_CONTAINER_RUNTIME", "apptainer")
    clean_env.setenv("VIGIL_FLINK_JM_INSTANCE", "jm-1")
    clean_env.setenv("VIGIL_FLINK_TM_INSTANCE", "tm-1")
    clean_env.setenv("VIGIL_FLINK_TM_START", "/tmp/start-tm.sh")

    jid = flink_cluster.submit_job(["--readings-topic", "r"])

    assert jid == "a" * 32
    assert recorder.commands == [
        [
            "apptainer",
            "exec",
            "instance://jm-1",
            "flink",
            "run",
            "-d",
            "-py",
            flink_cluster.JOB_PATH,
            "--readings-topic",
            "r",
        ]
    ]


def test_the_taskmanager_recycle_uses_the_runtime_in_the_same_order(clean_env):
    recorder = RecordingRun()
    registered = [{"id": "old", "freeSlots": 0}]

    def taskmanagers(*_):
        return list(registered)

    def run(command, **kw):
        if command[:3] == ["apptainer", "instance", "stop"]:
            registered.clear()
        if command == ["/tmp/start-tm.sh"]:
            assert not registered, "started while the old TaskManager was still listed"
            registered.append({"id": "new", "freeSlots": 4})
        return recorder(command, **kw)

    clean_env.setattr(flink_cluster.subprocess, "run", run)
    clean_env.setattr(flink_cluster, "taskmanagers", taskmanagers)
    clean_env.setattr(flink_cluster.time, "sleep", lambda _s: None)
    clean_env.setenv("VIGIL_CONTAINER_RUNTIME", "apptainer")
    clean_env.setenv("VIGIL_FLINK_JM_INSTANCE", "jm-1")
    clean_env.setenv("VIGIL_FLINK_TM_INSTANCE", "tm-1")
    clean_env.setenv("VIGIL_FLINK_TM_START", "/tmp/start-tm.sh")

    flink_cluster.fresh_taskmanager(slots=4)

    assert recorder.commands == [
        ["apptainer", "instance", "stop", "tm-1"],
        ["/tmp/start-tm.sh"],
    ]
