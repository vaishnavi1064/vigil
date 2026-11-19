"""Driving the local Flink cluster: submit a job, read its checkpoints, cancel it.

Everything here goes through the JobManager's REST API or `flink` inside the JobManager
container, the same two surfaces an operator would use. It is deliberately thin: the job's
semantics live in `flink/scoring_job.py`, and this module only starts, watches and stops it.

The REST surface works anywhere. The second one does not: it needs a way to run a command
inside the JobManager and to replace the TaskManager process, and the laptop's way of doing
that is Docker, which Explorer does not have (ADR-085). That difference is the whole of
`ContainerRuntime` below; nothing else in the module knows which machine it is on.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Protocol

DEFAULT_JOBMANAGER_URL = "http://localhost:8081"
DEFAULT_JOBMANAGER_CONTAINER = "vigil-flink-jm"
DEFAULT_TASKMANAGER_CONTAINER = "vigil-flink-tm"
JOB_PATH = "/opt/vigil/scoring_job.py"

_SUBMITTED = re.compile(r"JobID\s+([0-9a-f]{32})")


class FlinkClusterError(RuntimeError):
    """The cluster refused, or answered with something this module cannot interpret."""


def _required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise FlinkClusterError(f"{name} must be set to use the apptainer container runtime")
    return value


def configured_jobmanager_url() -> str:
    """Where the JobManager's REST API is.

    Read per call rather than bound at import, so that a test can set it and so that a Slurm
    job can export the port it derived from its own job id: on Explorer every run brings up its
    own JobManager on the node's shared network namespace, so 8081 is right for exactly one of
    them (ADR-085).
    """
    return os.environ.get("FLINK_JOBMANAGER_URL", "").strip() or DEFAULT_JOBMANAGER_URL


class ContainerRuntime(Protocol):
    """The two things this module cannot do over REST, as argv lists.

    Returning argv rather than running it keeps the decision ("which machine am I on")
    separate from the execution, so both arms can be tested without either runtime installed.
    """

    name: str

    def exec_in_jobmanager(self, command: list[str]) -> list[str]: ...

    def stop_taskmanager(self) -> list[str]: ...

    def start_taskmanager(self) -> list[str]: ...


@dataclass(frozen=True)
class DockerRuntime:
    """The laptop: the containers docker-compose.yml names, driven as an operator would."""

    jobmanager: str = DEFAULT_JOBMANAGER_CONTAINER
    taskmanager: str = DEFAULT_TASKMANAGER_CONTAINER
    name: str = "docker"

    def exec_in_jobmanager(self, command: list[str]) -> list[str]:
        return ["docker", "exec", self.jobmanager, *command]

    def stop_taskmanager(self) -> list[str]:
        # -t 30 is a graceful stop, so the JobManager sees the TaskManager leave rather than
        # time it out; fresh_taskmanager relies on that to know when the slots are really gone.
        return ["docker", "stop", "-t", "30", self.taskmanager]

    def start_taskmanager(self) -> list[str]:
        return ["docker", "start", self.taskmanager]


@dataclass(frozen=True)
class ApptainerRuntime:
    """Explorer (ADR-085): two instances on one node, started by the sbatch, no daemon.

    Instances share the node's network namespace, so the REST URL is still localhost, only on
    the port the job derived from its id.
    """

    jobmanager: str
    taskmanager: str
    taskmanager_start: str
    name: str = "apptainer"

    def exec_in_jobmanager(self, command: list[str]) -> list[str]:
        return ["apptainer", "exec", f"instance://{self.jobmanager}", *command]

    def stop_taskmanager(self) -> list[str]:
        return ["apptainer", "instance", "stop", self.taskmanager]

    def start_taskmanager(self) -> list[str]:
        # An Apptainer instance cannot be restarted from its name the way a container can:
        # `apptainer instance start` needs the SIF, the binds and the environment again, and
        # those live in the sbatch that started it. The job writes them into a script and names
        # it in VIGIL_FLINK_TM_START rather than this module trying to reconstruct them.
        return [self.taskmanager_start]


def container_runtime() -> ContainerRuntime:
    """Pick the runtime from the environment, defaulting to the laptop's Docker."""
    name = os.environ.get("VIGIL_CONTAINER_RUNTIME", "").strip().lower() or "docker"
    if name == "docker":
        return DockerRuntime(
            jobmanager=os.environ.get("VIGIL_FLINK_JM_CONTAINER", "").strip()
            or DEFAULT_JOBMANAGER_CONTAINER,
            taskmanager=os.environ.get("VIGIL_FLINK_TM_CONTAINER", "").strip()
            or DEFAULT_TASKMANAGER_CONTAINER,
        )
    if name == "apptainer":
        return ApptainerRuntime(
            jobmanager=_required_env("VIGIL_FLINK_JM_INSTANCE"),
            taskmanager=_required_env("VIGIL_FLINK_TM_INSTANCE"),
            taskmanager_start=_required_env("VIGIL_FLINK_TM_START"),
        )
    raise FlinkClusterError(
        f"unknown VIGIL_CONTAINER_RUNTIME {name!r}; expected 'docker' or 'apptainer'"
    )


def _get(url: str, timeout: float = 5.0) -> dict:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.loads(response.read())


def reachable(jobmanager_url: str | None = None) -> bool:
    url = jobmanager_url or configured_jobmanager_url()
    try:
        _get(f"{url}/overview", timeout=3.0)
        return True
    except (urllib.error.URLError, OSError, ValueError):
        return False


def jobs(jobmanager_url: str | None = None) -> list[dict]:
    url = jobmanager_url or configured_jobmanager_url()
    return _get(f"{url}/jobs/overview").get("jobs", [])


def running_jobs(jobmanager_url: str | None = None) -> list[dict]:
    return [j for j in jobs(jobmanager_url) if j.get("state") in ("RUNNING", "RESTARTING")]


def submit_job(
    job_args: list[str],
    *,
    runtime: ContainerRuntime | None = None,
    job_path: str = JOB_PATH,
    timeout_s: float = 180.0,
) -> str:
    """Submit the scoring job detached and return its job id.

    Detached, because the caller is about to kill a TaskManager underneath it and a
    client attached to the job would die with it.
    """
    runtime = runtime or container_runtime()
    command = runtime.exec_in_jobmanager(["flink", "run", "-d", "-py", job_path, *job_args])
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout_s)
    match = _SUBMITTED.search(result.stdout + result.stderr)
    if result.returncode != 0 or match is None:
        tail = (result.stdout + result.stderr).strip().splitlines()[-15:]
        raise FlinkClusterError("job submission failed:\n" + "\n".join(tail))
    return match.group(1)


def job_detail(jid: str, jobmanager_url: str | None = None) -> dict:
    url = jobmanager_url or configured_jobmanager_url()
    return _get(f"{url}/jobs/{jid}")


def all_tasks_running(jid: str, jobmanager_url: str | None = None) -> bool:
    try:
        detail = job_detail(jid, jobmanager_url)
    except (urllib.error.URLError, OSError, ValueError):
        return False
    if detail.get("state") != "RUNNING":
        return False
    vertices = detail.get("vertices", [])
    return bool(vertices) and all(v.get("status") == "RUNNING" for v in vertices)


def wait_running(jid: str, timeout_s: float = 120.0, jobmanager_url: str | None = None) -> float:
    started = time.perf_counter()
    while time.perf_counter() - started < timeout_s:
        if all_tasks_running(jid, jobmanager_url):
            return time.perf_counter() - started
        time.sleep(1.0)
    raise FlinkClusterError(f"job {jid} did not reach RUNNING within {timeout_s:g}s")


@dataclass(frozen=True)
class CheckpointState:
    """What the JobManager says about one job's checkpoints."""

    completed: int
    failed: int
    in_progress: int
    restored: int
    latest_completed_id: int | None
    latest_completed_ack_ms: int | None
    latest_restored_id: int | None


def checkpoints(jid: str, jobmanager_url: str | None = None) -> CheckpointState:
    url = jobmanager_url or configured_jobmanager_url()
    body = _get(f"{url}/jobs/{jid}/checkpoints")
    counts = body.get("counts", {})
    latest = body.get("latest", {}) or {}
    completed = latest.get("completed") or {}
    restored = latest.get("restored") or {}
    return CheckpointState(
        completed=int(counts.get("completed", 0)),
        failed=int(counts.get("failed", 0)),
        in_progress=int(counts.get("in_progress", 0)),
        restored=int(counts.get("restored", 0)),
        latest_completed_id=completed.get("id"),
        latest_completed_ack_ms=completed.get("latest_ack_timestamp"),
        latest_restored_id=restored.get("id"),
    )


def taskmanagers(jobmanager_url: str | None = None) -> list[dict]:
    url = jobmanager_url or configured_jobmanager_url()
    return _get(f"{url}/taskmanagers").get("taskmanagers", [])


def _wait_for(condition, timeout_s: float, what: str) -> None:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        try:
            if condition():
                return
        except (urllib.error.URLError, OSError, ValueError):
            pass
        time.sleep(1.0)
    raise FlinkClusterError(f"timed out after {timeout_s:g}s waiting for {what}")


def _run_or_raise(command: list[str]) -> None:
    result = subprocess.run(command, capture_output=True, text=True, timeout=120)
    if result.returncode != 0:
        raise FlinkClusterError(f"{' '.join(command)} failed: {result.stderr.strip()}")


def fresh_taskmanager(
    *,
    slots: int,
    runtime: ContainerRuntime | None = None,
    timeout_s: float = 180.0,
    jobmanager_url: str | None = None,
) -> float:
    """Replace the TaskManager with a new process and wait until it offers `slots` slots.

    PyFlink's Beam runner leaks direct memory in the TaskManager with every cancelled job
    (its gRPC servers fail to close: "call already closed"). Measured on the pilot: the eighth
    consecutive job could not start its Python harness, the TaskManager died with
    "Cannot reserve ... direct buffer memory", and the job never processed a record. A new
    JVM per run removes the leak and gives every run the same starting state. The old
    TaskManager is stopped gracefully and the JobManager made to forget it first, so the
    next job cannot be scheduled onto slots that no longer exist. Returns seconds taken.
    """
    runtime = runtime or container_runtime()
    url = jobmanager_url or configured_jobmanager_url()
    started = time.perf_counter()
    _run_or_raise(runtime.stop_taskmanager())
    _wait_for(
        lambda: not taskmanagers(url),
        timeout_s,
        "the JobManager to drop the stopped TaskManager",
    )
    _run_or_raise(runtime.start_taskmanager())
    _wait_for(
        lambda: any(int(tm.get("freeSlots", 0)) >= slots for tm in taskmanagers(url)),
        timeout_s,
        f"a fresh TaskManager with {slots} free slots",
    )
    return time.perf_counter() - started


def cancel_job(jid: str, jobmanager_url: str | None = None) -> None:
    url = jobmanager_url or configured_jobmanager_url()
    request = urllib.request.Request(f"{url}/jobs/{jid}?mode=cancel", method="PATCH")
    try:
        with urllib.request.urlopen(request, timeout=10):
            pass
    except urllib.error.HTTPError as exc:
        # Already finished or already cancelled is the state we wanted.
        if exc.code not in (404, 409):
            raise FlinkClusterError(f"cancel {jid} failed: HTTP {exc.code}") from exc
