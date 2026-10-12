"""Driving the local Flink cluster: submit a job, read its checkpoints, cancel it.

Everything here goes through the JobManager's REST API or `flink` inside the JobManager
container, the same two surfaces an operator would use. It is deliberately thin: the job's
semantics live in `flink/scoring_job.py`, and this module only starts, watches and stops it.
"""

from __future__ import annotations

import json
import re
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass

DEFAULT_JOBMANAGER_URL = "http://localhost:8081"
DEFAULT_JOBMANAGER_CONTAINER = "vigil-flink-jm"
DEFAULT_TASKMANAGER_CONTAINER = "vigil-flink-tm"
JOB_PATH = "/opt/vigil/scoring_job.py"

_SUBMITTED = re.compile(r"JobID\s+([0-9a-f]{32})")


class FlinkClusterError(RuntimeError):
    """The cluster refused, or answered with something this module cannot interpret."""


def _get(url: str, timeout: float = 5.0) -> dict:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.loads(response.read())


def reachable(jobmanager_url: str = DEFAULT_JOBMANAGER_URL) -> bool:
    try:
        _get(f"{jobmanager_url}/overview", timeout=3.0)
        return True
    except (urllib.error.URLError, OSError, ValueError):
        return False


def jobs(jobmanager_url: str = DEFAULT_JOBMANAGER_URL) -> list[dict]:
    return _get(f"{jobmanager_url}/jobs/overview").get("jobs", [])


def running_jobs(jobmanager_url: str = DEFAULT_JOBMANAGER_URL) -> list[dict]:
    return [j for j in jobs(jobmanager_url) if j.get("state") in ("RUNNING", "RESTARTING")]


def submit_job(
    job_args: list[str],
    *,
    container: str = DEFAULT_JOBMANAGER_CONTAINER,
    job_path: str = JOB_PATH,
    timeout_s: float = 180.0,
) -> str:
    """Submit the scoring job detached and return its job id.

    Detached, because the caller is about to kill a TaskManager underneath it and a
    client attached to the job would die with it.
    """
    result = subprocess.run(
        ["docker", "exec", container, "flink", "run", "-d", "-py", job_path, *job_args],
        capture_output=True,
        text=True,
        timeout=timeout_s,
    )
    match = _SUBMITTED.search(result.stdout + result.stderr)
    if result.returncode != 0 or match is None:
        tail = (result.stdout + result.stderr).strip().splitlines()[-15:]
        raise FlinkClusterError("job submission failed:\n" + "\n".join(tail))
    return match.group(1)


def job_detail(jid: str, jobmanager_url: str = DEFAULT_JOBMANAGER_URL) -> dict:
    return _get(f"{jobmanager_url}/jobs/{jid}")


def all_tasks_running(jid: str, jobmanager_url: str = DEFAULT_JOBMANAGER_URL) -> bool:
    try:
        detail = job_detail(jid, jobmanager_url)
    except (urllib.error.URLError, OSError, ValueError):
        return False
    if detail.get("state") != "RUNNING":
        return False
    vertices = detail.get("vertices", [])
    return bool(vertices) and all(v.get("status") == "RUNNING" for v in vertices)


def wait_running(
    jid: str, timeout_s: float = 120.0, jobmanager_url: str = DEFAULT_JOBMANAGER_URL
) -> float:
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


def checkpoints(jid: str, jobmanager_url: str = DEFAULT_JOBMANAGER_URL) -> CheckpointState:
    body = _get(f"{jobmanager_url}/jobs/{jid}/checkpoints")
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


def taskmanagers(jobmanager_url: str = DEFAULT_JOBMANAGER_URL) -> list[dict]:
    return _get(f"{jobmanager_url}/taskmanagers").get("taskmanagers", [])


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


def fresh_taskmanager(
    *,
    slots: int,
    container: str = DEFAULT_TASKMANAGER_CONTAINER,
    timeout_s: float = 180.0,
    jobmanager_url: str = DEFAULT_JOBMANAGER_URL,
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
    started = time.perf_counter()
    for command in (["docker", "stop", "-t", "30", container], ["docker", "start", container]):
        if command[1] == "start":
            _wait_for(
                lambda: not taskmanagers(jobmanager_url),
                timeout_s,
                "the JobManager to drop the stopped TaskManager",
            )
        result = subprocess.run(command, capture_output=True, text=True, timeout=120)
        if result.returncode != 0:
            raise FlinkClusterError(f"{' '.join(command)} failed: {result.stderr.strip()}")
    _wait_for(
        lambda: any(int(tm.get("freeSlots", 0)) >= slots for tm in taskmanagers(jobmanager_url)),
        timeout_s,
        f"a fresh TaskManager with {slots} free slots",
    )
    return time.perf_counter() - started


def cancel_job(jid: str, jobmanager_url: str = DEFAULT_JOBMANAGER_URL) -> None:
    request = urllib.request.Request(f"{jobmanager_url}/jobs/{jid}?mode=cancel", method="PATCH")
    try:
        with urllib.request.urlopen(request, timeout=10):
            pass
    except urllib.error.HTTPError as exc:
        # Already finished or already cancelled is the state we wanted.
        if exc.code not in (404, 409):
            raise FlinkClusterError(f"cancel {jid} failed: HTTP {exc.code}") from exc
