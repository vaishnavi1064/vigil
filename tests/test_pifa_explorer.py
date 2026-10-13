"""Stage 2 on Explorer without Explorer (ADR-078): the sync script's single-session push and
pull through a stand-in ssh that runs the remote half locally, the submission script against
stand-in `module`, `conda` and `sbatch`, and the rules every SLURM file must keep."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import uuid
from pathlib import Path

import pytest
import yaml

from vigil.pifa.matrix import load_matrix
from vigil.pifa.run_meta import config_hash

REPO = Path(__file__).resolve().parents[1]
PIFA = REPO / "experiments" / "pifa"
SLURM = PIFA / "slurm"
SYNC = PIFA / "sync_to_explorer.sh"
VENV_BIN = REPO / ".venv" / ("Scripts" if os.name == "nt" else "bin")


def find_bash() -> str | None:
    if os.name != "nt":
        return shutil.which("bash")
    # Git's bash, found from wherever git is installed -- not the WSL launchers in System32 or
    # WindowsApps, which would see a different filesystem.
    git = shutil.which("git")
    for parent in Path(git).resolve().parents if git else ():
        for candidate in (parent / "bin" / "bash.exe", parent / "usr" / "bin" / "bash.exe"):
            if candidate.exists():
                return str(candidate)
    return None


BASH = find_bash()
needs_bash = pytest.mark.skipif(BASH is None, reason="no bash to run the scripts with")


def bash(script: Path | str, *args: str, env: dict | None = None, check=False):
    return subprocess.run(
        [BASH, Path(script).as_posix(), *args],
        capture_output=True,
        text=True,
        env={**os.environ, **(env or {})},
        timeout=300,
        check=check,
    )


def posix(p: Path) -> str:
    return p.as_posix()


@pytest.fixture
def matrix(tmp_path):
    """A one-repeat copy of the pilot under a unique name, with a finished-looking run for
    every Stage-1 condition, in the repo's (git-ignored) runs directory for the test only."""
    spec = yaml.safe_load((PIFA / "configs" / "pilot.yaml").read_text(encoding="utf-8"))
    spec["name"] = f"explorer-test-{uuid.uuid4().hex[:8]}"
    spec["repeats"] = 1
    config = tmp_path / "matrix.yaml"
    config.write_text(yaml.safe_dump(spec), encoding="utf-8")
    m = load_matrix(config)
    runs = PIFA / "runs" / m.name
    for c in m.runs():
        run = runs / c.run_id
        run.mkdir(parents=True)
        (run / "run_meta.json").write_text(
            f'{{"config_hash": "{config_hash(c.as_config())}", '
            f'"export": {{"readings_delivered": 10}}}}',
            encoding="utf-8",
        )
        (run / "stream.parquet").write_bytes(b"stand-in")
    yield config, m
    for d in (runs, PIFA / "scores" / m.name, PIFA / "scores" / "_logs" / m.name):
        shutil.rmtree(d, ignore_errors=True)
    for d in (PIFA / "scores" / "_logs", PIFA / "scores"):  # only if the test made them
        if d.exists() and not any(d.iterdir()):
            d.rmdir()


def git_works() -> bool:
    return (
        subprocess.run(
            ["git", "-C", str(REPO), "rev-parse", "HEAD"], capture_output=True
        ).returncode
        == 0
    )


@pytest.fixture
def explorer(tmp_path):
    """A stand-in Explorer: a home and a scratch root in tmp, and an ssh that runs the remote
    command there with /scratch/ pointed at it."""
    root = tmp_path / "explorer"
    (root / "home").mkdir(parents=True)
    fake_ssh = tmp_path / "fake_ssh.sh"
    fake_ssh.write_text(
        "#!/usr/bin/env bash\n"
        'echo "$1" >> "$FAKE_ROOT/connections"\n'
        "cmd=${2//\\/scratch\\//$FAKE_ROOT/scratch/}\n"
        'HOME=$FAKE_ROOT/home USER=tester exec bash -c "$cmd"\n',
        encoding="utf-8",
        newline="\n",
    )
    env = {
        "FAKE_ROOT": posix(root),
        "EXPLORER_SSH": f"{Path(BASH).as_posix()} {posix(fake_ssh)}" if BASH else "",
        "EXPLORER_HOST": "login.example",
        "EXPLORER_USER": "tester",
        "EXPLORER_CPU_PARTITION": "short",
    }
    return root, env


@needs_bash
@pytest.mark.parametrize("blank", ["EXPLORER_HOST", "EXPLORER_USER", "EXPLORER_CPU_PARTITION"])
def test_a_blank_explorer_setting_stops_the_sync_before_anything_is_sent(explorer, matrix, blank):
    root, env = explorer
    config, _ = matrix
    result = bash(SYNC, "push", posix(config), "--allow-dirty", env={**env, blank: ""})
    assert result.returncode == 2
    assert f"{blank} is not set" in result.stderr
    assert not (root / "connections").exists()


@needs_bash
def test_the_sync_refuses_an_unknown_step_or_option(explorer, matrix):
    _, env = explorer
    config, _ = matrix
    assert bash(SYNC, "deploy", posix(config), env=env).returncode == 2
    assert bash(SYNC, "pull", posix(config), "--allow-dirty", env=env).returncode == 2


@needs_bash
@pytest.mark.skipif(not git_works(), reason="git cannot read this repository here")
def test_push_and_pull_each_use_one_session_and_touch_only_what_they_own(explorer, matrix):
    root, env = explorer
    config, m = matrix
    head = subprocess.run(
        ["git", "-C", str(REPO), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    pushed = bash(SYNC, "push", posix(config), "--allow-dirty", env=env)
    assert pushed.returncode == 0, pushed.stderr
    code = root / "home" / "vigil-pifa-code"
    data = root / "scratch" / "tester" / "vigil-pifa"
    assert (code / "COMMIT").read_text() == head
    assert (code / "explorer.env").read_text() == "EXPLORER_CPU_PARTITION=short"
    assert (code / "experiments" / "pifa" / "run_matrix.py").exists()
    assert sorted(p.name for p in (data / "runs" / m.name).iterdir()) == sorted(
        c.run_id for c in m.runs()
    )
    assert (root / "connections").read_text().splitlines() == ["tester@login.example"]

    # A second push keeps the previous tree, replaces runs, and leaves scores alone.
    scored = data / "scores" / m.name / "unit.done.json"
    scored.write_text("{}")
    (code / "marker").write_text("old tree")
    assert bash(SYNC, "push", posix(config), "--allow-dirty", env=env).returncode == 0
    assert (root / "home" / "vigil-pifa-code.prev" / "marker").exists()
    assert not (code / "marker").exists()
    assert scored.exists()

    (data / "scores" / "_logs" / m.name / "task-1.out").write_text("log")
    pulled = bash(SYNC, "pull", posix(config), env=env)
    assert pulled.returncode == 0, pulled.stderr
    assert (PIFA / "scores" / m.name / "unit.done.json").exists()
    assert (PIFA / "scores" / "_logs" / m.name / "task-1.out").read_text() == "log"
    assert len((root / "connections").read_text().splitlines()) == 3


@pytest.fixture
def login_node(tmp_path, matrix):
    """A pushed tree and scratch on a stand-in login node, with `module`, `conda` and `sbatch`
    that record what they were asked. The scripts under test are copied with /scratch/ moved
    into tmp; nothing else in them changes."""
    config, m = matrix
    root = tmp_path / "login"
    home, scratch = root / "home", root / "scratch"
    code = home / "vigil-pifa-code"
    (code / "experiments" / "pifa" / "slurm").mkdir(parents=True)
    (code / "experiments" / "pifa" / "configs").mkdir(parents=True)
    (code / "COMMIT").write_text("c" * 40)
    (code / "explorer.env").write_text("EXPLORER_CPU_PARTITION=short")
    shutil.copy(PIFA / "run_matrix.py", code / "experiments" / "pifa" / "run_matrix.py")
    shutil.copytree(PIFA / "traces", code / "experiments" / "pifa" / "traces")
    shutil.copy(config, code / "experiments" / "pifa" / "configs" / "m.yaml")
    data = scratch / "tester" / "vigil-pifa"
    shutil.copytree(PIFA / "runs" / m.name, data / "runs" / m.name)
    for name in ("submit_score.sh", "score.sbatch"):
        text = (SLURM / name).read_text(encoding="utf-8").replace("/scratch/", f"{posix(scratch)}/")
        (code / "experiments" / "pifa" / "slurm" / name).write_text(text, newline="\n")
    bin_ = root / "bin"
    bin_.mkdir()
    conda_base = root / "conda"
    (conda_base / "etc" / "profile.d").mkdir(parents=True)
    (conda_base / "etc" / "profile.d" / "conda.sh").write_text(
        'conda() { echo "conda $*" >> "$FAKE_LOG"; }\n', newline="\n"
    )
    stubs = {
        "module": 'echo "module $*" >> "$FAKE_LOG"\n',
        "conda": f'echo "{posix(conda_base)}"\n',
        "sbatch": 'echo "sbatch $*" >> "$FAKE_LOG"; echo $((RANDOM + 1000))\n',
    }
    for name, body in stubs.items():
        stub = bin_ / name
        stub.write_text("#!/usr/bin/env bash\n" + body, newline="\n")
        stub.chmod(0o755)
    log = root / "calls.log"
    env = {
        "HOME": posix(home),
        "USER": "tester",
        "FAKE_LOG": posix(log),
        "PATH": os.pathsep.join([str(bin_), str(VENV_BIN), os.environ["PATH"]]),
    }
    return code / "experiments" / "pifa" / "slurm" / "submit_score.sh", env, log, data, m


def sbatch_calls(log: Path) -> list[str]:
    return [line for line in log.read_text().splitlines() if line.startswith("sbatch ")]


@needs_bash
def test_the_pilot_submits_one_cpu_array_per_detector_with_explicit_limits(login_node):
    script, env, log, data, m = login_node
    result = bash(script, "experiments/pifa/configs/m.yaml", env=env)
    assert result.returncode == 0, result.stderr
    calls = log.read_text().splitlines()
    assert calls[0] == "module load anaconda3/2024.06"
    # Git Bash rewrites HOME into /c/... form, so compare the end of the path.
    activations = [c for c in calls if c.startswith("conda activate ")]
    assert activations and all(c.endswith("/home/vigilbench") for c in activations)
    submitted = sbatch_calls(log)
    assert len(submitted) == 3
    by_detector = {
        re.search(r"--job-name=vigil-pifa-score-(\S+)", c).group(1): c for c in submitted
    }
    assert set(by_detector) == {"zscore", "zscore-point", "chronos-bolt-tiny"}
    for call in by_detector.values():
        assert "--partition=short" in call and "--gres" not in call
        assert re.search(r"--time=\d\d:\d\d:\d\d", call)
        assert f"--output={posix(data)}/scores/_logs/{m.name}/%x-%A_%a.out" in call
        assert call.endswith(
            "experiments/pifa/slurm/score.sbatch experiments/pifa/configs/m.yaml cpu"
        )
    assert "--array=0-6" in by_detector["zscore"]
    assert "--array=14-20" in by_detector["chronos-bolt-tiny"]
    assert "--cpus-per-task=8" in by_detector["chronos-bolt-tiny"]


@needs_bash
def test_gpu_moves_only_the_sequence_detectors_to_a_v100(login_node):
    script, env, log, _, _ = login_node
    assert bash(script, "experiments/pifa/configs/m.yaml", "--gpu", env=env).returncode == 0
    by_detector = {
        re.search(r"--job-name=vigil-pifa-score-(\S+)", c).group(1): c for c in sbatch_calls(log)
    }
    gpu = by_detector["chronos-bolt-tiny"]
    assert "--partition=gpu " in gpu and "--gres=gpu:v100-sxm2:1" in gpu and gpu.endswith(" cuda")
    for detector in ("zscore", "zscore-point"):
        assert "--partition=short" in by_detector[detector] and by_detector[detector].endswith(
            " cpu"
        )


@needs_bash
def test_nothing_is_submitted_while_a_stage_one_run_is_missing(login_node):
    script, env, log, data, m = login_node
    shutil.rmtree(next((data / "runs" / m.name).iterdir()))
    result = bash(script, "experiments/pifa/configs/m.yaml", env=env)
    assert result.returncode != 0
    assert "Stage-1 runs missing" in result.stderr
    assert sbatch_calls(log) == []


SBATCH_FILES = sorted(SLURM.glob("*.sbatch"))
SHELL_FILES = [*SBATCH_FILES, SLURM / "submit_score.sh", SYNC]


@pytest.mark.parametrize("path", SHELL_FILES, ids=lambda p: p.name)
def test_every_script_has_unix_line_endings_and_parses(path):
    raw = path.read_bytes()
    assert b"\r\n" not in raw  # bash on Explorer stops at the first CR
    if BASH is not None:
        assert subprocess.run([BASH, "-n", path.as_posix()], capture_output=True).returncode == 0


@pytest.mark.parametrize("path", [*SBATCH_FILES, SLURM / "submit_score.sh"], ids=lambda p: p.name)
def test_every_slurm_script_starts_from_the_anaconda_module_and_leaves_vigilrun_alone(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    commands = [ln for ln in lines if ln.strip() and not ln.lstrip().startswith("#")]
    assert commands[:2] == [
        "module load anaconda3/2024.06",
        'source "$(conda info --base)/etc/profile.d/conda.sh"',
    ]
    assert not [ln for ln in commands if "vigilrun" in ln]
    assert not [ln for ln in commands if re.search(r"\b(srun|salloc)\b", ln)]


@pytest.mark.parametrize("path", SBATCH_FILES, ids=lambda p: p.name)
def test_every_batch_file_sets_an_explicit_wall_time_and_log_path(path):
    header = [
        ln for ln in path.read_text(encoding="utf-8").splitlines() if ln.startswith("#SBATCH")
    ]
    assert any(re.fullmatch(r"#SBATCH --time=\d\d:\d\d:\d\d", ln) for ln in header)
    assert any(ln.startswith("#SBATCH --output=/scratch/%u/vigil-pifa/") for ln in header)


def test_the_fp16_check_runs_on_a_v100_in_gpu_short_within_its_limit():
    header = (SLURM / "check_fp16.sbatch").read_text(encoding="utf-8")
    assert "#SBATCH --partition=gpu-short" in header
    assert "#SBATCH --gres=gpu:v100-sxm2:1" in header
    hours, minutes, _ = re.search(r"--time=(\d\d):(\d\d):(\d\d)", header).groups()
    assert int(hours) * 60 + int(minutes) <= 120
