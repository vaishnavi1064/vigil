"""Experiment matrices: one YAML file expands into Stage-1 conditions and Stage-2 tasks.

    name: pilot
    seed: 20261011
    repeats: 5
    references: per_repeat         # or first_repeat: one clean reference per selection
    data:                          # named data selections (vigil.pifa.datasets.DataSelection)
      u10: {dataset: tsb-ad-u, split: tuning, series: [...], max_points: 6000}
    faults:                        # named fault sets
      clean: []
      dup:                         # a template with rates expands into dup1, dup5, ...
        template: {type: duplicate, gap: {kind: uniform, min_ms: 0, max_ms: 20000}}
        rates: [0.01, 0.05]
      crash-alo:                   # a set may pin pipeline settings it only makes sense with
        faults: [{type: pipeline_crash, trace: <path>, crashes_per_hour: 2}]
        pipeline: {delivery_mode: at_least_once}
    pipeline: {late_policy: drop, speedup: 20}      # defaults for every condition
    grid:                          # each block is a cartesian product of its lists
      - {data: [u10], faults: [clean, dup], delivery_mode: [exactly_once, at_least_once]}
    score:
      detectors: [zscore, zscore-point]
      mitigations: [none, gate, {name: dedup-ttl, params: {ttl_ms: 60000}}]
      shards: 1
    analyze: {grid: default, floor: u10-clean-eo}

A condition's name joins the data key, the fault label and the value of every pipeline
setting its block varies (`u10-dup5-alo`), and must be unique across the matrix. Repeats share
one fault plan unless `vary_plan` (ADR-065).

Stage-2 tasks are detector x mitigation x shard, numbered detector-major, so one SLURM array
index names exactly one task; a task scores every run of the matrix, references included,
taking every `shards`-th series of each run.

`mitigations` is either one list for every detector, or lists keyed by input level, each
detector taking its own (ADR-083): a mitigation that only makes sense at one level, or that is
identical to `none` at another, is then neither scored nor tested there.

    mitigations:
      aggregate: &window [none, reader-windows, gate, caas]
      sequence: *window
      raw: [none, gate, point-reorder, caas]
"""

from __future__ import annotations

import itertools
import json
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from vigil.delivery import DeliveryMode
from vigil.pifa.stage1 import Condition, reference_of

PIPELINE_AXES = (
    "delivery_mode",
    "late_policy",
    "allowed_lateness_ms",
    "speedup",
    "checkpoint_interval_ms",
    "time_scaled",
)
_TOP_LEVEL = {
    "name",
    "seed",
    "repeats",
    "references",
    "vary_plan",
    "data",
    "faults",
    "pipeline",
    "grid",
    "score",
    "analyze",
    "sweep",
}
_MODE_LABEL = {DeliveryMode.EXACTLY_ONCE.value: "eo", DeliveryMode.AT_LEAST_ONCE.value: "alo"}


def _pct(rate: float) -> str:
    return f"{rate * 100:g}"


def _axis_label(key: str, value) -> str:
    if key == "delivery_mode":
        return _MODE_LABEL[value]
    if key == "late_policy":
        return str(value)
    if key == "speedup":
        return f"{float(value):g}x"
    return f"{key.replace('_', '')}{value}"


@dataclass(frozen=True)
class FaultSet:
    label: str
    faults: list[dict]
    pipeline: dict = field(default_factory=dict)


def expand_fault_sets(spec: dict) -> dict[str, list[FaultSet]]:
    """Each named set becomes one or more labelled sets: a template with `rates` (or
    `crashes_per_hour`) becomes one per value, labelled with the value."""
    out: dict[str, list[FaultSet]] = {}
    for key, entry in spec.items():
        if isinstance(entry, list):
            out[key] = [FaultSet(key, entry)]
            continue
        unknown = set(entry) - {"template", "rates", "crashes_per_hour", "faults", "pipeline"}
        if unknown:
            raise ValueError(f"fault set {key!r}: unknown keys {sorted(unknown)}")
        pipeline = entry.get("pipeline") or {}
        if "faults" in entry:
            out[key] = [FaultSet(key, entry["faults"], pipeline)]
        elif "rates" in entry:
            out[key] = [
                FaultSet(f"{key}{_pct(r)}", [{**entry["template"], "rate": r}], pipeline)
                for r in entry["rates"]
            ]
        elif "crashes_per_hour" in entry:
            out[key] = [
                FaultSet(f"{key}{c:g}ph", [{**entry["template"], "crashes_per_hour": c}], pipeline)
                for c in entry["crashes_per_hour"]
            ]
        else:
            raise ValueError(f"fault set {key!r} needs `faults`, or a template with values")
    return out


@dataclass(frozen=True)
class ScoreTask:
    index: int
    detector: str
    mitigation: str
    params: dict
    shard: int
    shards: int

    @property
    def label(self) -> str:
        suffix = f"-{json.dumps(self.params, sort_keys=True)}" if self.params else ""
        return f"{self.detector}/{self.mitigation}{suffix} shard {self.shard}/{self.shards}"


@dataclass
class Matrix:
    name: str
    seed: int
    repeats: int
    references: str
    conditions: list[Condition]  # repeat 0 of each; `runs()` expands repeats
    score: dict
    analyze: dict
    source: Path | None = None
    # ADR-071's one-at-a-time CAAS sweep, read by `analyze` under `grid: sensitivity`.
    sweep: dict | None = None

    @property
    def results_name(self) -> str:
        """The results directory. A sweep that reuses another matrix's runs carries that
        matrix's name, so `analyze.out` keeps it from overwriting that matrix's results."""
        return self.analyze.get("out") or self.name

    def runs(self) -> list[Condition]:
        """Every Stage-1 run in execution order: per repeat, references first (a derived
        condition needs its reference), then replayed conditions, then derived ones."""
        out: list[Condition] = []
        seen: set[str] = set()
        for repeat in range(self.repeats):
            batch = [Condition(**{**c.__dict__, "repeat": repeat}) for c in self.conditions]
            if self.references == "per_repeat" or repeat == 0:
                for c in batch:
                    ref = reference_of(c)
                    if ref.run_id not in seen:
                        seen.add(ref.run_id)
                        out.append(ref)
            out += [c for c in batch if not c.is_derived()]
            out += [c for c in batch if c.is_derived()]
        return out

    def mitigations_for(self, detector: str) -> list:
        spec = self.score.get("mitigations", [])
        if isinstance(spec, list):
            return spec
        from vigil.pifa.inputs import InputLevel
        from vigil.pifa.scoring.detectors import build_detector

        levels = {level.value for level in InputLevel}
        unknown = set(spec) - levels
        if unknown:
            raise ValueError(
                f"score.mitigations keys must be input levels {sorted(levels)}, "
                f"not {sorted(unknown)}"
            )
        level = build_detector(detector).level.value  # building one loads no model
        if level not in spec:
            raise ValueError(
                f"score.mitigations has no list for {detector}'s input level {level!r}"
            )
        return spec[level]

    def score_tasks(self) -> list[ScoreTask]:
        shards = int(self.score.get("shards", 1))
        tasks = []
        for detector in self.score.get("detectors", []):
            for m in self.mitigations_for(detector):
                name, params = (m, {}) if isinstance(m, str) else (m["name"], m.get("params", {}))
                for shard in range(shards):
                    tasks.append(ScoreTask(len(tasks), detector, name, params, shard, shards))
        return tasks


def array_ranges(indices: list[int]) -> str:
    """Task indices as a SLURM `--array` spec: `[0, 1, 2, 5]` is `0-2,5`."""
    parts: list[str] = []
    ordered = sorted(set(indices))
    start = prev = None
    for i in ordered + [None]:
        if start is not None and i == prev + 1:
            prev = i
            continue
        if start is not None:
            parts.append(str(start) if start == prev else f"{start}-{prev}")
        start = prev = i
    return ",".join(parts)


def run_is_done(run_dir: Path, condition: Condition) -> bool:
    """Whether a run directory holds a finished run of this condition, so resuming skips it.

    Not done: no `run_meta.json`, one that cannot be read, or one recording zero delivered
    readings -- an empty capture is a broken cluster, never a result (ADR-075). A finished run
    of a *different* config is refused rather than overwritten.
    """
    from vigil.pifa.run_meta import config_hash

    meta_path = run_dir / "run_meta.json"
    if not meta_path.exists():
        return False
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if meta.get("config_hash") != config_hash(condition.as_config()):
        raise ValueError(
            f"{run_dir} was made from a different config than the matrix now says; "
            "move it aside or restore the config -- it is not overwritten silently"
        )
    return int((meta.get("export") or {}).get("readings_delivered") or 0) > 0


def load_matrix(path: Path) -> Matrix:
    spec = yaml.safe_load(path.read_text(encoding="utf-8"))
    matrix = build_matrix(spec)
    matrix.source = path
    return matrix


def build_matrix(spec: dict) -> Matrix:
    unknown = set(spec) - _TOP_LEVEL
    if unknown:
        raise ValueError(f"unknown matrix keys {sorted(unknown)}")
    references = spec.get("references", "per_repeat")
    if references not in ("per_repeat", "first_repeat"):
        raise ValueError(f"references must be per_repeat or first_repeat, not {references!r}")
    data = spec["data"]
    fault_sets = expand_fault_sets(spec.get("faults") or {"clean": []})
    defaults = spec.get("pipeline") or {}
    conditions: dict[str, Condition] = {}
    for block in spec["grid"]:
        unknown = set(block) - {"data", "faults"} - set(PIPELINE_AXES)
        if unknown:
            raise ValueError(f"grid block {block}: unknown keys {sorted(unknown)}")
        axes = [k for k in PIPELINE_AXES if k in block]
        for data_key, fault_key, *values in itertools.product(
            block["data"], block["faults"], *(block[k] for k in axes)
        ):
            if data_key not in data:
                raise ValueError(f"grid names data {data_key!r}, which is not defined")
            if fault_key not in fault_sets:
                raise ValueError(f"grid names fault set {fault_key!r}, which is not defined")
            for fs in fault_sets[fault_key]:
                pipeline = {**defaults, **dict(zip(axes, values, strict=True)), **fs.pipeline}
                name = "-".join(
                    [data_key, fs.label]
                    + [_axis_label(k, v) for k, v in zip(axes, values, strict=True)]
                )
                condition = Condition(
                    name=name,
                    data=data[data_key],
                    faults=fs.faults,
                    pipeline=pipeline,
                    seed=int(spec.get("seed", 0)),
                    vary_plan=bool(spec.get("vary_plan", False)),
                )
                _check_crash_mode(condition)
                if name in conditions and conditions[name].as_config() != condition.as_config():
                    raise ValueError(f"two grid cells are both named {name!r}")
                conditions[name] = condition
    analyze = spec.get("analyze") or {}
    out = analyze.get("out")
    if out is not None and (not isinstance(out, str) or not out or "/" in out or "\\" in out):
        raise ValueError(f"analyze.out names a directory under results/, not {out!r}")
    sweep = spec.get("sweep")
    if sweep is not None:
        from vigil.caas.sweeps import sensitivity_grid

        sensitivity_grid(sweep)  # an unknown CAAS setting fails here, not after scoring
    if analyze.get("grid") == "sensitivity" and not sweep:
        raise ValueError("analyze.grid is sensitivity, but the matrix has no sweep")
    return Matrix(
        name=spec["name"],
        seed=int(spec.get("seed", 0)),
        repeats=int(spec.get("repeats", 1)),
        references=references,
        conditions=list(conditions.values()),
        score=spec.get("score") or {},
        analyze=analyze,
        sweep=sweep,
    )


def _check_crash_mode(condition: Condition) -> None:
    """A derived crash takes its delivery mode from the trace, so a condition that says
    otherwise would be mislabelled in every table downstream."""
    for f in condition.faults:
        if f.get("type") != "pipeline_crash":
            continue
        trace_mode = json.loads(Path(f["trace"]).read_text(encoding="utf-8"))["delivery_mode"]
        said = condition.pipeline.get("delivery_mode", DeliveryMode.EXACTLY_ONCE.value)
        if said != trace_mode:
            raise ValueError(
                f"{condition.name}: trace {f['trace']} was recorded under {trace_mode}, but the "
                f"condition says {said}; pin delivery_mode in the fault set's `pipeline`"
            )
