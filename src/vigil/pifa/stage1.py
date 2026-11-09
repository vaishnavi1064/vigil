"""Stage 1: one condition in, one exported run directory out.

A condition is a data selection, a list of faults, a pipeline configuration, a seed and a
repeat number. Running it replays the clean stream with the faults through the real
pipeline (`vigil.pifa.pipeline_run`), computes the pipeline-state signals over what was
delivered (`vigil.pifa.signals`), and writes the export (`vigil.pifa.export`) plus
`run_meta.json`.

Every data selection also gets a **clean reference run** -- exactly-once, no faults, the same
late policy and replay speed -- which is what pipeline-induced errors are measured against
and what detector thresholds are calibrated on. A `pipeline_crash` condition is not replayed
at all: it is derived from that reference run by applying a recorded crash to what the
reader received (ADR-060, `traces.apply_pipeline_crash`).

Each run anchors event time at its own start (`t0_ms` in `run_meta.json`), because Kafka
judges retention on record timestamps; runs are compared on offsets from their `t0_ms`.

Fault config, one entry per fault, applied in order:

    - {type: duplicate, rate: 0.05, gap: {kind: uniform, min_ms: 0, max_ms: 20000}}
    - {type: late, rate: 0.05, delay: {kind: pareto, scale_ms: 6000, shape: 1.5, min_ms: 6000}}
    - {type: stall, rate: 0.05, duration_ms: 60000, scope: source}
    - {type: source_lag, rate: 0.25, lag: {kind: fixed, scale_ms: 45000}}
    - {type: upstream_crash, trace: <path>, crashes_per_hour: 2}
    - {type: pipeline_crash, trace: <path>, crashes_per_hour: 2}
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from vigil.delivery import DeliveryMode
from vigil.pifa.datasets import anchor_now
from vigil.pifa.delays import DelayDistribution
from vigil.pifa.export import write_stream, write_windows_with_signals
from vigil.pifa.injectors import (
    DuplicateInjector,
    FaultInjector,
    InjectionResult,
    LateInjector,
    SourceLagInjector,
    StallInjector,
    balanced_partitions,
    clean_schedule,
    inject,
)
from vigil.pifa.inputs import read_windows, write_windows
from vigil.pifa.observe import read_observations, write_observations
from vigil.pifa.replay import write_ground_truth
from vigil.pifa.run_meta import collect, config_hash, git_state, now_iso, write
from vigil.pifa.signals import compute_signals
from vigil.pifa.streams import clean_stream, write_stream_tables
from vigil.pifa.traces import FaultTrace, UpstreamCrashInjector, apply_pipeline_crash

if TYPE_CHECKING:
    from vigil.pifa.pipeline_run import PipelineRunConfig

SLIDE_MS = 10_000


@dataclass
class Condition:
    name: str
    data: dict
    faults: list[dict] = field(default_factory=list)
    pipeline: dict = field(default_factory=dict)
    seed: int = 0
    repeat: int = 0
    # By default repeats share one fault plan and differ only in the pipeline's own
    # scheduling, which is the spread B-11 asks to be measured. With `vary_plan` each repeat
    # also draws a fresh plan, adding the injector's sampling to the spread.
    vary_plan: bool = False

    @property
    def run_id(self) -> str:
        return f"{self.name}-r{self.repeat}"

    @property
    def run_seed(self) -> int:
        return self.seed + self.repeat if self.vary_plan else self.seed

    def as_config(self) -> dict:
        return {
            "name": self.name,
            "data": self.data,
            "faults": self.faults,
            "pipeline": self.pipeline,
            "seed": self.seed,
            "repeat": self.repeat,
            "vary_plan": self.vary_plan,
        }

    def is_derived(self) -> bool:
        return any(f.get("type") == "pipeline_crash" for f in self.faults)


def reference_of(condition: Condition) -> Condition:
    """The clean reference for a condition's data selection: exactly-once, no faults, the
    same late policy and speed. Named by the data selection, so every condition on the same
    data shares one reference per repeat."""
    pipeline = {
        k: v for k, v in condition.pipeline.items() if k not in ("delivery_mode", "kills_at_s")
    }
    pipeline["delivery_mode"] = DeliveryMode.EXACTLY_ONCE.value
    data_key = config_hash({"data": condition.data, "pipeline": pipeline})[:10]
    return Condition(
        name=f"reference-{data_key}",
        data=condition.data,
        faults=[],
        pipeline=pipeline,
        seed=condition.seed,
        repeat=condition.repeat,
        vary_plan=condition.vary_plan,
    )


def build_injectors(
    faults: list[dict], *, partitions: int, channels: list[str]
) -> list[FaultInjector]:
    placement = balanced_partitions(channels, partitions)
    out: list[FaultInjector] = []
    for f in faults:
        kind = f.get("type")
        if kind == "duplicate":
            gap = DelayDistribution.from_config(f.get("gap", {"kind": "fixed", "scale_ms": 0}))
            out.append(DuplicateInjector(rate=float(f["rate"]), gap=gap))
        elif kind == "late":
            out.append(
                LateInjector(rate=float(f["rate"]), delay=DelayDistribution.from_config(f["delay"]))
            )
        elif kind == "stall":
            out.append(
                StallInjector(
                    duration_ms=int(f["duration_ms"]),
                    rate=float(f.get("rate", 0.0)),
                    scope=f.get("scope", "source"),
                    partitions=partitions,
                    partition_map=placement,
                )
            )
        elif kind == "source_lag":
            out.append(
                SourceLagInjector(
                    lag=DelayDistribution.from_config(f["lag"]),
                    rate=float(f.get("rate", 0.0)),
                    sources=f.get("sources"),
                )
            )
        elif kind == "upstream_crash":
            out.append(
                UpstreamCrashInjector(
                    FaultTrace.load(Path(f["trace"])),
                    crashes_per_hour=float(f.get("crashes_per_hour", 0.0)),
                )
            )
        elif kind == "pipeline_crash":
            continue  # derived from the reference run, not injected
        else:
            raise ValueError(f"unknown fault type {kind!r}")
    return out


def _pipeline_config(condition: Condition) -> PipelineRunConfig:
    # Imported here, not at the top: the pipeline modules need the Kafka client, and Stage 2
    # imports this module on Explorer for its condition and reference logic only.
    from vigil.pifa.pipeline_run import PipelineRunConfig

    p = dict(condition.pipeline)
    return PipelineRunConfig(
        run_id=condition.run_id,
        delivery_mode=DeliveryMode(p.get("delivery_mode", "exactly_once")),
        late_policy=p.get("late_policy", "drop"),
        allowed_lateness_ms=int(p.get("allowed_lateness_ms", 30_000)),
        speedup=float(p.get("speedup", 20.0)),
        checkpoint_interval_ms=int(p.get("checkpoint_interval_ms", 10_000)),
        kills_at_virtual_ms=[int(s * 1000) for s in p.get("kills_at_s", [])],
        time_scaled=bool(p.get("time_scaled", True)),
    )


def export_run(run_dir: Path, *, sources: dict[str, str], delivery_mode: str) -> dict:
    """Signals over the delivered streams, and the two detector-side Parquet files."""
    observations = read_observations(run_dir / "observed.parquet")
    windows = read_windows(run_dir / "windows.parquet")
    reading_signals, window_signals = compute_signals(observations, windows)
    write_stream(
        run_dir / "stream.parquet",
        observations,
        reading_signals,
        sources=sources,
        delivery_mode=delivery_mode,
        slide_ms=SLIDE_MS,
    )
    write_windows_with_signals(
        run_dir / "windows.parquet",
        windows,
        window_signals,
        sources=sources,
        delivery_mode=delivery_mode,
    )
    incomplete = sum(1 for s in window_signals if s.completeness < 1.0)
    return {
        "readings_delivered": len(observations),
        "windows_fired": len(windows),
        "windows_incomplete": incomplete,
        "duplicate_suspect_readings": sum(s.duplicate_suspect for s in reading_signals),
        "readings_in_recovery": sum(s.recovery_in_progress for s in reading_signals),
    }


def run_condition(condition: Condition, *, out_root: Path, bootstrap: str, partitions: int) -> Path:
    if condition.is_derived():
        return derive_pipeline_crash(condition, out_root=out_root)
    started = now_iso()
    git = git_state()
    run_dir = out_root / condition.run_id
    t0 = anchor_now()
    stream = clean_stream(condition.data, t0_ms=t0)
    write_stream_tables(stream, run_dir)
    channels = sorted({r.channel for r in stream.readings})
    injectors = build_injectors(condition.faults, partitions=partitions, channels=channels)
    result = inject(
        clean_schedule(stream.readings, stream.sources.get), injectors, seed=condition.run_seed
    )
    write_ground_truth(result, run_dir)
    from vigil.pifa.pipeline_run import run_through_pipeline

    config = _pipeline_config(condition)
    run, _ = run_through_pipeline(
        result.schedule, config, bootstrap=bootstrap, partitions=partitions, out_dir=run_dir
    )
    summary = export_run(run_dir, sources=stream.sources, delivery_mode=run.delivery_mode)
    write(
        run_dir / "run_meta.json",
        collect(
            condition.as_config(),
            seed=condition.run_seed,
            started=started,
            git=git,
            extra={
                "run_id": condition.run_id,
                "t0_ms": t0,
                "interval_ms": stream.interval_ms,
                "speedup": config.speedup,
                "effective_processing_time": config.processing_time_settings(),
                "stream_notes": stream.notes,
                "pipeline_notes": run.notes,
                "export": summary,
                "faults_injected": len(result.faults),
            },
        ),
    )
    return run_dir


def derive_pipeline_crash(condition: Condition, *, out_root: Path) -> Path:
    """A pipeline crash replayed onto the reference run's delivered streams."""
    started = now_iso()
    reference = reference_of(condition)
    ref_dir = out_root / reference.run_id
    if not (ref_dir / "observed.parquet").exists():
        raise FileNotFoundError(
            f"{condition.run_id} is derived from {reference.run_id}, which has not been run"
        )
    spec = next(f for f in condition.faults if f.get("type") == "pipeline_crash")
    trace = FaultTrace.load(Path(spec["trace"]))
    ref_meta = json.loads((ref_dir / "run_meta.json").read_text(encoding="utf-8"))
    crashed = apply_pipeline_crash(
        read_observations(ref_dir / "observed.parquet"),
        read_windows(ref_dir / "windows.parquet"),
        trace,
        speedup=float(ref_meta["speedup"]),
        crashes_per_hour=float(spec.get("crashes_per_hour", 0.0)),
        seed=condition.run_seed,
    )
    run_dir = out_root / condition.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    for name in ("labels.parquet", "series.parquet"):
        if (ref_dir / name).exists():
            (run_dir / name).write_bytes((ref_dir / name).read_bytes())
    write_observations(crashed.observations, run_dir / "observed.parquet")
    write_windows(crashed.windows, run_dir / "windows.parquet")
    write_ground_truth(
        InjectionResult(
            schedule=[],
            faults=crashed.faults,
            injectors=[{"fault": "pipeline_crash", "trace": trace.name, **spec}],
            seed=condition.run_seed,
        ),
        run_dir,
    )
    sources = _sources_from_series(run_dir)
    delivery_mode = trace.delivery_mode
    summary = export_run(run_dir, sources=sources, delivery_mode=delivery_mode)
    write(
        run_dir / "run_meta.json",
        collect(
            condition.as_config(),
            seed=condition.run_seed,
            started=started,
            extra={
                "run_id": condition.run_id,
                "derived_from": reference.run_id,
                "crash_anchors_wall_ms": crashed.anchors_wall_ms,
                "t0_ms": ref_meta.get("t0_ms"),
                "interval_ms": ref_meta.get("interval_ms"),
                "speedup": ref_meta.get("speedup"),
                "export": summary,
                "faults_injected": len(crashed.faults),
            },
        ),
    )
    return run_dir


def _sources_from_series(run_dir: Path) -> dict[str, str]:
    import pyarrow.parquet as pq

    path = run_dir / "series.parquet"
    if not path.exists():
        return {}
    out = {}
    for row in pq.read_table(path).to_pylist():
        channels = int(row.get("channels") or 1)
        if channels == 1:
            out[row["series_id"]] = row["source_id"]
        else:
            for i in range(channels):
                out[f"{row['series_id']}.f{i:03d}"] = row["source_id"]
    return out
