"""Walk Stage-1 runs and Stage-2 scores, compute every metric, and write the tables.

For each scored (run, detector, mitigation) the faulted run is set against its clean
reference run scored the same way, with the threshold calibrated on that reference
(ADR-067). CAAS scoring directories are expanded into every decision setting of the chosen
grid that matches how they were scored (ADR-070), so one scoring run yields the whole
ablation or sweep.

Outputs, under `--out`:
  per_series.csv       one row per (run, detector, mitigation setting, series)
  summary.csv          per (condition, repeat, detector, mitigation setting): sums and means,
                       with bootstrap 95 % intervals over series
  repeats.csv          per (condition, detector, mitigation setting): the spread across
                       repeats of each aggregate (B-11)
  pareto.csv           per (condition, detector, mitigation setting): pipeline-induced errors
                       against median time to a confirmed alert
  paired.csv           CAAS against each baseline, paired by series
  effect.csv           with a floor condition named: every condition's pipeline-induced errors
                       against the floor's, per detector and mitigation, paired by series
  sensitivity.csv      under `--grid sensitivity`: the whole sweep table per input level, with
                       the setting ADR-071's rule chooses marked (`sensitivity_table`)

Every per-series and summary row carries a `status`, and only `ok` rows enter the paired,
floor, Pareto and cost tables. A point-level (RAW) detector under CAAS is decided by
point-level CAAS (ADR-081); its scoring directory records the level it was scored for, and
point rows scored before that existed are refused rather than decided.
"""

from __future__ import annotations

import csv
import json
import math
import statistics
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from vigil.caas.config import CAASConfig
from vigil.caas.sweeps import (
    ablation_grid,
    point_ablation_grid,
    sensitivity_grid,
    v2_grid,
    window_oneoff_grid,
)
from vigil.pifa.alerting import baseline_units, caas_units, effective_scores, suppressed_spans
from vigil.pifa.export import read_table
from vigil.pifa.inputs import InputLevel
from vigil.pifa.metrics import (
    SeriesContext,
    bootstrap_ci,
    evaluate_series,
    paired_test,
)
from vigil.pifa.scoring.detectors import build_detector
from vigil.pifa.stage1 import Condition, reference_of

WINDOW_MS = 30_000
SLIDE_MS = 10_000

OK = "ok"


def _ok(row: dict) -> bool:
    return row.get("status", OK) == OK


@dataclass
class RunInfo:
    run_id: str
    path: Path
    name: str
    repeat: int
    config: dict
    t0_ms: int
    interval_ms: int
    reference_id: str | None

    @property
    def is_reference(self) -> bool:
        return self.reference_id is None


def index_runs(runs_root: Path) -> dict[str, RunInfo]:
    out = {}
    for meta_path in sorted(runs_root.glob("*/run_meta.json")):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        config = meta.get("config") or {}
        if "name" not in config:
            continue
        condition = Condition(
            name=config["name"],
            data=config["data"],
            faults=config.get("faults") or [],
            pipeline=config.get("pipeline") or {},
            seed=config.get("seed", 0),
            repeat=config.get("repeat", 0),
            vary_plan=config.get("vary_plan", False),
        )
        reference = None if config["name"].startswith("reference-") else reference_of(condition)
        out[meta["run_id"]] = RunInfo(
            run_id=meta["run_id"],
            path=meta_path.parent,
            name=config["name"],
            repeat=int(config.get("repeat", 0)),
            config=config,
            t0_ms=int(meta["t0_ms"]),
            interval_ms=int(meta["interval_ms"]),
            reference_id=None if reference is None else reference.run_id,
        )
    return out


def series_contexts(run: RunInfo, vus_windows: dict[str, int]) -> dict[str, SeriesContext]:
    series = {r["series_id"]: r for r in read_table(run.path / "series.parquet")}
    labels = defaultdict(list)
    if (run.path / "labels.parquet").exists():
        for r in read_table(run.path / "labels.parquet"):
            labels[r["series_id"]].append((r["start_ms"] - run.t0_ms, r["end_ms"] - run.t0_ms))
    faults = defaultdict(list)
    if (run.path / "faults.parquet").exists():
        from vigil.pifa.export import series_of

        for r in read_table(run.path / "faults.parquet"):
            faults[series_of(r["channel"])].append(r["event_ts_ms"] - run.t0_ms)
    return {
        sid: SeriesContext(
            series_id=sid,
            t0_ms=run.t0_ms,
            interval_ms=run.interval_ms,
            points=int(row["points"]),
            anomalies=sorted(labels.get(sid, [])),
            fault_offsets=sorted(faults.get(sid, [])),
            vus_window=vus_windows.get(sid, 125),
        )
        for sid, row in series.items()
    }


def vus_windows_from(reference: RunInfo) -> dict[str, int]:
    """TSB-AD's period estimate per series, on the clean reference's first channel."""
    import numpy as np

    from vigil.pifa.export import series_of
    from vigil.pifa.vendor.tsb_ad_vus import find_length_rank

    by_channel: dict[str, dict[int, float]] = defaultdict(dict)
    for r in read_table(reference.path / "stream.parquet"):
        by_channel[r["channel"]].setdefault(r["seq"], r["value"])
    out: dict[str, int] = {}
    for channel in sorted(by_channel):
        sid = series_of(channel)
        if sid in out:
            continue
        values = np.asarray([v for _, v in sorted(by_channel[channel].items())])
        out[sid] = int(find_length_rank(values, rank=1)) if len(values) > 410 else 125
    return out


def decision_settings(
    mitigation_dir: Path, grid: str, sweep: dict | None
) -> list[tuple[str, CAASConfig | None]]:
    meta_path = mitigation_dir / "mitigation.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}
    if meta.get("mitigation") != "caas":
        return [(mitigation_dir.name, None)]
    scoring = meta.get("scoring_params", {})
    # Point-level CAAS (ADR-081) has its own switches and scoring settings. A directory
    # without a recorded level predates it and is read as window-level, as it was scored.
    points = meta.get("level") == "raw"
    if grid == "ablation":
        candidates = point_ablation_grid() if points else ablation_grid()
    elif grid == "oneoff":
        # ADR-083's ablation on Eva: windows one component off at a time; points the 2^3 grid.
        candidates = point_ablation_grid() if points else window_oneoff_grid()
    elif grid == "sensitivity":
        candidates = sensitivity_grid(sweep or {})
    elif grid == "caas-v2" and not points:
        # CAAS v2 is window-level only (ADR-079); a point run keeps its default decision.
        candidates = v2_grid()
    else:
        candidates = [CAASConfig().as_dict()]
    out = []
    for c in candidates:
        config = CAASConfig(**c)
        scored = config.point_scoring_params() if points else config.scoring_params()
        if scored != scoring:
            continue
        out.append((setting_label(c, points), config))
    return out


_SWITCHES = (
    "provisional",
    "adaptive",
    "protect",
    "point_provisional",
    "point_trailing",
    "point_protect",
    "expected_from_cadence",
    "late_penalty_only_incomplete",
)


def setting_label(c: dict, points: bool) -> str:
    """A CAAS setting's name: its switch letters, then every non-switch value that differs
    from the defaults (`caas-PASK-kappa2.0`)."""
    config = CAASConfig(**c)
    default = CAASConfig().as_dict()
    changed = [f"{k}{v}" for k, v in sorted(c.items()) if default[k] != v and k not in _SWITCHES]
    suffix = ("-" + "-".join(changed)) if changed else ""
    return (config.point_label if points else config.label) + suffix


def units_for(rows: list[dict], tau: float, config: CAASConfig | None):
    if config is None:
        return baseline_units(rows, tau)
    return caas_units(rows, tau, config)


def analyze(
    runs_root: Path,
    scores_root: Path,
    out: Path,
    *,
    grid: str = "default",
    sweep: dict | None = None,
    tolerance_ms: int = WINDOW_MS,
    floor: str | dict[str, str] | None = None,
    batches: bool = False,
) -> dict[str, int]:
    runs = index_runs(runs_root)
    out.mkdir(parents=True, exist_ok=True)
    vus_cache: dict[str, dict[str, int]] = {}
    per_series: list[dict] = []
    for run in runs.values():
        reference = runs.get(run.reference_id) if run.reference_id else run
        if reference is None:
            continue
        if reference.run_id not in vus_cache:
            vus_cache[reference.run_id] = vus_windows_from(reference)
        contexts = series_contexts(run, vus_cache[reference.run_id])
        run_scores = scores_root / run.run_id
        if not run_scores.exists():
            continue
        for detector_dir in sorted(p for p in run_scores.iterdir() if p.is_dir()):
            thresholds_path = scores_root / reference.run_id / detector_dir.name / "thresholds.json"
            if not thresholds_path.exists():
                continue
            thresholds = json.loads(thresholds_path.read_text(encoding="utf-8"))
            for mitigation_dir in sorted(p for p in detector_dir.iterdir() if p.is_dir()):
                for label, config in decision_settings(mitigation_dir, grid, sweep):
                    for series_file in sorted(mitigation_dir.glob("*.parquet")):
                        if series_file.name.endswith(".dropped.parquet"):
                            continue
                        sid = series_file.stem
                        if sid not in contexts or sid not in thresholds:
                            continue
                        tau = float(thresholds[sid]["threshold"])
                        rows = read_table(series_file)
                        identity = {
                            "condition": run.name,
                            "run_id": run.run_id,
                            "repeat": run.repeat,
                            "is_reference": run.is_reference,
                            "reference_id": reference.run_id,
                            "detector": detector_dir.name,
                            "mitigation": label,
                            "delivery_mode": run.config.get("pipeline", {}).get(
                                "delivery_mode", "exactly_once"
                            ),
                            "late_policy": run.config.get("pipeline", {}).get(
                                "late_policy", "drop"
                            ),
                            "faults": json.dumps(run.config.get("faults") or []),
                            "threshold": tau,
                            "threshold_basis": thresholds[sid].get("basis"),
                        }
                        ref_rows = None
                        if not run.is_reference:
                            ref_file = (
                                scores_root
                                / reference.run_id
                                / detector_dir.name
                                / mitigation_dir.name
                                / f"{sid}.parquet"
                            )
                            ref_rows = read_table(ref_file) if ref_file.exists() else None
                        m = evaluate_series(
                            units_for(rows, tau, config),
                            effective_scores(rows, config),
                            contexts[sid],
                            reference_units=None
                            if ref_rows is None
                            else units_for(ref_rows, tau, config),
                            reference_t0_ms=None if ref_rows is None else reference.t0_ms,
                            suppressed=suppressed_spans(rows, tau),
                            tolerance_ms=tolerance_ms,
                            gap_ms=SLIDE_MS,
                            window_ms=WINDOW_MS,
                        )
                        per_series.append({**identity, "status": OK, **m.as_dict()})
    if batches:
        per_series = pool_batches(per_series)
    _write_csv(per_series, out / "per_series.csv")
    summary = summarise(per_series)
    _write_csv(summary, out / "summary.csv")
    _write_csv(repeat_spread(summary), out / "repeats.csv")
    _write_csv(pareto(summary), out / "pareto.csv")
    family = "ablation" if grid in ("ablation", "oneoff") else "baselines"
    _write_csv(paired(per_series, family=family), out / "paired.csv")
    _write_csv(mitigation_cost(per_series), out / "mitigation_cost.csv")
    if floor:
        _write_csv(against_floor(per_series, floor), out / "effect.csv")
    if grid == "sensitivity":
        _write_csv(sensitivity_table(per_series, sweep or {}), out / "sensitivity.csv")
    return {"series_rows": len(per_series), "summary_rows": len(summary)}


_SUMMED = (
    "anomalies",
    "alert_episodes",
    "false_alarm_episodes",
    "pipeline_false_alarms",
    "detected",
    "pipeline_missed",
    "pipeline_missed_inside_faults",
    "pipeline_missed_outside_faults",
    "pipeline_recovered",
    "suppressed_true_anomalies",
    "retractions",
    "unsettled",
    "version_flaps",
    "episode_flaps",
)
_AVERAGED = (
    "time_to_first_alert_ms",
    "time_to_confirmed_alert_ms",
    "point_precision",
    "point_recall",
    "auc_pr",
    "vus_pr",
)


def _num(v):
    if v is None or v == "":
        return None
    v = float(v)
    return None if math.isnan(v) else v


def pipeline_errors(row: dict) -> float | None:
    fa, missed = _num(row.get("pipeline_false_alarms")), _num(row.get("pipeline_missed"))
    if fa is None or missed is None:
        return None
    return fa + missed


def summarise(per_series: list[dict]) -> list[dict]:
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in per_series:
        groups[(r["condition"], r["repeat"], r["detector"], r["mitigation"])].append(r)
    out = []
    for (condition, repeat, detector, mitigation), rows in sorted(groups.items()):
        row = {
            "condition": condition,
            "repeat": repeat,
            "detector": detector,
            "mitigation": mitigation,
            "status": rows[0].get("status", OK),
            "series": len(rows),
            "is_reference": rows[0]["is_reference"],
            "delivery_mode": rows[0]["delivery_mode"],
            "late_policy": rows[0]["late_policy"],
            "faults": rows[0]["faults"],
        }
        for key in _SUMMED:
            vals = [_num(r[key]) for r in rows]
            vals = [v for v in vals if v is not None]
            row[key] = sum(vals) if vals else None
        errors = [pipeline_errors(r) for r in rows]
        mean, lo, hi = bootstrap_ci([e for e in errors if e is not None])
        row["pipeline_errors"] = (
            None if all(e is None for e in errors) else sum(e for e in errors if e is not None)
        )
        row["pipeline_errors_per_series"] = mean
        row["pipeline_errors_ci_low"], row["pipeline_errors_ci_high"] = lo, hi
        for key in _AVERAGED:
            vals = [_num(r[key]) for r in rows]
            vals = [v for v in vals if v is not None]
            mean, lo, hi = bootstrap_ci(vals)
            row[key] = mean if vals else None
            row[f"{key}_ci_low"], row[f"{key}_ci_high"] = lo, hi
        out.append(row)
    return out


def repeat_spread(summary: list[dict]) -> list[dict]:
    """Across repeats of a condition: mean and standard deviation of each aggregate (B-11)."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in summary:
        groups[(r["condition"], r["detector"], r["mitigation"])].append(r)
    out = []
    for (condition, detector, mitigation), rows in sorted(groups.items()):
        row = {
            "condition": condition,
            "detector": detector,
            "mitigation": mitigation,
            "status": rows[0].get("status", OK),
            "repeats": len(rows),
        }
        for key in (
            "pipeline_errors",
            "pipeline_false_alarms",
            "pipeline_missed",
            "detected",
            "false_alarm_episodes",
            "vus_pr",
            "time_to_confirmed_alert_ms",
        ):
            vals = [_num(r.get(key)) for r in rows]
            vals = [v for v in vals if v is not None]
            row[f"{key}_mean"] = statistics.fmean(vals) if vals else None
            row[f"{key}_sd"] = statistics.stdev(vals) if len(vals) > 1 else None
        out.append(row)
    return out


def pareto(summary: list[dict]) -> list[dict]:
    """Error against delay, one point per mitigation setting, with the non-dominated marked."""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in summary:
        if not r["is_reference"] and _ok(r):
            groups[(r["condition"], r["repeat"], r["detector"])].append(r)
    out = []
    for (condition, repeat, detector), rows in sorted(groups.items()):
        points = [
            (r["mitigation"], _num(r["pipeline_errors"]), _num(r["time_to_confirmed_alert_ms"]))
            for r in rows
        ]
        for name, err, delay in points:
            dominated = (
                err is None
                or delay is None
                or any(
                    e is not None
                    and d is not None
                    and e <= err
                    and d <= delay
                    and (e < err or d < delay)
                    for n, e, d in points
                    if n != name
                )
            )
            out.append(
                {
                    "condition": condition,
                    "repeat": repeat,
                    "detector": detector,
                    "mitigation": name,
                    "pipeline_errors": err,
                    "time_to_confirmed_alert_ms": delay,
                    "pareto_optimal": not dominated,
                }
            )
    return out


def default_caas_label(detector: str) -> str:
    """The CAAS setting a detector's paired comparisons are made against: all components on,
    at the detector's own level -- point-level CAAS for a RAW detector (ADR-081, ADR-082),
    window-level otherwise. An unknown detector raises rather than being guessed at."""
    if build_detector(detector).level is InputLevel.RAW:
        return CAASConfig().point_label
    return CAASConfig().label


def caas_level(detector: str) -> str:
    """Which CAAS a detector takes, and so which sensitivity choice it enters (ADR-071 as
    amended 2026-11-09): `point` for a RAW detector, `window` for every other."""
    return "point" if build_detector(detector).level is InputLevel.RAW else "window"


def _overlap(a: dict, b: dict) -> bool:
    return a["errors_ci_low"] <= b["errors_ci_high"] and b["errors_ci_low"] <= a["errors_ci_high"]


def sensitivity_table(per_series: list[dict], sweep: dict) -> list[dict]:
    """ADR-071's selection rule, one choice per input level (amended 2026-11-09).

    Per setting: pipeline-induced errors (false alarms plus missed anomalies) summed per series
    over every faulted and floor run and, at window level, over both window detectors; their
    total with a bootstrap 95 % interval over series; and the median, over (run, detector,
    series) cells, of each cell's median time to a confirmed alert. The default is kept
    whenever its error interval overlaps the best setting's; otherwise, among the settings
    whose intervals overlap the best's, the one with the smallest median time to confirm.

    A setting is eligible only with every cell the level has and a live effect. At point level
    a setting that changes nothing the point path reads is "no effect": its numbers equal the
    default's by construction, so they are reported and never chosen.
    """
    grid = sensitivity_grid(sweep)
    settings: dict[tuple[str, str], CAASConfig] = {}
    for level in ("window", "point"):
        for c in grid:
            settings[(level, setting_label(c, level == "point"))] = CAASConfig(**c)
    errors: dict[tuple[str, str], dict[str, float]] = defaultdict(lambda: defaultdict(float))
    cells: dict[tuple[str, str], set] = defaultdict(set)
    delays: dict[tuple[str, str], list[float]] = defaultdict(list)
    for r in per_series:
        if not _ok(r) or r.get("is_reference") in (True, "True"):
            continue
        key = (caas_level(r["detector"]), r["mitigation"])
        e = pipeline_errors(r)
        if key not in settings or e is None:
            continue
        errors[key][r["series_id"]] += e
        cells[key].add((r["run_id"], r["detector"], r["series_id"]))
        d = _num(r.get("time_to_confirmed_alert_ms"))
        if d is not None:
            delays[key].append(d)

    default = CAASConfig()
    out: list[dict] = []
    for level in ("window", "point"):
        keys = [k for k in settings if k[0] == level]
        if not any(cells[k] for k in keys):
            continue
        expected = set().union(*(cells[k] for k in keys))
        rows = []
        for key in keys:
            config = settings[key]
            if config == default:
                effect = "default"
            elif level == "point" and config.point_reads() == default.point_reads():
                effect = "no effect"
            else:
                effect = "live"
            per = errors[key]
            values = [per[s] for s in sorted(per)]
            n = len(values)
            _, lo, hi = bootstrap_ci(values) if values else (math.nan, math.nan, math.nan)
            rows.append(
                {
                    "level": level,
                    "setting": key[1],
                    "effect": effect,
                    "status": OK if cells[key] == expected else "incomplete",
                    "cells": len(cells[key]),
                    "series": n,
                    "errors_total": sum(values),
                    "errors_ci_low": lo * n,
                    "errors_ci_high": hi * n,
                    "median_time_to_confirmed_alert_ms": (
                        statistics.median(delays[key]) if delays[key] else None
                    ),
                    "overlaps_best": None,
                    "chosen": False,
                    "reason": "",
                }
            )
        eligible = [r for r in rows if r["status"] == OK and r["effect"] != "no effect"]
        base = next((r for r in eligible if r["effect"] == "default"), None)
        if base is None:
            for r in rows:
                r["reason"] = "no choice: the default setting has no complete cells"
            out += rows
            continue
        best = min(eligible, key=lambda r: (r["errors_total"], r is not base, r["setting"]))
        for r in eligible:
            r["overlaps_best"] = _overlap(r, best)
        if base["overlaps_best"]:
            chosen = base
            chosen["reason"] = "the default's error interval overlaps the best setting's"
        else:
            candidates = [r for r in eligible if r["overlaps_best"]]

            def by_delay(r):
                t = r["median_time_to_confirmed_alert_ms"]
                return (t is None, t if t is not None else 0.0, r["errors_total"], r["setting"])

            chosen = min(candidates, key=by_delay)
            chosen["reason"] = (
                "the default's error interval does not overlap the best's; smallest median "
                "time to confirm among the settings whose intervals do"
            )
        chosen["chosen"] = True
        out += rows
    return out


def paired(per_series: list[dict], *, family: str = "baselines") -> list[dict]:
    """CAAS (all components on, at the detector's level) against the other settings of its Holm
    family, paired by series (ADR-083 section 3):

      baselines   RQ4: every setting that is not a CAAS variant;
      ablation    the CAAS variants of the detector's own level, and nothing else.

    Repeats are averaged per series first: the series is the unit of independence (ADR-073),
    and testing each repeat separately would multiply small tests of one question.
    """
    collected: dict[tuple, list[float]] = defaultdict(list)
    for r in per_series:
        err = pipeline_errors(r)
        if r["is_reference"] or not _ok(r) or err is None:
            continue
        collected[(r["condition"], r["detector"], r["mitigation"], r["series_id"])].append(err)
    groups: dict[tuple, dict[str, dict[str, float]]] = defaultdict(lambda: defaultdict(dict))
    for (condition, detector, mitigation, sid), errs in collected.items():
        groups[(condition, detector)][mitigation][sid] = statistics.fmean(errs)
    out = []
    for (condition, detector), by_mitigation in sorted(groups.items()):
        caas = default_caas_label(detector)
        if caas not in by_mitigation:
            continue
        group_start = len(out)
        point = caas.startswith("caas-pt-")
        for other, values in sorted(by_mitigation.items()):
            if other == caas:
                continue
            variant = (
                other.startswith("caas-pt-")
                if point
                else (other.startswith("caas-") and not other.startswith("caas-pt-"))
            )
            if family == "baselines" and other.startswith("caas-"):
                continue
            if family == "ablation" and not variant:
                continue
            shared = sorted(set(values) & set(by_mitigation[caas]))
            diff, p, (lo, hi) = paired_test(
                [by_mitigation[caas][s] for s in shared], [values[s] for s in shared]
            )
            out.append(
                {
                    "condition": condition,
                    "detector": detector,
                    "caas": caas,
                    "against": other,
                    "series": len(shared),
                    "mean_error_difference": diff,
                    "ci_low": lo,
                    "ci_high": hi,
                    "p_value": p,
                }
            )
        adjusted = holm([row["p_value"] for row in out[group_start:]])
        for row, p_adj in zip(out[group_start:], adjusted, strict=True):
            row["p_holm"] = p_adj
    return out


def against_floor(per_series: list[dict], floor: str | dict[str, str]) -> list[dict]:
    """Is a condition's pipeline-induced error more than the pipeline's own run-to-run noise?

    The floor is a faultless condition run exactly as the faulted ones are, so its "pipeline-
    induced" errors against the reference are scheduling noise alone. Per detector and
    mitigation, each condition's errors are averaged over repeats per series, set against the
    floor's, and tested by the paired sign-flip test over series (the unit of independence,
    ADR-073), Holm-corrected within each (detector, mitigation) family.

    `floor` is one condition, or one per late policy (ADR-083): then each condition is set
    against the floor of its own late policy, and each late-policy block is its own Holm
    family, so a secondary block never enters the primary family's correction.
    """
    per_policy = isinstance(floor, dict)
    floors = floor if per_policy else {None: floor}
    by_series: dict[tuple, list[float]] = defaultdict(list)
    block_of: dict[str, str | None] = {}
    for r in per_series:
        err = pipeline_errors(r)
        if r["is_reference"] or not _ok(r) or err is None:
            continue
        by_series[(r["condition"], r["detector"], r["mitigation"], r["series_id"])].append(err)
        block_of[r["condition"]] = r.get("late_policy") if per_policy else None
    means = {k: statistics.fmean(v) for k, v in by_series.items()}
    families: dict[tuple, set[str]] = defaultdict(set)
    for condition, detector, mitigation, _ in means:
        block = block_of[condition]
        if block in floors and condition not in floors.values():
            families[(detector, mitigation, block)].add(condition)
    out = []
    for (detector, mitigation, block), conditions in sorted(
        families.items(), key=lambda kv: tuple(str(x) for x in kv[0])
    ):
        floor_c = floors[block]
        start = len(out)
        for condition in sorted(conditions):
            shared = sorted(
                sid
                for (c, d, m, sid) in means
                if (c, d, m) == (condition, detector, mitigation)
                and (floor_c, detector, mitigation, sid) in means
            )
            if not shared:
                continue
            a = [means[(condition, detector, mitigation, s)] for s in shared]
            b = [means[(floor_c, detector, mitigation, s)] for s in shared]
            diff, p, (lo, hi) = paired_test(a, b)
            row = {"block": block} if per_policy else {}
            row |= {
                "condition": condition,
                "floor": floor_c,
                "detector": detector,
                "mitigation": mitigation,
                "series": len(shared),
                "errors_per_series": statistics.fmean(a),
                "floor_errors_per_series": statistics.fmean(b),
                "excess_over_floor": diff,
                "ci_low": lo,
                "ci_high": hi,
                "p_value": p,
            }
            out.append(row)
        for row, p_adj in zip(out[start:], holm([r["p_value"] for r in out[start:]]), strict=True):
            row["p_holm"] = p_adj
    return out


def pool_batches(per_series: list[dict]) -> list[dict]:
    """The throughput gate's fallback (ADR-080, ADR-083): the series run in batches, each batch
    a data selection with its own reference and floor. Every non-reference condition is pooled
    back into one, its name without the batch's data key (`b2-dup5-eo` becomes `dup5-eo`, batch
    `b2`), so the per-series analysis is unchanged and each series meets its own batch's floor.
    A series found in two batches under one condition would be counted twice, and is refused.
    """
    out, seen = [], {}
    for r in per_series:
        if r["is_reference"] in (True, "True"):
            out.append(r)
            continue
        batch, _, condition = r["condition"].partition("-")
        if not condition:
            raise ValueError(f"condition {r['condition']!r} names no batch")
        key = (condition, r["detector"], r["mitigation"], r["series_id"], r["repeat"])
        if seen.setdefault(key, batch) != batch:
            raise ValueError(
                f"series {r['series_id']} is in batches {seen[key]} and {batch} of {condition}"
            )
        out.append(r | {"condition": condition, "batch": batch})
    return out


def holm(p_values: list[float]) -> list[float]:
    """Holm-Bonferroni adjusted p-values, in the input order."""
    order = sorted(range(len(p_values)), key=lambda i: p_values[i])
    adjusted = [0.0] * len(p_values)
    running = 0.0
    m = len(p_values)
    for rank, i in enumerate(order):
        p = p_values[i]
        value = min(1.0, (m - rank) * p) if not math.isnan(p) else math.nan
        running = max(running, value) if not math.isnan(value) else running
        adjusted[i] = running if not math.isnan(value) else math.nan
    return adjusted


def mitigation_cost(per_series: list[dict]) -> list[dict]:
    """Anomalies a mitigation detects fewer of than `none` on the same run and series.

    From per-series counts, so a series where the mitigation loses one anomaly and gains
    another nets to zero: the column is a lower bound on what the mitigation hid.
    """
    base = {
        (r["run_id"], r["detector"], r["series_id"]): _num(r["detected"])
        for r in per_series
        if r["mitigation"] == "none"
    }
    groups: dict[tuple, list[float]] = defaultdict(list)
    for r in per_series:
        if r["mitigation"] == "none" or not _ok(r):
            continue
        b = base.get((r["run_id"], r["detector"], r["series_id"]))
        d = _num(r["detected"])
        if b is None or d is None:
            continue
        groups[(r["condition"], r["repeat"], r["detector"], r["mitigation"])].append(
            max(0.0, b - d)
        )
    return [
        {
            "condition": c,
            "repeat": rep,
            "detector": det,
            "mitigation": m,
            "series": len(v),
            "anomalies_lost_vs_none_lower_bound": sum(v),
        }
        for (c, rep, det, m), v in sorted(groups.items())
    ]


def _write_csv(rows: list[dict], path: Path) -> None:
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    keys: list[str] = []
    for r in rows:
        for k in r:
            if k not in keys:
                keys.append(k)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=keys)
        writer.writeheader()
        writer.writerows(rows)
