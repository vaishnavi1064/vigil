"""Figures from the analysis tables. Each is drawn only when the data it needs exists.

error_vs_rate_<detector>.png      pipeline-induced errors against fault rate, per fault type,
                                  for `none` and CAAS
pareto_<condition>_<detector>.png errors against median time to a confirmed alert, one point
                                  per mitigation setting, the fixed-delay sweep joined
ablation_<condition>_<detector>.png  errors per CAAS ablation setting
input_levels.png                  the same statistic at two levels: z-score on windows
                                  against z-score on points
multisensor.png                   errors under per-source lag, per mitigation
"""

from __future__ import annotations

import csv
import json
import math
from collections import defaultdict
from pathlib import Path


def _rows(path: Path) -> list[dict]:
    if not path.exists() or path.stat().st_size == 0:
        return []
    with path.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _f(value) -> float | None:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(v) else v


def _fault(row: dict) -> tuple[str, float] | None:
    faults = json.loads(row.get("faults") or "[]")
    if not faults:
        return None
    first = faults[0]
    return first.get("type", "?"), float(first.get("rate", first.get("crashes_per_hour", 0.0)))


def draw_all(out: Path) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    summary = _rows(out / "summary.csv")
    pareto = _rows(out / "pareto.csv")
    drawn: list[Path] = []
    drawn += _error_vs_rate(summary, out)
    drawn += _pareto(pareto, out)
    drawn += _ablation(summary, out)
    drawn += _input_levels(summary, out)
    drawn += _multisensor(summary, out)
    return drawn


def _save(fig, path: Path) -> Path:
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    import matplotlib.pyplot as plt

    plt.close(fig)
    return path


def _error_vs_rate(summary: list[dict], out: Path) -> list[Path]:
    import matplotlib.pyplot as plt

    series: dict[tuple[str, str, str], dict[float, list[float]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for r in summary:
        fault = _fault(r)
        err = _f(r.get("pipeline_errors_per_series"))
        if fault is None or err is None or r["mitigation"] not in ("none", "caas-PAS"):
            continue
        series[(r["detector"], fault[0], r["mitigation"])][fault[1]].append(err)
    drawn = []
    for detector in sorted({k[0] for k in series}):
        fig, ax = plt.subplots(figsize=(6, 4))
        for (det, fault_type, mitigation), by_rate in sorted(series.items()):
            if det != detector or len(by_rate) < 2:
                continue
            xs = sorted(by_rate)
            ys = [sum(by_rate[x]) / len(by_rate[x]) for x in xs]
            ax.plot(
                xs, ys, "-o" if mitigation == "none" else "--s", label=f"{fault_type}, {mitigation}"
            )
        if ax.lines:
            ax.set_xlabel("fault rate")
            ax.set_ylabel("pipeline-induced errors per series")
            ax.set_title(detector, fontsize=9)
            ax.legend(frameon=False, fontsize=7)
            ax.grid(alpha=0.3)
            drawn.append(_save(fig, out / f"error_vs_rate_{detector}.png"))
        else:
            plt.close(fig)
    return drawn


def _pareto(pareto: list[dict], out: Path) -> list[Path]:
    import matplotlib.pyplot as plt

    groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for r in pareto:
        if _f(r["pipeline_errors"]) is None or _f(r["time_to_confirmed_alert_ms"]) is None:
            continue
        groups[(r["condition"], r["detector"])].append(r)
    drawn = []
    for (condition, detector), rows in sorted(groups.items()):
        if len(rows) < 2:
            continue
        fig, ax = plt.subplots(figsize=(6, 4))
        delays = sorted(
            (r for r in rows if r["mitigation"].startswith("fixed-delay")),
            key=lambda r: _f(r["time_to_confirmed_alert_ms"]),
        )
        if delays:
            ax.plot(
                [_f(r["time_to_confirmed_alert_ms"]) / 1000 for r in delays],
                [_f(r["pipeline_errors"]) for r in delays],
                "-",
                color="0.6",
                label="fixed-delay sweep",
            )
        for r in rows:
            x, y = _f(r["time_to_confirmed_alert_ms"]) / 1000, _f(r["pipeline_errors"])
            optimal = r["pareto_optimal"] in ("True", True)
            ax.scatter(
                [x],
                [y],
                marker="*" if r["mitigation"].startswith("caas") else "o",
                s=90 if optimal else 40,
                edgecolors="black" if optimal else "none",
            )
            ax.annotate(
                r["mitigation"], (x, y), fontsize=6, xytext=(3, 3), textcoords="offset points"
            )
        ax.set_xlabel("median time to a confirmed alert (s of event time)")
        ax.set_ylabel("pipeline-induced errors")
        ax.set_title(f"{condition} / {detector}", fontsize=8)
        ax.grid(alpha=0.3)
        if delays:
            ax.legend(frameon=False, fontsize=7)
        drawn.append(_save(fig, out / f"pareto_{condition}_{detector}.png"))
    return drawn


def _ablation(summary: list[dict], out: Path) -> list[Path]:
    import matplotlib.pyplot as plt

    groups: dict[tuple[str, str], dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for r in summary:
        if r["is_reference"] in ("True", True) or not r["mitigation"].startswith("caas-"):
            continue
        if "-" in r["mitigation"][5:]:
            continue  # sensitivity settings, not the ablation
        err = _f(r.get("pipeline_errors"))
        if err is not None:
            groups[(r["condition"], r["detector"])][r["mitigation"]].append(err)
    order = ["caas-none", "caas-P", "caas-A", "caas-S", "caas-PA", "caas-PS", "caas-AS", "caas-PAS"]
    drawn = []
    for (condition, detector), by_label in sorted(groups.items()):
        labels = [label for label in order if label in by_label]
        if len(labels) < 2:
            continue
        fig, ax = plt.subplots(figsize=(6, 3.5))
        ax.bar(
            labels, [sum(by_label[label]) / len(by_label[label]) for label in labels], color="0.45"
        )
        ax.set_ylabel("pipeline-induced errors")
        ax.set_title(f"CAAS ablation: {condition} / {detector}", fontsize=8)
        ax.tick_params(axis="x", labelsize=7)
        drawn.append(_save(fig, out / f"ablation_{condition}_{detector}.png"))
    return drawn


def _input_levels(summary: list[dict], out: Path) -> list[Path]:
    import matplotlib.pyplot as plt

    pairs: dict[str, dict[str, float]] = defaultdict(dict)
    for r in summary:
        if r["mitigation"] != "none" or r["is_reference"] in ("True", True):
            continue
        err = _f(r.get("pipeline_errors_per_series"))
        if err is not None and r["detector"] in ("zscore", "zscore-point"):
            pairs[r["condition"]][r["detector"]] = err
    conditions = [c for c, d in sorted(pairs.items()) if len(d) == 2]
    if not conditions:
        return []
    fig, ax = plt.subplots(figsize=(7, 3.5))
    width = 0.38
    xs = range(len(conditions))
    ax.bar(
        [x - width / 2 for x in xs],
        [pairs[c]["zscore"] for c in conditions],
        width,
        label="aggregate",
    )
    ax.bar(
        [x + width / 2 for x in xs],
        [pairs[c]["zscore-point"] for c in conditions],
        width,
        label="raw",
    )
    ax.set_xticks(list(xs), conditions, rotation=30, ha="right", fontsize=6)
    ax.set_ylabel("pipeline-induced errors per series")
    ax.legend(frameon=False, fontsize=7)
    return [_save(fig, out / "input_levels.png")]


def _multisensor(summary: list[dict], out: Path) -> list[Path]:
    import matplotlib.pyplot as plt

    values: dict[str, list[float]] = defaultdict(list)
    for r in summary:
        fault = _fault(r)
        err = _f(r.get("pipeline_errors_per_series"))
        if fault and fault[0] == "source_lag" and err is not None:
            values[r["mitigation"]].append(err)
    if len(values) < 2:
        return []
    fig, ax = plt.subplots(figsize=(6, 3.5))
    names = sorted(values)
    ax.bar(names, [sum(values[n]) / len(values[n]) for n in names], color="0.45")
    ax.set_ylabel("pipeline-induced errors per series")
    ax.set_title("per-source lag (TSB-AD-M fleet)", fontsize=8)
    ax.tick_params(axis="x", labelsize=6, rotation=30)
    return [_save(fig, out / "multisensor.png")]
