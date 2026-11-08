"""Score one run with one detector under one mitigation, series by series, resumably.

The unit of work and of resumption is (run, series, detector, mitigation): each writes
`<out>/<run_id>/<detector>/<mitigation>/<series_id>.parquet` and a `.done.json` marker
carrying a hash of everything that determined it. A unit whose marker matches is skipped, so
a SLURM job killed at its wall time loses only the series it was on.

Mitigations transform what the detector sees and decide whether a unit may update its state
(`vigil.pifa.mitigations`); this module only drives them. With mitigation `none` the
detector scores every window the pipeline delivered, re-fires and revisions included --
that is the raw pipeline output RQ1 measures.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path

from vigil.pifa.export import read_table
from vigil.pifa.inputs import FiredWindow, InputLevel, SequenceContexts, SequenceInput
from vigil.pifa.observe import Observation
from vigil.pifa.run_meta import code_commit, config_hash
from vigil.pifa.scoring.detectors import SequenceSettings, build_detector

# Bumped whenever the columns a score file carries change, so a resumed run never reuses a
# file written by an older scorer. Version 2 added the decision frontier and suppression flags
# (PIFA Phase 7); a version-1 file has no decision times and yields no alerts at all.
SCORE_SCHEMA_VERSION = 2

_WINDOW_SIGNALS = (
    "completeness",
    "expected",
    "observed",
    "duplicate_suspects",
    "late_in_span",
    "watermark_lag_ms",
    "recovery_in_progress",
)
_READING_SIGNALS = (
    "duplicate_suspect",
    "sequence_gap_before",
    "behind_watermark",
    "watermark_lag_ms",
    "recovery_in_progress",
)


@dataclass
class SeriesData:
    series_id: str
    windows: list[dict]  # windows.parquet rows, arrival order
    readings: list[dict]  # stream.parquet rows, arrival order


def inputs_digest(run_dir: Path) -> str:
    """SHA-256 over the bytes of what a detector reads from a run, in a fixed order."""
    digest = hashlib.sha256()
    for name in ("stream.parquet", "windows.parquet"):
        digest.update(name.encode())
        digest.update((run_dir / name).read_bytes())
    return digest.hexdigest()


def load_run(run_dir: Path) -> dict[str, SeriesData]:
    out: dict[str, SeriesData] = {}
    for row in sorted(read_table(run_dir / "windows.parquet"), key=lambda r: r["arrival_index"]):
        out.setdefault(row["series_id"], SeriesData(row["series_id"], [], [])).windows.append(row)
    for row in sorted(read_table(run_dir / "stream.parquet"), key=lambda r: r["arrival_index"]):
        out.setdefault(row["series_id"], SeriesData(row["series_id"], [], [])).readings.append(row)
    return out


def window_of(row: dict) -> FiredWindow:
    return FiredWindow(
        channel=row["channel"],
        start_ms=row["start_ms"],
        end_ms=row["end_ms"],
        kind=row["kind"],
        revision=row["revision"],
        ts=tuple(row["ts"]),
        values=tuple(row["values"]),
        score=row["score"],
        operator_ms=row["operator_ms"],
        watermark_ms=row["watermark_ms"],
        attempt=row["attempt"],
        delivered_ms=row["delivered_ms"],
        arrival_index=row["arrival_index"],
    )


def observation_of(row: dict) -> Observation:
    return Observation(
        channel=row["channel"],
        seq=row["seq"],
        event_ts_ms=row["event_time_ms"],
        value=row["value"],
        operator_ms=row["operator_time_ms"],
        watermark_ms=row["watermark_ms"],
        disposition=row["disposition"],
        behind_watermark=row["behind_watermark"],
        attempt=row["attempt"],
        subtask=-1,
        delivered_ms=row["arrival_time_ms"],
        partition=-1,
        offset=-1,
        arrival_index=row["arrival_index"],
    )


UpdateGate = Callable[[dict], bool]


def _always(_row: dict) -> bool:
    return True


def score_series(
    detector,
    data: SeriesData,
    *,
    windows: list[dict] | None = None,
    readings: list[dict] | None = None,
    update_gate: UpdateGate = _always,
    update_view: Callable[[dict], dict] | None = None,
    settings: SequenceSettings | None = None,
) -> list[dict]:
    """Score one series. `windows` / `readings` default to the delivered ones; a mitigation
    passes its own. `update_gate(row)` decides whether a unit may change detector state, and
    `update_view(row)` what it changes it with -- by default the unit itself; CAAS folds a
    window with its known repeats removed."""
    view = update_view or (lambda row: row)
    windows = data.windows if windows is None else windows
    readings = data.readings if readings is None else readings
    rows: list[dict] = []
    if detector.level is InputLevel.RAW:
        from vigil.pifa.inputs import FORWARDED

        for r in readings:
            if r["disposition"] not in FORWARDED:
                continue
            o = observation_of(r)
            score = detector.score(o)
            if update_gate(r):
                detector.update(observation_of(view(r)))
            rows.append(_point_row(r, score))
        return rows
    if detector.level is InputLevel.AGGREGATE:
        for r in windows:
            w = window_of(r)
            score = detector.score(w)
            if update_gate(r):
                detector.update(window_of(view(r)))
            rows.append(_window_row(r, score))
        return rows
    settings = settings or SequenceSettings()
    builder = SequenceContexts(settings.bucket_ms, settings.context_buckets)
    inputs: list[SequenceInput] = []
    for r in windows:
        w = window_of(r)
        inputs.append(SequenceInput(w, builder.context(w), builder.target(w)))
        # Context state is gated exactly as a detector's own state would be: a window that
        # may not update the detector does not enter the history later contexts are built
        # from.
        if update_gate(r):
            builder.observe(window_of(view(r)))
    scores = detector.score_batch(inputs)
    return [_window_row(r, s) for r, s in zip(windows, scores, strict=True)]


def _window_row(r: dict, score: float | None) -> dict:
    return {
        "series_id": r["series_id"],
        "channel": r["channel"],
        "unit": "window",
        "start_ms": r["start_ms"],
        "end_ms": r["end_ms"],
        "kind": r["kind"],
        "revision": r["revision"],
        "arrival_index": r["arrival_index"],
        "delivered_ms": r["delivered_ms"],
        "score": math.nan if score is None else float(score),
        **{k: r.get(k) for k in _WINDOW_SIGNALS},
        # CAAS v2's cadence completeness (ADR-079), only on the windows that carry it, so
        # every other score file keeps exactly the columns it had.
        **(
            {"completeness_cadence": r["completeness_cadence"]}
            if "completeness_cadence" in r
            else {}
        ),
    }


def _point_row(r: dict, score: float | None) -> dict:
    return {
        "series_id": r["series_id"],
        "channel": r["channel"],
        "unit": "point",
        "start_ms": r["event_time_ms"],
        "end_ms": r["event_time_ms"],
        "kind": r["disposition"],
        "revision": 0,
        "arrival_index": r["arrival_index"],
        "delivered_ms": r["arrival_time_ms"],
        "score": math.nan if score is None else float(score),
        **{k: r.get(k) for k in _READING_SIGNALS},
    }


def mitigation_dir(mitigation: str, params: dict | None) -> str:
    """A mitigation's output directory: its name, plus a short hash of its parameters, so a
    sweep over one mitigation's settings never overwrites itself."""
    if not params:
        return mitigation
    return f"{mitigation}-{config_hash(params)[:8]}"


@dataclass
class ScoringSummary:
    run_id: str
    detector: str
    mitigation: str
    series_scored: int
    series_skipped: int
    units: int
    mean_ms_per_unit: float | None


def run_scoring(
    run_dir: Path,
    detector_name: str,
    *,
    out_root: Path,
    mitigation: str = "none",
    mitigation_params: dict | None = None,
    settings: SequenceSettings | None = None,
    series: list[str] | None = None,
) -> ScoringSummary:
    from vigil.pifa.mitigations import build_mitigation

    settings = settings or SequenceSettings()
    run_id = run_dir.name
    data = load_run(run_dir)
    # Building a detector loads no model, so its input level is cheap to know here; CAAS
    # scores points and windows by different rules and names each by its own settings.
    level = build_detector(detector_name, settings).level
    scoring_params = build_mitigation(mitigation, mitigation_params or {}).scoring_params_for(level)
    target = out_root / run_id / detector_name / mitigation_dir(mitigation, scoring_params)
    target.mkdir(parents=True, exist_ok=True)
    (target / "mitigation.json").write_text(
        json.dumps(
            {"mitigation": mitigation, "scoring_params": scoring_params, "level": str(level)},
            indent=2,
        ),
        encoding="utf-8",
    )
    # The run's condition hash alone would not do: a run that is redone, or a derived run
    # re-derived under a corrected rule, keeps its condition and changes its content, and its
    # old scores would be skipped as done. So the detector's inputs themselves are hashed.
    unit_hash = config_hash(
        {
            "schema": SCORE_SCHEMA_VERSION,
            "run_meta": json.loads((run_dir / "run_meta.json").read_text(encoding="utf-8")).get(
                "config_hash"
            ),
            "inputs": inputs_digest(run_dir),
            "detector": detector_name,
            "mitigation": mitigation,
            "mitigation_params": scoring_params,
            "settings": {k: v for k, v in asdict(settings).items() if k != "timings_ms"},
        }
    )
    commit = code_commit()
    scored = skipped = units = 0
    detector = None
    for series_id in sorted(data):
        if series is not None and series_id not in series:
            continue
        out_file = target / f"{series_id}.parquet"
        marker = target / f"{series_id}.done.json"
        if (
            marker.exists()
            and json.loads(marker.read_text(encoding="utf-8")).get("hash") == unit_hash
        ):
            skipped += 1
            continue
        # A fresh detector per series: state never leaks from one series into another. The
        # model weights are kept, because loading them is the expensive part.
        fresh = build_detector(detector_name, settings)
        if detector is not None and hasattr(detector, "_model"):
            fresh._model = detector._model
        detector = fresh
        mitigation_obj = build_mitigation(mitigation, mitigation_params or {})
        rows = mitigation_obj.score(detector, data[series_id], settings=settings)
        _write_rows(rows, out_file)
        if mitigation_obj.dropped:
            # What the mitigation removed before scoring. Evaluation joins it against ground
            # truth to count legitimate readings a deduplicator threw away (B-8).
            _write_rows(mitigation_obj.dropped, target / f"{series_id}.dropped.parquet")
        marker.write_text(
            json.dumps(
                {
                    "hash": unit_hash,
                    "units": len(rows),
                    "series_id": series_id,
                    "dropped_before_scoring": len(mitigation_obj.dropped),
                    # Provenance, outside the hash: which code scored it, and where.
                    "commit": commit,
                    "device": settings.device,
                }
            ),
            encoding="utf-8",
        )
        scored += 1
        units += len(rows)
    timings = settings.timings_ms
    return ScoringSummary(
        run_id=run_id,
        detector=detector_name,
        mitigation=mitigation,
        series_scored=scored,
        series_skipped=skipped,
        units=units,
        mean_ms_per_unit=(sum(timings) / len(timings)) if timings else None,
    )


def _write_rows(rows: list[dict], path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    if not rows:
        pq.write_table(pa.table({"series_id": pa.array([], pa.string())}), path)
        return
    pq.write_table(pa.Table.from_pylist(rows), path)


def read_scores(path: Path) -> list[dict]:
    return read_table(path)
