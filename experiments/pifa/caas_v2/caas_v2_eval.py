"""ADR-079's criterion on a CAAS v2 validation matrix, applied mechanically per window detector
with the repo's metric functions. Prints the per-part table and the verdict; writes nothing.

    python experiments/pifa/caas_v2/caas_v2_eval.py                    # ADR-079: A + C
    python experiments/pifa/caas_v2/caas_v2_eval.py --matrix NAME --v2 K   # A alone (ADR-084)

Cells: v1 = caas-PAS (A off, C off), K = A only, L = C only, KL = A and C on. `--v2` names the
cell the criterion judges as v2 (KL for ADR-079, the default). A-off cells are decided from
the A-off scoring run, A-on cells from the A-on one; each faulted run is set against its clean
reference scored and decided the same way, with the reference's calibrated thresholds.
faults.parquet is read only here, for criterion (2).

caas_v2_eval.out is this script's output on caas_v2_val (ADR-079: NEGATIVE RESULT, 5d7ca2c).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow.parquet as pq

from vigil.caas.config import CAASConfig
from vigil.pifa.alerting import effective_scores, suppressed_spans
from vigil.pifa.analysis import (
    SLIDE_MS,
    WINDOW_MS,
    index_runs,
    series_contexts,
    units_for,
    vus_windows_from,
)
from vigil.pifa.export import read_table
from vigil.pifa.metrics import _overlaps, episodes, evaluate_series

PIFA = Path(__file__).resolve().parents[1]
TOL = 30_000
INTERVAL = 1_000
DETECTORS = ("zscore", "chronos-bolt-tiny")
CELLS = {
    "v1": CAASConfig(),
    "K": CAASConfig(expected_from_cadence=True),
    "L": CAASConfig(late_penalty_only_incomplete=True),
    "KL": CAASConfig(expected_from_cadence=True, late_penalty_only_incomplete=True),
}
# ADR-079's readings, confirmed by the architect: these are "the stall runs" and "the
# validation runs"; the floor is reported, not judged.
STALL_RUNS = ("stall5", "stall10", "stall10-15s", "stall10-30s", "stall10-120s")
VALIDATION_RUNS = (
    "stall5",
    "stall10",
    "late10",
    "dup5",
    "stall10-15s",
    "stall10-30s",
    "stall10-120s",
)


def condition(run) -> str:
    """`<data>-<condition>-eo` -> `<condition>`."""
    return run.name.split("-", 1)[1].removesuffix("-eo")


def caas_dirs(scores: Path, run_id: str, det: str) -> dict[bool, Path]:
    """{A on?: directory} for the run's two CAAS scoring runs."""
    out = {}
    for d in (scores / run_id / det).iterdir():
        meta_path = d / "mitigation.json"
        if not meta_path.exists():
            continue
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        if meta["mitigation"] != "caas":
            continue
        a_on = bool(meta["scoring_params"].get("expected_from_cadence"))
        assert a_on not in out, (run_id, det, d)
        out[a_on] = d
    assert set(out) == {False, True}, (run_id, det, out)
    return out


def missed_ids(units, ref_units, ctx, run_t0, ref_t0) -> set[int]:
    eps, ref_eps = episodes(units, run_t0, SLIDE_MS), episodes(ref_units, ref_t0, SLIDE_MS)

    def detected(found):
        return {
            i
            for i, (s, e) in enumerate(ctx.anomalies)
            if any(_overlaps(x.start, x.end, s - TOL, e + TOL) for x in found)
        }

    return detected(ref_eps) - detected(eps)


def extents(run_dir: Path) -> dict[str, tuple[int, int]]:
    """Per channel, the first and last event time the source produced (from the reference)."""
    rows = pq.read_table(run_dir / "stream.parquet", columns=["channel", "event_time_ms"])
    lo, hi = {}, {}
    for r in rows.to_pylist():
        c, ts = r["channel"], r["event_time_ms"]
        lo[c] = min(lo.get(c, ts), ts)
        hi[c] = max(hi.get(c, ts), ts)
    return {c: (lo[c], hi[c]) for c in lo}


def interior(row, ext) -> bool:
    lo, hi = ext[row["channel"]]
    return row["start_ms"] >= lo and row["end_ms"] <= hi + INTERVAL


def first_fires(d: Path) -> list[dict]:
    out = []
    for f in sorted(d.glob("*.parquet")):
        if f.name.endswith(".dropped.parquet"):
            continue
        out += [r for r in read_table(f) if r["kind"] == "fire"]
    return out


def flagged(row, a_on: bool) -> bool:
    v = row.get("completeness_cadence" if a_on else "completeness")
    return v is not None and v == v and v < 1.0


def evaluate(det, runs_dir, scores, ref, faulted, ext, ctx_cache, v2) -> dict[str, bool]:
    print(f"\n===== {det} =====")
    thresholds = json.loads(
        (scores / ref.run_id / det / "thresholds.json").read_text(encoding="utf-8")
    )
    ref_dirs = caas_dirs(scores, ref.run_id, det)

    # (1) clean reference: interior windows flagged incomplete at fire time under A, not v1.
    rows = first_fires(ref_dirs[True])
    add_int = sum(flagged(r, True) and not flagged(r, False) for r in rows if interior(r, ext))
    add_edge = sum(flagged(r, True) and not flagged(r, False) for r in rows if not interior(r, ext))
    v1_int = sum(flagged(r, False) for r in rows if interior(r, ext))
    print(
        f"(1) reference: additional interior windows flagged incomplete under A: {add_int} "
        f"(v1 already flags {v1_int}); series-edge windows additionally flagged: {add_edge}"
    )
    part1 = add_int == 0

    # (2) stall runs: short interior windows at fire time (a held reading in the span, fewer
    # readings than the span holds), flagged incomplete. Both v2 cells read A, so the same.
    short = flag_v2 = flag_v1 = 0
    per_run = {}
    for cond in STALL_RUNS:
        run = faulted[cond]
        held = defaultdict(list)
        for f in pq.read_table(runs_dir / run.run_id / "faults.parquet").to_pylist():
            if f["fault"] == "stall":
                held[f["channel"]].append(f["event_ts_ms"])
        s = a = b = 0
        for r in first_fires(caas_dirs(scores, run.run_id, det)[True]):
            if not interior(r, ext) or (r["observed"] or 0) >= len(
                range(r["start_ms"], r["end_ms"], INTERVAL)
            ):
                continue
            if not any(r["start_ms"] <= ts < r["end_ms"] for ts in held.get(r["channel"], ())):
                continue
            s += 1
            a += flagged(r, True)
            b += flagged(r, False)
        per_run[cond] = (s, a, b)
        short, flag_v2, flag_v1 = short + s, flag_v2 + a, flag_v1 + b
    share = flag_v2 / short if short else float("nan")
    for cond, (s, a, b) in per_run.items():
        print(f"    {cond:13s} short interior windows {s:4d}  flagged v2 {a:4d}  v1 {b:4d}")
    print(
        f"(2) stall runs: {flag_v2}/{short} = {share:.1%} short interior windows flagged by v2 "
        f"(v1: {flag_v1}/{short})"
    )
    part2 = short > 0 and share >= 0.80

    # (3), (4): E per cell per condition; anomaly-level misses for v2 against v1.
    E, FA = defaultdict(dict), defaultdict(dict)
    missed = defaultdict(lambda: defaultdict(set))
    for cond, run in sorted(faulted.items()):
        if run.run_id not in ctx_cache:
            ctx_cache[run.run_id] = series_contexts(run, vus_windows_from(ref))
        ctxs = ctx_cache[run.run_id]
        dirs = caas_dirs(scores, run.run_id, det)
        for cell, config in CELLS.items():
            a_on = config.expected_from_cadence
            tot = Counter()
            for sid in sorted(ctxs):
                tau = float(thresholds[sid]["threshold"])
                rows = read_table(dirs[a_on] / f"{sid}.parquet")
                ref_rows = read_table(ref_dirs[a_on] / f"{sid}.parquet")
                units, ref_units = units_for(rows, tau, config), units_for(ref_rows, tau, config)
                sm = evaluate_series(
                    units,
                    effective_scores(rows, config),
                    ctxs[sid],
                    reference_units=ref_units,
                    reference_t0_ms=ref.t0_ms,
                    suppressed=suppressed_spans(rows, tau),
                    tolerance_ms=TOL,
                    gap_ms=SLIDE_MS,
                    window_ms=WINDOW_MS,
                )
                mids = missed_ids(units, ref_units, ctxs[sid], run.t0_ms, ref.t0_ms)
                assert len(mids) == sm.pipeline_missed, (cond, cell, sid)
                missed[cond][cell] |= {(sid, i) for i in mids}
                tot.update(FA=sm.pipeline_false_alarms, M=sm.pipeline_missed)
            E[cond][cell] = tot["FA"] + tot["M"]
            FA[cond][cell] = (tot["FA"], tot["M"])
    print(f"    {'condition':13s} " + "  ".join(f"{c:>9s}" for c in CELLS) + "   (E; FA/M)")
    for cond in sorted(E):
        cells = "  ".join(
            f"{E[cond][c]:3d} ({FA[cond][c][0]}/{FA[cond][c][1]})".rjust(9) for c in CELLS
        )
        print(f"    {cond:13s} {cells}")
    added = sum(len(missed[c][v2] - missed[c]["v1"]) for c in VALIDATION_RUNS)
    removed = sum(len(missed[c]["v1"] - missed[c][v2]) for c in VALIDATION_RUNS)
    print(
        f"(3) anomalies pipeline-missed under v2 and not v1, over the validation runs: {added} "
        f"(missed under v1 and recovered by v2: {removed})"
    )
    part3 = added == 0
    worse = [c for c in VALIDATION_RUNS if E[c][v2] > E[c]["v1"]]
    e1 = sum(E[c]["v1"] for c in STALL_RUNS)
    e2 = sum(E[c][v2] for c in STALL_RUNS)
    if e1 == 0:
        part4 = not worse
        note = "E(v1) = 0 over the stall runs: no effect to remove, the sum is not judged"
    else:
        part4 = not worse and e2 < e1
        note = f"stall-run sum E(v2) {e2} < E(v1) {e1}: {e2 < e1}"
    print(f"(4) conditions with E(v2) > E(v1): {worse or 'none'}; {note}")
    clean = E.get("clean", {})
    print(f"    floor clean (reported): E v1 {clean.get('v1')}, v2 {clean.get(v2)}")
    parts = {"(1)": part1, "(2)": part2, "(3)": part3, "(4)": part4}
    print(f"parts: {parts}")
    return parts


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--matrix", default="caas_v2_val", help="the runs/ and scores/ subdirectory")
    p.add_argument("--v2", default="KL", choices=("K", "KL"), help="the cell judged as v2")
    args = p.parse_args()
    runs_dir, scores = PIFA / "runs" / args.matrix, PIFA / "scores" / args.matrix
    runs = index_runs(runs_dir)
    ref = next(r for r in runs.values() if r.is_reference)
    faulted = {condition(r): r for r in runs.values() if not r.is_reference}
    ext = extents(runs_dir / ref.run_id)
    ctx_cache: dict = {}
    print(f"matrix {args.matrix}; v2 = cell {args.v2} ({CELLS[args.v2].label})")
    verdicts = {
        det: evaluate(det, runs_dir, scores, ref, faulted, ext, ctx_cache, args.v2)
        for det in DETECTORS
    }
    enters = all(all(parts.values()) for parts in verdicts.values())
    print("\nVERDICT:", "ENTERS FREEZE" if enters else "NEGATIVE RESULT")
    return 0


if __name__ == "__main__":
    sys.exit(main())
