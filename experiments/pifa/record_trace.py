"""Turn a crash run's live observations into a reusable fault trace.

    python experiments/pifa/record_trace.py --run-dir experiments/pifa/runs/trace-at_least_once-1x \
        --name crash-at-least-once-1x

Writes experiments/pifa/traces/<name>.json. The run must have been made at speed 1 for the
trace to be realistic; a faster recording is refused unless --allow-speedup is given,
because every processing-time effect in it would be that many times too long.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from vigil.pifa.observe import read_observations
from vigil.pifa.traces import FaultTrace, measure_crash

TRACES = Path(__file__).resolve().parent / "traces"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--run-dir", type=Path, required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--allow-speedup", action="store_true")
    args = p.parse_args(argv)

    run = json.loads((args.run_dir / "pipeline_run.json").read_text(encoding="utf-8"))
    config = run["config"]
    if config["speedup"] != 1 and not args.allow_speedup:
        print(f"refusing: recorded at speed {config['speedup']}, not 1", file=sys.stderr)
        return 2
    observations = read_observations(args.run_dir / "observed.parquet")
    channels = len({o.channel for o in observations})
    seqs = sorted({o.event_ts_ms for o in observations if o.channel == observations[0].channel})
    interval = min(b - a for a, b in zip(seqs, seqs[1:], strict=False) if b > a)
    replay = run["replay"]
    origin = {}
    notes = list(run.get("notes", []))
    if replay.get("started_wall_ms"):
        origin = {
            "wall_origin_ms": replay["started_wall_ms"],
            "virtual_origin_ms": replay["virtual_origin_ms"],
        }
    else:
        notes.append(
            "steady_latency_ms is relative to the first delivered reading: the run predates "
            "recording the replay's send origin"
        )
    shapes = [
        measure_crash(
            observations, kill_wall_ms=k["injected_wall_ms"], speedup=config["speedup"], **origin
        )
        for k in run["kills"]
    ]
    trace = FaultTrace(
        name=args.name,
        source_run=run["run_id"],
        delivery_mode=run["delivery_mode"],
        speedup=config["speedup"],
        interval_ms=interval,
        channels=channels,
        checkpoint_interval_ms=config["checkpoint_interval_ms"],
        crashes=shapes,
        notes=notes,
    )
    path = TRACES / f"{args.name}.json"
    trace.save(path)
    print(json.dumps([s.__dict__ for s in shapes], indent=2))
    print(f"trace written to {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
